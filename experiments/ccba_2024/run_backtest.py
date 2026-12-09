"""Local, point-in-time CCBA pricing experiment against the production CCB."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys

import numpy as np
import pandas as pd
from scipy.optimize import minimize

HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]/'backtest'
sys.path.insert(0, str(BASE))
from ccb_weekly import CCBInputs, PARAMETERS, barrier_for, price_curve_ccb, protection_at
from pricing_backtest import paths_for, validate_outputs

MIN_CLASS_BONDS = 25
HALF_LIFE_DAYS = 365
COHORT_YEARS = 6


def eligible_events(frame, data):
    frame = frame.join(data.basic[['value_date', 'conv_start_date', 'cb_type']], on='code', validate='many_to_one')
    valid = (frame.cb_type.eq('CB') & frame.available.notna()
             & frame.value_date.lt(frame.conv_start_date) & frame.decision.ge(frame.conv_start_date))
    frame = frame.loc[valid].copy()
    frame['age'] = (frame.decision-frame.value_date).dt.days/365
    return frame


def read_events(data):
    inputs = BASE/'strategy_inputs'
    calendar = pd.read_csv(inputs/'calendar.csv', dtype={'cal_date': str})
    sessions = pd.DatetimeIndex(pd.to_datetime(calendar.loc[calendar.is_open.eq(1), 'cal_date'])).sort_values()
    calls = pd.read_csv(inputs/'call_events.csv', dtype={'ann_date': str})
    # Earliest implementation decision per bond; triggers and reminders are not decisions.
    calls = calls.loc[calls.is_call.eq('公告实施强赎') & calls.call_type.eq('强赎'), ['ts_code', 'ann_date']]
    calls = calls.rename(columns={'ts_code': 'code', 'ann_date': 'decision'})
    calls['decision'] = pd.to_datetime(calls.decision, format='%Y%m%d')
    calls = calls.sort_values('decision').drop_duplicates('code')
    offsets = sessions.searchsorted(calls.decision, side='right')
    if (offsets >= len(sessions)).any():
        raise ValueError('Trading calendar does not cover redemption announcement availability')
    calls['available'] = sessions[offsets]

    waivers = data.terms.loc[data.terms.status.eq('explicit'), ['code', 'announcement_at', 'available_date']].copy()
    waivers['decision'] = pd.to_datetime(waivers.pop('announcement_at').str[:10])
    waivers = waivers.rename(columns={'available_date': 'available'})
    return calls.set_index('code').available, eligible_events(calls, data), eligible_events(waivers, data)


def read_historical_events(data):
    rows = pd.read_csv(HERE/'historical_decisions.csv', parse_dates=['decision', 'publication'])
    invalid = (rows[['decision', 'publication', 'code', 'kind', 'source']].isna().any(axis=1)
               | rows.decision.gt(rows.publication) | ~rows.kind.isin(['call', 'no_call']))
    if invalid.any() or rows.duplicated(['code', 'decision', 'kind']).any():
        raise ValueError('Invalid historical redemption evidence')
    sessions = data.market.index[data.market.gt(0).any(axis=1)]
    offsets = sessions.searchsorted(rows.publication, side='right')
    if (offsets >= len(sessions)).any():
        raise ValueError('Historical redemption evidence beyond observed sessions')
    rows['available'] = sessions[offsets]
    # When publication predates the daily cache, no studied date is near it.
    # Use the next date for time decay without moving an old publication to 2017.
    before = rows.publication.lt(sessions[0])
    rows.loc[before, 'available'] = rows.loc[before, 'publication']+pd.Timedelta(days=1)
    eligible = eligible_events(rows, data)
    if len(eligible) != len(rows):
        invalid_codes = sorted(set(rows.index)-set(eligible.index))
        raise ValueError(f'Historical evidence does not reconcile with bond contracts at rows {invalid_codes}')
    return eligible.loc[eligible.kind.eq('call')], eligible.loc[eligible.kind.eq('no_call')]


def fit_curve(calls, waivers, date, *, historical=False):
    """Fit an age CDF using left-, right- and interval-censored observations."""
    oldest = date-pd.DateOffset(years=8 if historical else COHORT_YEARS)

    def observed(events):
        return events.loc[events.available.le(date) & events.value_date.ge(oldest)]

    upper = (observed(calls).sort_values(['age', 'available']).drop_duplicates('code')
             .set_index('code')[['age', 'available']].add_prefix('upper_'))
    lower = (observed(waivers).sort_values(['age', 'available']).drop_duplicates('code', keep='last')
             .set_index('code')[['age', 'available']].add_prefix('lower_'))
    bounds = upper.join(lower, how='outer', validate='one_to_one')
    conflict = bounds.lower_age.ge(bounds.upper_age)
    bounds = bounds.loc[~conflict]
    has_call = bounds.upper_age.notna().to_numpy()
    has_waiver = bounds.lower_age.notna().to_numpy()
    both = has_call & has_waiver
    audit = dict(date=date, call_bonds=int(has_call.sum()), waiver_bonds=int(has_waiver.sum()),
                 paired_bounds=int(both.sum()), conflicting_bounds=int(conflict.sum()),
                 latest_training_date=bounds[['upper_available', 'lower_available']].max().max())
    if min(audit['call_bonds'], audit['waiver_bonds']) < (1 if historical else MIN_CLASS_BONDS):
        return None, audit

    days = (date-bounds[['upper_available', 'lower_available']].max(axis=1)).dt.days.to_numpy()
    weights = np.exp2(-days/(3*HALF_LIFE_DAYS if historical else HALF_LIFE_DAYS))
    lo = bounds.lower_age.to_numpy()
    hi = bounds.upper_age.to_numpy()

    def objective(parameters):
        intercept, slope = parameters
        log_prob = np.empty(len(bounds))
        upper_only = has_call & ~both
        lower_only = has_waiver & ~both
        log_prob[upper_only] = -np.logaddexp(0, -(intercept+slope*hi[upper_only]))
        log_prob[lower_only] = -np.logaddexp(0, intercept+slope*lo[lower_only])
        # log(F(hi)-F(lo)) stays finite for narrow intervals and steep curves.
        log_prob[both] = (-np.logaddexp(0, -(intercept+slope*hi[both]))
                          -np.logaddexp(0, intercept+slope*lo[both])
                          +np.log(-np.expm1(slope*(lo[both]-hi[both]))))
        return -np.average(log_prob, weights=weights)+(1e-3 if historical else 1e-4)*np.dot(parameters, parameters)

    fit = minimize(objective, [-2., 1.], method='L-BFGS-B', bounds=[(None, None), (1e-4, None)])
    if not fit.success or not np.isfinite(fit.x).all():
        raise ArithmeticError(f'CCBA calibration failed for {date.date()}: {fit.message}')
    return fit.x, {**audit, 'intercept': fit.x[0], 'slope': fit.x[1]}


def protection_distribution(age, minimum, expiry, known_end, parameters, *, quarter=.25):
    """Map absolute term-structure ages onto remaining protection and a terminal atom."""
    if minimum >= expiry:
        return np.array([minimum]), np.array([1.])
    ages = np.arange((np.floor((age+minimum)/quarter)+1)*quarter, age+expiry, quarter)
    ages = ages[(ages > age+minimum+1e-10) & (ages < age+expiry-1e-10)]
    thresholds = np.r_[age+minimum, ages]
    a, b = parameters
    log_survival = -np.logaddexp(0, a+b*thresholds)
    if known_end is not None:
        log_survival += np.logaddexp(0, a+b*known_end)
    survival = np.exp(np.minimum(log_survival, 0.))
    weights = np.r_[1.-survival[0], -np.diff(survival), survival[-1]]
    if (weights < 0).any() or not np.isclose(weights.sum(), 1., rtol=0, atol=1e-12):
        raise ArithmeticError('Invalid CCBA scenario probabilities')
    return np.r_[minimum, ages-age, expiry], weights


def known_protection(events, date, minimum):
    if events is None:
        return minimum, None, 'no_recorded_commitment'
    minimum, state, _ = protection_at(events, date, minimum)
    if state.startswith('unresolved'):
        return minimum, None, state
    observed = events.loc[events.available_date.le(date) & events.status.eq('explicit')]
    latest = observed.loc[observed.available_date.eq(observed.available_date.max()) & observed.start.le(date)]
    return minimum, latest.end.max()+pd.Timedelta(days=1) if not latest.empty else None, state


def value(data, date, code, parameters, check=False):
    contract = data.contract(code, date)
    barrier = barrier_for(data, code)
    issued = data.basic.at[code, 'value_date']
    minimum = max(contract.conversion_start, PARAMETERS['minimum_protection_years'])
    minimum, known_end, state = known_protection(data.by_code.get(code), date, minimum)
    if state.startswith('unresolved'):
        return {'reason': state}
    age = (date-issued).days/365
    lower_bound = (known_end-issued).days/365 if known_end is not None else None
    expiry = min(contract.maturity, contract.conversion_end)
    durations, weights = protection_distribution(age, minimum, expiry, lower_bound, parameters)
    control = price_curve_ccb(contract, protection=minimum, barrier=barrier)
    scenario_prices = [control if t == minimum else price_curve_ccb(contract, protection=t, barrier=barrier)
                       for t, w in zip(durations, weights) if w > 0]
    ccba = float(weights[weights > 0] @ scenario_prices)
    if not np.isfinite([control, ccba]).all() or min(control, ccba) <= 0:
        raise ArithmeticError(f'Invalid CCBA price for {date.date()} {code}')
    result = dict(CCBA=ccba, CCB_repriced=control, parity=contract.parity, waiver_state=state,
                  expected_protection_years=float(weights @ durations), immediate_weight=weights[0], reason='priced')
    if check:
        fine = [price_curve_ccb(contract, protection=t, barrier=barrier, dx=.01, max_dt=1/192)
                for t, w in zip(durations, weights) if w > 0]
        short_step, short_weights = protection_distribution(age, minimum, expiry, lower_bound, parameters, quarter=.125)
        short_prices = [price_curve_ccb(contract, protection=t, barrier=barrier)
                        for t, w in zip(short_step, short_weights) if w > 0]
        result.update(pde_refinement_delta=float(weights[weights > 0] @ fine)-ccba,
                      scenario_refinement_delta=float(short_weights[short_weights > 0] @ short_prices)-ccba)
    return result


def metrics(sample, period):
    output = []
    market = sample.market.to_numpy()
    for model in ('CCB', 'CCB_repriced', 'CCBA'):
        diff = sample[model].to_numpy()-market
        output.append(dict(period=period, model=model, n=len(sample), weeks=sample.date.nunique(),
                           bonds=sample.code.nunique(), MAE=np.abs(diff).mean(), RMSE=np.sqrt((diff**2).mean()),
                           MAPE_pct=100*np.mean(np.abs(diff)/market), bias=diff.mean()))
    return output


def weekly_comparison(panel):
    ccb_valid = panel.CCB.gt(0) & np.isfinite(panel.CCB)
    ccba_valid = panel.CCBA.gt(0) & np.isfinite(panel.CCBA)
    paired = ccb_valid & ccba_valid
    counts = (panel.assign(ccb_valid=ccb_valid, ccba_valid=ccba_valid, paired=paired)
              .groupby('date')[['ccb_valid', 'ccba_valid', 'paired']].sum())
    common = panel.loc[paired]
    values = (common.assign(ccb_absolute_error=(common.CCB-common.market).abs(),
                            ccba_absolute_error=(common.CCBA-common.market).abs())
              .groupby('date')[['market', 'CCB', 'CCBA', 'ccb_absolute_error', 'ccba_absolute_error']].mean()
              .add_prefix('paired_mean_'))
    return counts.join(values)


def run(start, end, output, workers, *, extend_early=False):
    data = CCBInputs(BASE)
    baseline = validate_outputs('CCB', BASE, data)
    files = paths_for(BASE, 'CCB')
    saved = pd.read_csv(files['model'], index_col=0, parse_dates=True, float_precision='round_trip')
    prices = pd.read_csv(files['market'], index_col=0, parse_dates=True, float_precision='round_trip')
    turnover = pd.read_csv(BASE/'cb_amount_cache.csv', index_col=0, parse_dates=True).reindex_like(prices)
    dates = saved.loc[start:end or baseline['input_cutoff']].index
    if dates.empty:
        raise ValueError('Requested range has no verified CCB dates')
    if output.exists():
        raise FileExistsError(f'Choose a fresh output directory: {output}')
    known_calls, calls, waivers = read_events(data)
    if extend_early:
        extra_calls, extra_waivers = read_historical_events(data)
        historical_calls = pd.concat([calls, extra_calls], ignore_index=True)
        historical_waivers = pd.concat([waivers, extra_waivers], ignore_index=True)
    observations = []
    calibration = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i, date in enumerate(dates):
            parameters, audit = fit_curve(calls, waivers, date)
            mode = 'strict'
            if parameters is None and extend_early:
                parameters, audit = fit_curve(historical_calls, historical_waivers, date, historical=True)
                mode = 'historical_sparse'
            calibration.append({**audit, 'calibration_mode': mode if parameters is not None else 'unavailable'})
            market = prices.loc[date]
            amount = turnover.loc[date]
            known_now = set(known_calls.index[known_calls.le(date)])
            rows = []
            pending = []
            for code, close in market[market.gt(0) & np.isfinite(market)].items():
                row = dict(date=date, code=code, market=close, CCB=saved.at[date, code],
                           calibration_mode=mode if parameters is not None else 'unavailable')
                rows.append(row)
                if not np.isfinite(amount[code]) or amount[code] <= 0:
                    row['reason'] = 'no_confirmed_turnover'
                elif not np.isfinite(row['CCB']) or row['CCB'] <= 0:
                    row['reason'] = 'ccb_baseline_unavailable'
                elif code in known_now:
                    row['reason'] = 'known_implementation_redemption'
                elif parameters is None:
                    row['reason'] = 'insufficient_training_bonds'
                else:
                    pending.append(row)
            check_codes = {row['code'] for row in pending[::max(1, len(pending)//3)][:3]} if i % 13 == 0 else set()
            if pending:
                data.observed_curve(date)
            for row, result in zip(pending, pool.map(
                    lambda row: value(data, date, row['code'], parameters, row['code'] in check_codes), pending)):
                row.update(result)
            observations.extend(rows)
            if i % 13 == 0 or i == len(dates)-1:
                print(f'{date.date()} week {i+1}/{len(dates)} jobs {len(pending)}', flush=True)

    write_results(pd.DataFrame(observations), pd.DataFrame(calibration), output)


def write_results(panel, audits, output):
    common = panel.loc[panel.reason.eq('priced')]
    if common.empty or panel.duplicated(['date', 'code']).any():
        raise ValueError('Missing or duplicate CCBA comparison sample')
    if not common[['market', 'CCB', 'CCB_repriced', 'CCBA']].gt(0).all().all():
        raise ArithmeticError('Invalid matched CCB and CCBA prices')
    comparison = metrics(common, 'overall')
    for year, group in common.groupby(common.date.dt.year):
        comparison.extend(metrics(group, str(year)))
    if common.calibration_mode.nunique() > 1:
        for mode, group in common.groupby('calibration_mode'):
            comparison.extend(metrics(group, mode))
    if not audits.latest_training_date.le(audits.date).loc[audits.latest_training_date.notna()].all():
        raise ValueError('CCBA training used a future publication')
    output.mkdir(parents=True)
    panel.to_csv(output/'observations.csv', index=False)
    pd.DataFrame(comparison).to_csv(output/'comparison.csv', index=False)
    weekly = weekly_comparison(panel)
    weekly.insert(0, 'calibration_mode', audits.set_index('date').calibration_mode.reindex(weekly.index))
    weekly.to_csv(output/'comparison_by_week.csv')
    audits.to_csv(output/'calibration.csv', index=False)
    coverage = panel.groupby(['date', 'reason']).size().unstack(fill_value=0)
    coverage.insert(0, 'market_records', coverage.sum(axis=1))
    coverage.to_csv(output/'coverage.csv')
    print(f'{len(common):,} matched prices across {common.date.nunique()} weeks; {output}', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', default='2019-01-01')
    parser.add_argument('--end')
    parser.add_argument('--output-dir', type=Path, default=HERE/'results')
    parser.add_argument('--workers', type=int, default=8)
    parser.add_argument('--extend-early', action='store_true')
    args = parser.parse_args()
    run(args.start, args.end, args.output_dir, args.workers, extend_early=args.extend_early)
