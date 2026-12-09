from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'experiments/ccba_2024'))
from run_backtest import fit_curve, known_protection, protection_distribution, weekly_comparison


def test_distribution_respects_waiver_and_keeps_terminal_probability():
    parameters = [-2., 1.]
    durations, weights = protection_distribution(1., .5, 1.8, 1.5, parameters)
    assert durations[0] == .5 and durations[-1] == 1.8
    assert weights[0] == 0 and weights[-1] > 0
    assert np.isclose(weights.sum(), 1.) and (weights >= 0).all()
    shorter, probabilities = protection_distribution(1., 2., 1.8, 3., parameters)
    np.testing.assert_array_equal(shorter, [2.])
    np.testing.assert_array_equal(probabilities, [1.])


def test_calibration_uses_only_visible_events_and_one_bound_per_bond():
    date = pd.Timestamp('2024-06-28')
    calls = pd.DataFrame({'code': [f'A{i}' for i in range(30)], 'age': np.linspace(2., 5., 30),
                          'available': date, 'value_date': pd.Timestamp('2020-06-01')})
    waivers = calls.assign(age=calls.age-1., available=date-pd.Timedelta(days=1))
    trained, audit = fit_curve(calls, waivers, date)
    revised = waivers.assign(age=8., available=date+pd.Timedelta(days=1))
    actual, check = fit_curve(calls, pd.concat([waivers, waivers, revised]), date)
    np.testing.assert_array_equal(actual, trained)
    assert check == audit and audit['paired_bounds'] == 30
    assert audit['latest_training_date'] == date and trained[1] > 0
    missing, sparse = fit_curve(calls.iloc[:10], waivers, date)
    assert missing is None and sparse['call_bonds'] == 10


def test_historical_calibration_requires_real_evidence_in_both_directions():
    date = pd.Timestamp('2019-01-04')
    calls = pd.DataFrame({'code': ['A', 'B'], 'age': [.8, 1.2], 'value_date': pd.Timestamp('2016-01-04'),
                          'available': pd.to_datetime(['2017-01-04', '2017-06-04'])})
    waivers = pd.DataFrame({'code': ['C'], 'age': [.7], 'value_date': pd.Timestamp('2012-12-04'),
                            'available': pd.to_datetime(['2013-08-15'])})
    assert fit_curve(calls, waivers, date)[0] is None
    parameters, audit = fit_curve(calls, waivers, date, historical=True)
    assert np.isfinite(parameters).all() and audit['waiver_bonds'] == 1 and audit['call_bonds'] == 2
    assert fit_curve(calls, waivers.assign(available=date+pd.Timedelta(days=1)), date, historical=True)[0] is None


def test_disclosed_end_is_inclusive_and_later_unknown_end_stays_unresolved():
    events = pd.DataFrame({'announcement_id': ['1', '2'],
                           'available_date': pd.to_datetime(['2024-05-07', '2024-09-03']),
                           'start': pd.to_datetime(['2024-05-07', None]),
                           'end': pd.to_datetime(['2024-08-30', None]),
                           'status': ['explicit', 'no_explicit_future_period']})
    current, bound, state = known_protection(events, pd.Timestamp('2024-07-05'), 1/12)
    assert current == 57/365 and bound == pd.Timestamp('2024-08-31') and state == 'explicit_active'
    current, bound, state = known_protection(events, pd.Timestamp('2024-09-02'), 1/12)
    assert current == 1/12 and bound == pd.Timestamp('2024-08-31') and state == 'explicit_commitment_expired'
    _, bound, state = known_protection(events, pd.Timestamp('2024-09-03'), 1/12)
    assert bound is None and state == 'unresolved_latest_notice'


def test_weekly_comparison_preserves_early_weeks_and_compares_same_bonds():
    dates = pd.to_datetime(['2021-01-29', '2021-02-05', '2021-02-05'])
    panel = pd.DataFrame({'date': dates, 'market': [100., 100., 200.],
                          'CCB': [98., 98., 150.], 'CCBA': [np.nan, 99., np.nan]})
    coverage = weekly_comparison(panel)
    assert coverage.ccb_valid.tolist() == [1, 2]
    assert coverage.ccba_valid.tolist() == coverage.paired.tolist() == [0, 1]
    assert pd.isna(coverage.at[dates[0], 'paired_mean_CCB'])
    assert coverage.at[dates[1], 'paired_mean_CCB'] == 98.
    assert coverage.at[dates[1], 'paired_mean_CCBA'] == 99.
