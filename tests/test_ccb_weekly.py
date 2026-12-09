from pathlib import Path
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'backtest'))
import ccb_weekly
from market_data_contracts import DataContractError
from pricing_backtest import paths_for, validate_outputs, write_outputs


def test_ccb_retry_checks_turnover_after_peers_have_advanced(tmp_path, monkeypatch):
    dates = pd.to_datetime(['2026-11-27', '2026-12-04'])
    market = pd.DataFrame({'A': [101., 101.]}, index=dates)
    market.to_csv(tmp_path/'Market_Prices.csv')
    pd.DataFrame({'A': [10., 0.]}, index=dates).to_csv(tmp_path/'cb_amount_cache.csv')
    previous = {'input_cutoff': '2026-11-27', 'verified_dates': ['2026-11-27']}
    peers = {'input_cutoff': '2026-12-04', 'verified_dates': ['2026-11-27', '2026-12-04']}
    monkeypatch.setattr(ccb_weekly, 'BASE', tmp_path)
    monkeypatch.setattr(ccb_weekly, 'CCBInputs', lambda _: SimpleNamespace(market=market))
    monkeypatch.setattr(ccb_weekly, 'validate_outputs',
                        lambda model, *_: previous if model == 'CCB' else peers)
    with pytest.raises(DataContractError, match='2026-12-04 A: market close has no confirmed positive turnover'):
        ccb_weekly.update(output=tmp_path)


def test_workbook_lock_preserves_verified_ccb_and_allows_retry(tmp_path, monkeypatch):
    dates = pd.to_datetime(['2026-11-27', '2026-12-04'])
    market = pd.DataFrame({'A': [101., 102.]}, index=dates)
    data = SimpleNamespace(market=market, fingerprint=lambda cutoff, params: str(cutoff.date()))

    def write_baseline(folder, weeks):
        prices = market.iloc[:weeks]
        return write_outputs('CCB', data, folder, ccb_weekly.PARAMETERS,
                             {'model': prices, 'error': prices*0, 'spread': prices*0}, [], [])

    output = tmp_path/'output'
    output.mkdir()
    prior_manifest = write_baseline(output, 1)
    files = paths_for(output, 'CCB')
    prior_files = {key: path.read_bytes() for key, path in files.items()}

    stage = tmp_path/'first_attempt'
    stage.mkdir()
    write_baseline(stage, 2)
    replace = ccb_weekly.os.replace

    def locked_workbook(source, target):
        if target == files['summary']:
            assert files['model'].read_bytes() != prior_files['model']
            raise PermissionError('workbook is open')
        return replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(ccb_weekly.os, 'replace', locked_workbook)
        with pytest.raises(PermissionError, match='workbook is open'):
            ccb_weekly.publish_outputs(stage, output)

    assert {key: path.read_bytes() for key, path in files.items()} == prior_files
    assert validate_outputs('CCB', output, data) == prior_manifest

    retry = tmp_path/'retry'
    retry.mkdir()
    expected = write_baseline(retry, 2)
    assert ccb_weekly.publish_outputs(retry, output) == expected
    assert validate_outputs('CCB', output, data)['input_cutoff'] == '2026-12-04'
