from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import requests


REPO_ROOT = Path(__file__).resolve().parents[1]
BACKTEST_DIR = REPO_ROOT / "backtest"
sys.path.insert(0, str(BACKTEST_DIR))

import bond_floor_sources  # noqa: E402
import data_pipeline  # noqa: E402
import market_calendar_source  # noqa: E402
import strategy_data  # noqa: E402
from market_data_contracts import DataContractError  # noqa: E402


class FakePro:
    def __init__(self) -> None:
        self.cb_daily_fields = None
        self.cb_daily_calls: list[dict] = []
        self.price_change_calls: list[str] = []
        self.rating_calls: list[str] = []
        self.daily_basic_calls: list[dict] = []
        self.fina_indicator_calls: list[dict] = []
        self.cb_basic_fields = None

    def cb_basic(self, **kwargs):
        self.cb_basic_fields = kwargs.get("fields")
        return pd.DataFrame(
            {
                "ts_code": ["123001.SZ"],
                "stk_code": ["000001.SZ"],
                "maturity_date": ["20250102"],
                "par": [100.0],
                "pay_per_year": [1],
                "maturity_call_price": [110.0],
                "coupon_rate": [0.5],
                "remain_size": [500_000_000.0],
            }
        )

    def cb_daily(self, **kwargs):
        self.cb_daily_fields = kwargs.get("fields")
        self.cb_daily_calls.append(kwargs)
        trade_date = kwargs.get("trade_date", "20240102")
        return pd.DataFrame(
            {
                "ts_code": ["123001.SZ"],
                "trade_date": [trade_date],
                "close": [101.0],
                "amount": [2000.0],
                "cb_value": [88.5],
                "bond_value": [96.2],
            }
        )

    def trade_cal(self, **kwargs):
        return pd.DataFrame(
            {
                "cal_date": ["20240102", "20240103"],
                "is_open": [1, 1],
            }
        )

    def cb_price_chg(self, *, ts_code: str):
        self.price_change_calls.append(ts_code)
        rows = []
        for code in ts_code.split(","):
            rows.append(
                {
                    "ts_code": code,
                    "change_date": "20240101",
                    "convert_price_initial": 10.0,
                    "convertprice_bef": np.nan,
                    "convertprice_aft": np.nan,
                }
            )
        return pd.DataFrame(rows)

    def cb_rating(self, *, ts_code: str):
        self.rating_calls.append(ts_code)
        rows = []
        for code in ts_code.split(","):
            rows.append(
                {
                    "ts_code": code,
                    "ann_date": "20240102",
                    "rating_date": "20231229",
                    "rating": "AA",
                }
            )
        return pd.DataFrame(rows)

    def daily_basic(self, **kwargs):
        self.daily_basic_calls.append(kwargs)
        code = kwargs["ts_code"]
        return pd.DataFrame(
            {
                "ts_code": [code],
                "trade_date": ["20240102"],
                "total_mv": [500_000.0],
            }
        )

    def fina_indicator(self, **kwargs):
        self.fina_indicator_calls.append(kwargs)
        return pd.DataFrame(
            {
                "ts_code": [kwargs["ts_code"]],
                "ann_date": ["20231231"],
                "end_date": ["20230930"],
                "bps": [12.5],
            }
        )


def test_cb_daily_downloads_observed_conversion_and_bond_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()

    result = data_pipeline.fetch_cb_daily(pro, "20240101", "20240103")

    assert {"cb_value", "bond_value"}.issubset(set(pro.cb_daily_fields.split(",")))
    assert result["convert_value"].loc[
        pd.Timestamp("2024-01-02"), "123001.SZ"
    ] == pytest.approx(88.5)
    assert result["provider_bond_value"].loc[
        pd.Timestamp("2024-01-02"), "123001.SZ"
    ] == pytest.approx(96.2)


@pytest.mark.parametrize("available", ["missing", "primary", "fallback"])
def test_weekly_bond_value_readiness_precedes_market_cache_writes(monkeypatch, tmp_path, available):
    dates = pd.to_datetime(["2026-11-13"])
    price = pd.DataFrame({f"{i:06d}.SH": [100.] for i in range(20)}, index=dates)
    monkeypatch.setattr(data_pipeline, "init_tushare", lambda: object())
    monkeypatch.setattr(data_pipeline, "fetch_cb_basic", lambda _: pd.DataFrame({"ts_code": price.columns}))
    monkeypatch.setattr(data_pipeline, "resolve_completed_weekly_end", lambda *_, **__: "20261113")
    monkeypatch.setattr(data_pipeline, "OUT_BASIC", str(tmp_path / "basic.csv"))
    monkeypatch.setattr(data_pipeline, "OUT_PRICE", str(tmp_path / "price.csv"))
    monkeypatch.setattr(data_pipeline, "OUT_AMOUNT", str(tmp_path / "amount.csv"))
    price.to_csv(data_pipeline.OUT_PRICE)
    before = Path(data_pipeline.OUT_PRICE).read_bytes()
    def alternate(date):
        assert available != "primary", "covered dates should not query alternate sources"
        if available == "missing":
            raise requests.ConnectionError("feed unavailable")
        return pd.DataFrame({
            "trade_date": date, "ts_code": price.columns, "close": 110.0,
            "bond_value": 100.0, "premium": 10.0,
        })
    monkeypatch.setattr(bond_floor_sources, "eastmoney_history", alternate)
    monkeypatch.setattr(bond_floor_sources, "eastmoney_close_snapshot", alternate)
    monkeypatch.setattr(data_pipeline, "fetch_cb_daily", lambda *_: {
        "price": price * 1.1, "amount": price,
        "provider_bond_value": price if available == "primary" else price * np.nan,
    })
    class ReachedConversion(Exception):
        pass
    def stop(*_, **__):
        raise ReachedConversion
    monkeypatch.setattr(data_pipeline, "load_conversion_price_events", stop)
    ready = available != "missing"
    with pytest.raises(ReachedConversion if ready else DataContractError,
                       match=None if ready else "Observed bond floor sources"):
        data_pipeline.run_pipeline("20261107", "20261113", weekly_validation=True)
    assert (Path(data_pipeline.OUT_PRICE).read_bytes() != before) == ready
    assert Path(data_pipeline.OUT_BASIC).exists() == ready


def test_bond_floor_alternates_keep_primary_and_require_matching_session(monkeypatch):
    date = pd.Timestamp("2026-11-27")
    codes = [f"{i:06d}.SH" for i in range(1, 8)]
    primary = pd.DataFrame([[93.0] + [np.nan] * 6], index=[date], columns=codes)
    close = pd.DataFrame(110.0, index=[date], columns=codes)
    dated = pd.DataFrame([
        (date, codes[0], 110, 100, 10),
        (date, codes[1], 110, 100, 10),
        (date - pd.Timedelta(days=1), codes[2], 110, 100, 10),
        (date, codes[3], 111, 100, 11),
        (date, codes[4], 110, 100, 2),
        (date, codes[5], 110, 100, 10),
        (date, codes[5], 110, 110, 0),
    ], columns=bond_floor_sources.COLUMNS)
    snapshot = pd.DataFrame([(date, codes[6], 110, 100, 10)], columns=dated.columns)
    monkeypatch.setattr(bond_floor_sources, "eastmoney_history", lambda _: dated)
    monkeypatch.setattr(bond_floor_sources, "eastmoney_close_snapshot", lambda _: snapshot)
    floors, sources = bond_floor_sources.fill_bond_floors(primary, close, 0.98, 1)
    assert floors.loc[date].dropna().to_dict() == {codes[0]: 93, codes[1]: 100, codes[6]: 100}
    assert sources.loc[date].dropna().to_dict() == {
        codes[1]: "Eastmoney history", codes[6]: "Eastmoney close snapshot",
    }


def test_retry_can_skip_reacquisition_when_no_new_week_is_open(monkeypatch):
    class Weekend:
        def trade_cal(self, **_):
            return pd.DataFrame({"cal_date": ["20261128"], "is_open": [0]})

    monkeypatch.setattr(data_pipeline, "init_tushare", Weekend)
    def unexpected_fetch(_):
        pytest.fail("A retry with verified pricing should resume downstream")
    monkeypatch.setattr(data_pipeline, "fetch_cb_basic", unexpected_fetch)
    data_pipeline.run_pipeline("20261128", "20261127", weekly_validation=True)
    assert data_pipeline.resolve_completed_weekly_end(
        Weekend(), start="20261128", requested_end="20261128", allow_no_completed=True,
    ) is None


def test_calendar_uses_sina_only_within_published_dates(monkeypatch):
    class EmptyPrimary:
        def trade_cal(self, **_):
            return pd.DataFrame()

    dates = pd.to_datetime(["2026-11-20", "2026-11-23", "2026-11-27", "2026-11-30"])
    monkeypatch.setattr(market_calendar_source, "fetch_sina_calendar", lambda: dates)
    assert data_pipeline.fetch_trade_dates(EmptyPrimary(), "20261121", "20261128") == [
        "20261123", "20261127",
    ]
    with pytest.raises(DataContractError, match="Sina SSE calendar does not cover"):
        data_pipeline.fetch_trade_dates(EmptyPrimary(), "20261128", "20261201")


def test_strategy_calendar_falls_back_through_its_future_session_window(monkeypatch, tmp_path):
    class EmptyPrimary:
        def query(self, *_args, **_kwargs):
            return pd.DataFrame()

    dates = pd.to_datetime(["2026-11-27", "2026-11-30", "2026-12-17"])
    monkeypatch.setattr(market_calendar_source, "fetch_sina_calendar", lambda: dates)
    calendar = strategy_data.fetch_strategy_calendar(
        EmptyPrimary(), tmp_path, "2026-11-27", "2026-11-27",
    )
    assert calendar.cal_date.tolist() == ["20261127", "20261130", "20261217"]


def test_bond_floor_audit_tracks_only_current_alternate_cells(monkeypatch, tmp_path):
    path = tmp_path / "sources.csv"
    monkeypatch.setattr(data_pipeline, "OUT_FLOOR_SOURCES", str(path))
    date = pd.Timestamp("2026-11-27")
    prices = pd.DataFrame({"110081.SH": [96.0], "123001.SZ": [99.0]}, index=[date])
    sources = pd.DataFrame("Eastmoney history", index=prices.index, columns=prices.columns)
    data_pipeline.save_bond_floor_sources(prices, sources)
    data_pipeline.save_bond_floor_sources(prices[["110081.SH"]])
    assert pd.read_csv(path).to_dict("records") == [{
        "trade_date": "2026-11-27", "ts_code": "123001.SZ",
        "source": "Eastmoney history", "bond_value": 99.0,
    }]


def test_cb_basic_explicitly_requests_nondefault_maturity_price() -> None:
    pro = FakePro()

    result = data_pipeline.fetch_cb_basic(pro)

    assert "maturity_call_price" in pro.cb_basic_fields.split(",")
    assert result.loc[0, "maturity_call_price"] == pytest.approx(110.0)


def test_exchangeable_bonds_are_excluded_from_research_universe() -> None:
    basic = pd.DataFrame(
        {
            "ts_code": [
                "110001.SH",
                "120001.SZ",
                "132001.SH",
                "123999.SZ",
                "123998.SZ",
                "124017.SZ",
            ],
            "bond_short_name": [
                "普通转债",
                "16以岭EB",
                "14宝钢EB",
                "名称识别债",
                "后缀识别EB",
                "TCL定转2",
            ],
            "bond_full_name": [
                "公开发行可转换公司债券",
                "普通名称",
                "普通名称",
                "某集团公开发行可交换公司债券",
                "普通名称",
                "非公开发行可转换公司债券",
            ],
        }
    )

    result = data_pipeline.filter_exchangeable_bonds(basic)

    assert result["ts_code"].tolist() == [
        "110001.SH",
        "124017.SZ",
    ]


def test_bond_cache_merge_cannot_reintroduce_exchangeable_columns() -> None:
    dates = pd.to_datetime(["2024-01-05", "2024-01-12"])
    existing = pd.DataFrame(
        {
            "110001.SH": [100.0, 101.0],
            "132001.SH": [90.0, 91.0],
        },
        index=dates,
    )
    new = pd.DataFrame(
        {"110001.SH": [102.0]},
        index=pd.to_datetime(["2024-01-12"]),
    )

    result = data_pipeline._merge_bond_wide(
        existing,
        new,
        bond_codes=pd.Index(["110001.SH", "123999.SZ"]),
    )

    # An eligible code with no observations must not inflate every cache with
    # an all-NaN column.
    assert result.columns.tolist() == ["110001.SH"]
    assert result.loc[pd.Timestamp("2024-01-12"), "110001.SH"] == 102.0


def test_cb_daily_queries_each_open_date_to_avoid_row_limit_truncation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()

    result = data_pipeline.fetch_cb_daily(pro, "20240101", "20240103")

    assert [call.get("trade_date") for call in pro.cb_daily_calls] == [
        "20240102",
        "20240103",
    ]
    assert list(result["price"].index) == list(
        pd.to_datetime(["20240102", "20240103"])
    )


def test_cb_daily_rejects_empty_open_date_instead_of_checkpointing_it(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data_pipeline,
        "CB_DAILY_CHECKPOINT_ROOT",
        str(tmp_path / "cb_daily_checkpoint"),
    )

    class EmptySecondDayPro(FakePro):
        def cb_daily(self, **kwargs):
            if kwargs["trade_date"] == "20240103":
                self.cb_daily_calls.append(kwargs)
                return pd.DataFrame()
            return super().cb_daily(**kwargs)

    with pytest.raises(DataContractError, match="20240103"):
        data_pipeline.fetch_cb_daily(
            EmptySecondDayPro(), "20240101", "20240103"
        )


def test_weekly_rebuild_caps_end_at_last_completed_week() -> None:
    class CurrentWeekPro(FakePro):
        def trade_cal(self, **kwargs):
            return pd.DataFrame(
                {
                    "cal_date": [
                        "20260724",
                        "20260727",
                        "20260728",
                    ],
                    "is_open": [1, 1, 1],
                }
            )

    resolved = data_pipeline.resolve_completed_weekly_end(
        CurrentWeekPro(),
        start="20260724",
        requested_end="20260728",
        as_of=pd.Timestamp("2026-07-28 12:00:00"),
    )

    assert resolved == "20260724"


def test_historical_midweek_end_rolls_back_to_prior_completed_week() -> None:
    class HistoricalMidweekPro(FakePro):
        def trade_cal(self, **kwargs):
            return pd.DataFrame(
                {
                    "cal_date": [
                        "20240105",
                        "20240108",
                        "20240109",
                        "20240110",
                    ],
                    "is_open": [1, 1, 1, 1],
                }
            )

    resolved = data_pipeline.resolve_completed_weekly_end(
        HistoricalMidweekPro(),
        start="20240105",
        requested_end="20240110",
        as_of=pd.Timestamp("2026-07-28 12:00:00"),
    )

    assert resolved == "20240105"


def test_holiday_friday_uses_last_open_date_in_completed_week() -> None:
    class HolidayFridayPro(FakePro):
        def trade_cal(self, **kwargs):
            return pd.DataFrame(
                {
                    "cal_date": [
                        "20260619",
                        "20260622",
                        "20260623",
                        "20260624",
                        "20260625",
                        "20260626",
                    ],
                    "is_open": [1, 1, 1, 1, 1, 0],
                }
            )

    resolved = data_pipeline.resolve_completed_weekly_end(
        HolidayFridayPro(),
        start="20260619",
        requested_end="20260626",
        as_of=pd.Timestamp("2026-07-28 12:00:00"),
    )

    assert resolved == "20260625"


def test_weekly_pipeline_uses_completed_week_end_for_cb_daily(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    pro = FakePro()
    observed_end: list[str] = []

    monkeypatch.setattr(data_pipeline, "init_tushare", lambda: pro)
    monkeypatch.setattr(
        data_pipeline,
        "resolve_completed_weekly_end",
        lambda *args, **kwargs: "20260724",
    )
    monkeypatch.setattr(
        data_pipeline,
        "fetch_cb_basic",
        lambda _: pd.DataFrame({"ts_code": ["123001.SZ"]}),
    )
    monkeypatch.setattr(
        data_pipeline,
        "OUT_BASIC",
        str(tmp_path / "cb_basic_info.csv"),
    )

    class PipelineStopped(Exception):
        pass

    def capture_cb_daily(_, start: str, end: str):
        observed_end.append(end)
        raise PipelineStopped

    monkeypatch.setattr(data_pipeline, "fetch_cb_daily", capture_cb_daily)

    with pytest.raises(PipelineStopped):
        data_pipeline.run_pipeline(
            start="20170101",
            end="20260728",
            rebuild_all=True,
            weekly_validation=True,
        )

    assert observed_end == ["20260724"]


def test_resolved_weekly_end_is_validated_after_data_ready_cutoff() -> None:
    cutoff = data_pipeline.weekly_validation_cutoff("20260724")

    assert cutoff == pd.Timestamp("2026-07-24 16:00:00")


@pytest.mark.parametrize('field', ['close', 'amount'])
def test_cb_daily_requires_positive_close_and_turnover(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    field: str,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data_pipeline,
        "CB_DAILY_CHECKPOINT_ROOT",
        str(tmp_path / "cb_daily_checkpoint"),
    )

    class InactiveBondPro(FakePro):
        def cb_daily(self, **kwargs):
            frame = super().cb_daily(**kwargs)
            if kwargs['trade_date'] == '20240102':
                frame[field] = 0.0
            return frame

    result = data_pipeline.fetch_cb_daily(
        InactiveBondPro(), "20240101", "20240103"
    )

    prices = result['price']['123001.SZ'].reindex(pd.to_datetime(['2024-01-02', '2024-01-03']))
    assert pd.isna(prices.iloc[0])
    assert prices.iloc[1] == 101.0


def test_market_price_retry_clears_only_unverified_no_trade_closes(tmp_path):
    dates = pd.to_datetime(['2026-11-27', '2026-12-04'])
    existing = pd.DataFrame({'A': [100., 100.], 'B': [101., 102.]}, index=dates)
    fresh = pd.DataFrame({'A': [np.nan, np.nan], 'B': [np.nan, 103.]}, index=dates)
    amount = pd.DataFrame({'A': [0., 0.], 'B': [np.nan, 200.]}, index=dates)
    (tmp_path/'CCB_Model_Manifest.json').write_text('{"input_cutoff":"2026-11-27"}')
    result = data_pipeline._merge_market_prices(
        existing, fresh, amount, bond_codes=existing.columns,
        verified_through=data_pipeline.latest_verified_cutoff(tmp_path),
    )
    pd.testing.assert_series_equal(result.iloc[0], existing.iloc[0])
    assert pd.isna(result.at[dates[1], 'A'])
    assert result.at[dates[1], 'B'] == 103.


def test_cb_daily_resumes_from_completed_checkpoint_batches(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data_pipeline,
        "CB_DAILY_CHECKPOINT_ROOT",
        str(tmp_path / "cb_daily_checkpoint"),
    )
    monkeypatch.setattr(data_pipeline, "CB_DAILY_CHECKPOINT_EVERY", 1)

    class InterruptOncePro(FakePro):
        def __init__(self) -> None:
            super().__init__()
            self.fail_once = True

        def cb_daily(self, **kwargs):
            if kwargs["trade_date"] == "20240103" and self.fail_once:
                self.fail_once = False
                self.cb_daily_calls.append(kwargs)
                raise RuntimeError("simulated interruption")
            return super().cb_daily(**kwargs)

    pro = InterruptOncePro()
    with pytest.raises(DataContractError, match="20240103"):
        data_pipeline.fetch_cb_daily(pro, "20240101", "20240103")

    result = data_pipeline.fetch_cb_daily(pro, "20240101", "20240103")

    queried_dates = [call["trade_date"] for call in pro.cb_daily_calls]
    assert queried_dates.count("20240102") == 1
    assert queried_dates.count("20240103") == 2
    assert list(result["price"].index) == list(
        pd.to_datetime(["20240102", "20240103"])
    )
    assert not (tmp_path / "cb_daily_checkpoint").exists()


def test_conversion_price_events_are_downloaded_in_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()

    result = data_pipeline.fetch_conversion_price_events(
        pro,
        ["123001.SZ", "123002.SZ", "123003.SZ"],
        batch_size=2,
    )

    assert pro.price_change_calls == ["123001.SZ,123002.SZ", "123003.SZ"]
    assert set(result["ts_code"]) == {"123001.SZ", "123002.SZ", "123003.SZ"}


def test_rating_download_uses_cb_rating_and_announcement_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()
    dates = pd.to_datetime(["2023-12-29", "2024-01-02"])
    price = pd.DataFrame(
        {"123001.SZ": [100.0, 101.0]},
        index=dates,
    )

    result = data_pipeline.fetch_ratings(pro, price)

    assert pro.rating_calls == ["123001.SZ"]
    assert pd.isna(result.loc[pd.Timestamp("2023-12-29"), "123001.SZ"])
    assert result.loc[pd.Timestamp("2024-01-02"), "123001.SZ"] == "AA"


def test_bond_floor_rejects_missing_contractual_coupon() -> None:
    dates = pd.to_datetime(["2024-01-02"])
    maturity = pd.DataFrame({"123001.SZ": [2.0]}, index=dates)
    basic = pd.DataFrame(
        {
            "ts_code": ["123001.SZ"],
            "par_value": [100.0],
            "interest_freq": [1],
            "rate_clause": [np.nan],
            "value_date": ["20220101"],
        }
    )
    curve = pd.DataFrame({1.0: [0.02], 3.0: [0.025]}, index=dates)

    with pytest.raises(DataContractError, match="coupon"):
        data_pipeline.calc_bond_floor_dcf(basic, maturity, curve)


def test_stock_market_value_batches_by_trade_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data_pipeline,
        "fetch_trade_dates",
        lambda *_: ["20240102"],
    )

    class DailyBasicPro:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def daily_basic(self, **kwargs):
            self.calls.append(kwargs)
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "000002.SZ", "000003.SZ"],
                    "trade_date": [kwargs["trade_date"]] * 3,
                    "total_mv": [500_000.0, 600_000.0, 700_000.0],
                }
            )

    pro = DailyBasicPro()
    basic = pd.DataFrame(
        {
            "ts_code": ["123001.SZ", "123002.SZ"],
            "stk_cd": ["000001.SZ", "000002.SZ"],
        }
    )
    price = pd.DataFrame(
        {"123001.SZ": [100.0], "123002.SZ": [101.0]},
        index=pd.to_datetime(["20240102"]),
    )

    result = data_pipeline.fetch_stock_mv(
        pro, basic, price, "20240101", "20240103"
    )

    assert [call["trade_date"] for call in pro.calls] == ["20240102"]
    assert result.loc[pd.Timestamp("2024-01-02"), "123001.SZ"] == pytest.approx(
        500_000.0
    )


def test_bps_query_uses_announcement_history_not_report_period_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()
    basic = pd.DataFrame(
        {"ts_code": ["123001.SZ"], "stk_cd": ["000001.SZ"]}
    )
    dates = pd.to_datetime(["2024-01-02", "2024-01-05"])
    price = pd.DataFrame({"123001.SZ": [100.0, 101.0]}, index=dates)

    result = data_pipeline.fetch_bps(
        pro, basic, price, "20240101", "20240105"
    )

    assert pro.fina_indicator_calls == [
        {
            "ts_code": "000001.SZ",
            "start_date": "20220101",
            "end_date": "20231231",
            "fields": "ts_code,ann_date,end_date,bps,update_flag",
        },
        {
            "ts_code": "000001.SZ",
            "start_date": "20240101",
            "end_date": "20241231",
            "fields": "ts_code,ann_date,end_date,bps,update_flag",
        },
    ]
    assert result["123001.SZ"].tolist() == [12.5, 12.5]


def test_bps_incremental_cache_reduces_history_to_one_two_year_chunk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    pro = FakePro()
    basic = pd.DataFrame(
        {"ts_code": ["123001.SZ"], "stk_cd": ["000001.SZ"]}
    )
    price = pd.DataFrame(
        {"123001.SZ": [100.0]},
        index=pd.to_datetime(["2024-01-02"]),
    )

    data_pipeline.fetch_bps(
        pro,
        basic,
        price,
        "20240101",
        "20240105",
        incremental_cache_available=True,
    )

    assert pro.fina_indicator_calls == [
        {
            "ts_code": "000001.SZ",
            "start_date": "20230101",
            "end_date": "20241231",
            "fields": "ts_code,ann_date,end_date,bps,update_flag",
        }
    ]


def test_bps_prefilter_keeps_uncached_bonds_without_new_disclosures(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)

    class NoNewDisclosuresPro(FakePro):
        def disclosure_date(self, **kwargs):
            return pd.DataFrame(columns=["ts_code", "actual_date"])

    codes = [f"123{i:03d}.SZ" for i in range(51)]
    stocks = [f"000{i:03d}.SZ" for i in range(51)]
    cache = tmp_path / "bps.csv"
    pd.DataFrame(10.0, index=pd.to_datetime(["2023-12-29"]),
                 columns=codes[:-2]).assign(**{codes[-2]: np.nan}).to_csv(cache)
    monkeypatch.setattr(data_pipeline, "OUT_BPS", str(cache))
    price = pd.DataFrame(100.0, index=pd.to_datetime(["2024-01-02"]), columns=codes)
    pro = NoNewDisclosuresPro()

    result = data_pipeline.fetch_bps(
        pro, pd.DataFrame({"ts_code": codes, "stk_cd": stocks}), price,
        "20240101", "20240105", incremental_cache_available=True,
    )

    assert {call["ts_code"] for call in pro.fina_indicator_calls} == set(stocks[-2:])
    assert result[codes[-2:]].iloc[0].tolist() == [12.5, 12.5]
    assert result[codes[:-2]].isna().all().all()


def test_bps_query_fails_closed_when_any_underlying_request_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)

    class FailingBpsPro(FakePro):
        def fina_indicator(self, **kwargs):
            raise RuntimeError("source unavailable")

    basic = pd.DataFrame(
        {"ts_code": ["123001.SZ"], "stk_cd": ["000001.SZ"]}
    )
    price = pd.DataFrame(
        {"123001.SZ": [100.0]},
        index=pd.to_datetime(["2024-01-02"]),
    )

    with pytest.raises(DataContractError, match="fina_indicator failed"):
        data_pipeline.fetch_bps(
            FailingBpsPro(), basic, price, "20240101", "20240105"
        )


def test_bps_same_announcement_prefers_latest_report_period(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)

    class SameAnnouncementPro(FakePro):
        def fina_indicator(self, **kwargs):
            self.fina_indicator_calls.append(kwargs)
            if kwargs["start_date"] != "20240101":
                return pd.DataFrame()
            return pd.DataFrame(
                {
                    "ts_code": [kwargs["ts_code"], kwargs["ts_code"]],
                    "ann_date": ["20240101", "20240101"],
                    "end_date": ["20231231", "20230930"],
                    "bps": [13.0, 11.0],
                }
            )

    basic = pd.DataFrame(
        {"ts_code": ["123001.SZ"], "stk_cd": ["000001.SZ"]}
    )
    price = pd.DataFrame(
        {"123001.SZ": [100.0]},
        index=pd.to_datetime(["2024-01-02"]),
    )

    result = data_pipeline.fetch_bps(
        SameAnnouncementPro(), basic, price, "20240101", "20240105"
    )

    assert result.loc[pd.Timestamp("2024-01-02"), "123001.SZ"] == pytest.approx(
        13.0
    )


def test_observed_bond_floor_is_masked_to_actual_market_cells() -> None:
    dates = pd.to_datetime(["2024-01-02", "2024-01-03"])
    price = pd.DataFrame({"123001.SZ": [101.0, np.nan]}, index=dates)
    provider_value = pd.DataFrame({"123001.SZ": [96.2, 96.4]}, index=dates)

    floor = data_pipeline.build_observed_bond_floor(
        provider_bond_value=provider_value,
        market_price=price,
    )

    assert floor.loc[pd.Timestamp("2024-01-02"), "123001.SZ"] == pytest.approx(
        96.2
    )
    assert pd.isna(floor.loc[pd.Timestamp("2024-01-03"), "123001.SZ"])


def test_clause_cache_uses_akshare_contract_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_detail(symbol: str):
        assert symbol == "123001"
        return pd.DataFrame(
            {
                "SECURITY_CODE": ["123001"],
                "RESALE_CLAUSE": [
                    "最后两个计息年度，连续三十个交易日低于转股价的70%时回售。"
                ],
                "REDEEM_CLAUSE": [
                    "到期按面值上浮8%赎回；连续三十个交易日中至少十五个交易日"
                    "不低于转股价的130%，或余额不足3,000万元。"
                ],
                "PAR_VALUE": [100.0],
            }
        )

    monkeypatch.setattr(data_pipeline.ak, "bond_zh_cov_info", fake_detail)
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)

    result = data_pipeline.fetch_clause_terms_akshare(["123001.SZ"])

    row = result.set_index("ts_code").loc["123001.SZ"]
    assert row["source_ok"]
    assert row["put_trigger_ratio"] == pytest.approx(0.70)
    assert row["redeem_trigger_ratio"] == pytest.approx(1.30)
    assert row["redeem_required_days"] == 15
    assert row["maturity_redemption_price"] == pytest.approx(108.0)


def test_load_clause_terms_reuses_valid_retry_cache(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cache = tmp_path / "cb_clause_terms.csv"
    pd.DataFrame(
        {
            "ts_code": ["123001.SZ", "123002.SZ"],
            "source_ok": [True, True],
            "maturity_redemption_price": [110.0, 108.0],
        }
    ).to_csv(cache, index=False)
    monkeypatch.setattr(data_pipeline, "OUT_CLAUSES", str(cache))
    monkeypatch.setattr(
        data_pipeline,
        "fetch_clause_terms_akshare",
        lambda _: pytest.fail("valid retry cache should be reused"),
    )

    result = data_pipeline.load_clause_terms(
        ["123001.SZ", "123002.SZ"],
        reuse_cache=True,
    )

    assert result["ts_code"].tolist() == ["123001.SZ", "123002.SZ"]


def test_cached_yield_curve_preserves_float_precision(monkeypatch, tmp_path):
    cache = tmp_path / 'rf_yield_cache.csv'
    cache.write_text(',1.0,3.0\n2026-10-23,0.012345678901234567,0.023456789012345678\n')
    monkeypatch.setattr(data_pipeline, 'RF_CACHE', str(cache))
    expected = pd.read_csv(cache, index_col=0, parse_dates=True, float_precision='round_trip')
    actual = data_pipeline.fetch_yield_curve('20261023', '20261023')
    np.testing.assert_array_equal(actual.to_numpy(), expected.to_numpy())


def test_late_yields_cannot_change_the_latest_verified_week(monkeypatch, tmp_path):
    cache = tmp_path / "rf_yield_cache.csv"
    cache.write_text(",1.0,3.0\n2026-12-17,0.010444,0.010784\n")
    monkeypatch.setattr(data_pipeline, "RF_CACHE", str(cache))
    (tmp_path / "BS_Model_Manifest.json").write_text('{"input_cutoff":"2026-12-11"}')
    (tmp_path / "CCB_Model_Manifest.json").write_text('{"input_cutoff":"2026-12-18"}')
    calls = []

    def delayed_release(*, start_date, end_date):
        calls.append((start_date, end_date))
        return pd.DataFrame({
            "曲线名称": ["中债国债收益率曲线"] * 4,
            "日期": ["2026-12-17", "2026-12-18", "2026-12-24", "2026-12-28"],
            "1年": [9., 1., 1.0431, 2.], "2年": [2.] * 4, "3年": [1.2] * 4,
        })

    monkeypatch.setattr(data_pipeline.ak, "bond_china_yield", delayed_release)
    result = data_pipeline.fetch_yield_curve("20261219", "20261225")
    assert calls == [("20261219", "20261225")]
    assert list(result.columns) == [1., 3.]
    assert list(result.index) == list(pd.to_datetime(["2026-12-17", "2026-12-24"]))
    assert result.iloc[0].tolist() == [0.010444, 0.010784]
    assert result.iloc[1, 0] == pytest.approx(0.010431)
    saved = cache.read_bytes()
    data_pipeline.fetch_yield_curve("20261219", "20261225")
    assert cache.read_bytes() == saved
    (tmp_path / "BS_Model_Manifest.json").write_text('{"input_cutoff":"2026-12-25"}')
    data_pipeline.fetch_yield_curve("20261219", "20261225")
    assert len(calls) == 2
    assert cache.read_bytes() == saved


def test_unpublished_yields_keep_observation_date_and_seven_day_limit(monkeypatch, tmp_path):
    cache = tmp_path / "rf_yield_cache.csv"
    cache.write_text(",1.0,3.0\n2026-12-18,0.0101,0.0107\n")
    saved = cache.read_bytes()
    monkeypatch.setattr(data_pipeline, "RF_CACHE", str(cache))
    monkeypatch.setattr(data_pipeline.ak, "bond_china_yield", lambda **kwargs: pd.DataFrame())

    curve = data_pipeline.fetch_yield_curve("20261219", "20261225")
    assert cache.read_bytes() == saved
    assert list(curve.index) == [pd.Timestamp("2026-12-18")]
    observed = data_pipeline.interpolate_observed_yield_curve
    assert observed(curve, pd.Timestamp("2026-12-25"), 2.0) == pytest.approx(0.0104)
    with pytest.raises(DataContractError, match="stale"):
        observed(curve, pd.Timestamp("2026-12-26"), 2.0)


def test_yield_curve_download_is_split_into_subannual_requests(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[tuple[str, str]] = []

    def fake_yield(*, start_date: str, end_date: str):
        calls.append((start_date, end_date))
        return pd.DataFrame(
            {
                "曲线名称": ["中债国债收益率曲线"],
                "日期": [pd.Timestamp(start_date)],
                "1年": [2.0],
                "3年": [2.5],
            }
        )

    monkeypatch.setattr(data_pipeline.ak, "bond_china_yield", fake_yield)
    monkeypatch.setattr(
        data_pipeline,
        "RF_CACHE",
        str(tmp_path / "rf_yield_cache.csv"),
    )

    result = data_pipeline.fetch_yield_curve("20170101", "20181231")

    assert calls == [
        ("20170101", "20171231"),
        ("20180101", "20181231"),
    ]
    assert list(result.columns) == [1.0, 3.0]


def test_tushare_retry_recovers_from_transient_disconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0

    def flaky_call():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise requests.ConnectionError("remote disconnected")
        return "ok"

    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)

    assert data_pipeline.call_tushare_with_retry(flaky_call) == "ok"
    assert attempts == 3


def test_observed_conversion_price_is_inverted_from_same_day_values() -> None:
    dates = pd.to_datetime(["2026-08-27", "2026-08-28"])
    conversion_value = pd.DataFrame(
        {"110084.SH": [98.13, 99.07]},
        index=dates,
    )
    stock_close = pd.DataFrame(
        {"600903.SH": [6.30, 6.36]},
        index=dates,
    )
    basic = pd.DataFrame(
        {
            "ts_code": ["110084.SH"],
            "stk_cd": ["600903.SH"],
            "par_value": [100.0],
        }
    )

    result = data_pipeline.derive_observed_conversion_price(
        observed_conversion_value=conversion_value,
        stock_close=stock_close,
        cb_basic=basic,
    )

    assert result["110084.SH"].tolist() == [6.42, 6.42]


def test_stock_close_download_batches_by_trade_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict] = []

    class DailyPro:
        def daily(self, **kwargs):
            calls.append(kwargs)
            return pd.DataFrame(
                {
                    "ts_code": ["600903.SH", "600000.SH"],
                    "trade_date": [kwargs["trade_date"]] * 2,
                    "close": [6.36, 10.0],
                }
            )

    monkeypatch.setattr(
        data_pipeline,
        "fetch_trade_dates",
        lambda *_: ["20260827", "20260828"],
    )
    monkeypatch.setattr(data_pipeline.time, "sleep", lambda _: None)
    price = pd.DataFrame(
        {"110084.SH": [132.29, 132.84]},
        index=pd.to_datetime(["2026-08-27", "2026-08-28"]),
    )
    basic = pd.DataFrame(
        {"ts_code": ["110084.SH"], "stk_cd": ["600903.SH"]}
    )

    result = data_pipeline.fetch_stock_close_matrix(
        DailyPro(), price, basic, "20260827", "20260828"
    )

    assert [call["trade_date"] for call in calls] == ["20260827", "20260828"]
    assert list(result.columns) == ["600903.SH"]


def test_conversion_event_cache_can_be_reused_without_api_call(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cache = tmp_path / "cb_conversion_price_events.csv"
    expected = pd.DataFrame(
        {
            "ts_code": ["110084.SH"],
            "change_date": ["20260801"],
            "convert_price_initial": [10.0],
            "convertprice_aft": [6.42],
        }
    )
    expected.to_csv(cache, index=False)
    monkeypatch.setattr(data_pipeline, "OUT_CONV_EVENTS", str(cache))
    monkeypatch.setattr(
        data_pipeline,
        "fetch_conversion_price_events",
        lambda *_: pytest.fail("cached retry must not call cb_price_chg"),
    )

    result = data_pipeline.load_conversion_price_events(
        object(),
        ["110084.SH"],
        reuse_cache=True,
    )

    assert result["ts_code"].tolist() == ["110084.SH"]


def test_holiday_weekly_end_validation_includes_thursday_session():
    cutoff = data_pipeline.weekly_validation_cutoff("20260924")
    assert cutoff == pd.Timestamp("2026-09-25 16:00:00")
    dates = data_pipeline.select_completed_weekly_dates(
        pd.bdate_range("2026-09-21", "2026-09-24"), as_of=cutoff)
    assert dates.tolist() == [pd.Timestamp("2026-09-24")]


@pytest.mark.parametrize("rebuild_all", [False, True])
def test_incremental_conversion_price_write_preserves_observed_history(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    rebuild_all: bool,
) -> None:
    code = "123001.SZ"
    old_dates = pd.to_datetime(["2026-09-23", "2026-09-24"])
    new_dates = pd.to_datetime(["2026-09-30"])
    old_conversion = pd.DataFrame({code: [np.nan, 6.42]}, index=old_dates)
    price = pd.DataFrame({code: [110.]}, index=new_dates)
    observed = pd.DataFrame({code: [5.9]}, index=new_dates)
    event_prices = pd.DataFrame({code: [7.1, 7.1, 7.1]}, index=old_dates.append(new_dates))
    for name in ("OUT_BASIC", "OUT_PRICE", "OUT_AMOUNT", "OUT_CONV_EVENTS", "OUT_CONV_PRICE"):
        monkeypatch.setattr(data_pipeline, name, str(tmp_path / f"{name}.csv"))
    old_conversion.to_csv(data_pipeline.OUT_CONV_PRICE)
    pd.DataFrame({code: [100., 101.]}, index=old_dates).to_csv(data_pipeline.OUT_PRICE)
    monkeypatch.setattr(data_pipeline, "init_tushare", lambda: object())
    monkeypatch.setattr(data_pipeline, "fetch_cb_basic", lambda _: pd.DataFrame({"ts_code": [code]}))
    monkeypatch.setattr(data_pipeline, "fetch_cb_daily", lambda *_: {
        "price": price, "amount": price, "convert_value": price,
    })
    monkeypatch.setattr(data_pipeline, "load_conversion_price_events", lambda *_, **__: pd.DataFrame())
    monkeypatch.setattr(data_pipeline, "build_conversion_price_matrix", lambda **_: event_prices)
    monkeypatch.setattr(data_pipeline, "fetch_stock_close_matrix", lambda *_: price)
    monkeypatch.setattr(data_pipeline, "derive_observed_conversion_price", lambda **_: observed)

    class PipelineStopped(Exception):
        pass

    def stop_after_conversion(*_, **__):
        raise PipelineStopped

    monkeypatch.setattr(data_pipeline, "load_clause_terms", stop_after_conversion)
    with pytest.raises(PipelineStopped):
        data_pipeline.run_pipeline("20260925", "20260930", rebuild_all=rebuild_all)
    result = pd.read_csv(data_pipeline.OUT_CONV_PRICE, index_col=0, parse_dates=True)
    assert result.loc[new_dates[0], code] == 5.9
    if rebuild_all:
        assert result.index.equals(new_dates)
    else:
        pd.testing.assert_frame_equal(result.loc[old_dates], old_conversion)


def test_existing_matrix_csv_roundtrip_preserves_history(tmp_path: Path) -> None:
    path = tmp_path / "matrix.csv"
    path.write_text(",113051.SH\n2026-09-24,219.50617283950615\n", encoding="utf-8")
    expected = pd.read_csv(path, index_col=0, parse_dates=True)
    existing = data_pipeline._load_existing(str(path))
    new = pd.DataFrame({"113051.SH": [220.]}, index=pd.to_datetime(["2026-09-30"]))
    data_pipeline._merge_wide(existing, new).to_csv(path)
    result = pd.read_csv(path, index_col=0, parse_dates=True)
    pd.testing.assert_frame_equal(result.loc[expected.index], expected, check_exact=True)


def test_incremental_basic_snapshot_preserves_verified_contract_terms(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fields = ["par_value", "value_date", "maturity_date", "maturity_call_price", "rate_clause"]
    existing = pd.DataFrame({
        "ts_code": ["123001.SZ"], "par_value": [100.], "value_date": [20200101],
        "maturity_date": [20260101], "maturity_call_price": [110.],
        "rate_clause": ["original complete coupons"], "remain_size": [10.],
    })
    fresh = pd.DataFrame({
        "ts_code": ["123001.SZ", "123002.SZ"], "par_value": [200., 100.],
        "value_date": [20210101, 20260930], "maturity_date": [20270101, 20320930],
        "maturity_call_price": [120., 115.], "rate_clause": ["truncated coupons", "new coupons"],
        "remain_size": [20., 30.],
    })
    path = tmp_path / "basic.csv"
    existing.to_csv(path, index=False)
    monkeypatch.setattr(data_pipeline, "OUT_BASIC", str(path))
    monkeypatch.setattr(data_pipeline, "init_tushare", lambda: object())
    monkeypatch.setattr(data_pipeline, "fetch_cb_basic", lambda _: fresh)

    class PipelineStopped(Exception):
        pass

    def stop_after_basic(*_):
        raise PipelineStopped

    monkeypatch.setattr(data_pipeline, "fetch_cb_daily", stop_after_basic)
    with pytest.raises(PipelineStopped):
        data_pipeline.run_pipeline("20260925", "20260930")
    result = pd.read_csv(path).set_index("ts_code")
    pd.testing.assert_series_equal(result.loc["123001.SZ", fields], existing.iloc[0][fields],
                                   check_dtype=False, check_names=False)
    assert result.loc["123001.SZ", "remain_size"] == 20.
    assert result.loc["123002.SZ", "rate_clause"] == "new coupons"
