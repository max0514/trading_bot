"""The Witness: a second official report cross-checks published frames and
alerts — never collects. A systematically wrong parse (千元 vs 元) must be caught.

The open-data and MOPS responses are real recordings cut down to a few
securities; see tests/fixtures/witness/README.md.
"""
import datetime as dt

import pandas as pd
import pytest

from twlab import registry, witness
from twlab.witness import Probe

from conftest import FakeSession, load_fixture, load_text_fixture

FRIDAY = pd.Timestamp("2026-12-18")
NOW = dt.datetime(2026, 12, 20, 23, 30)          # the weekly Sunday run

OPEN_DATA = {
    "STOCK_DAY_ALL": "twse_stock_day_all",
    "tpex_mainboard_daily_close_quotes": "tpex_mainboard_daily_close_quotes",
    "BWIBBU_ALL": "twse_bwibbu_all",
    "tpex_mainboard_peratio_analysis": "tpex_mainboard_peratio_analysis",
    "t187ap05_L": "twse_t187ap05_l",
    "mopsfin_t187ap05_O": "tpex_mopsfin_t187ap05_o",
    "TWT44U": "twse_twt44u",
    "tpex_3insti_daily_trading": "tpex_3insti_daily_trading",
    "tpex_mainboard_margin_balance": "tpex_mainboard_margin_balance",
    "tpex_margin_sbl": "tpex_margin_sbl",
}


def mops_pages() -> dict[str, str]:
    """{request fragment: recorded summary page}, for 114 Q3 to 115 Q1."""
    return {
        f"ajax_{page}?encodeURIComponent=1&step=1&firstin=1&off=1&isQuery=Y"
        f"&TYPEK={market}&year={year}&season={quarter:02d}":
            load_text_fixture(f"mops_{page}_{market}_{year}_{quarter}.html", "witness")
        for page in ("t163sb04", "t163sb05") for market in ("sii", "otc")
        for year, quarter in ((114, 3), (114, 4), (115, 1))
    }


@pytest.fixture
def official() -> FakeSession:
    """Every second report, as recorded."""
    short_sale = {
        "TWT93U": load_fixture("twse_twt93u_20261218.json", "security_lending_sell"),
        "margin/sbl": load_fixture("tpex_margin_sbl_20261218.json", "security_lending_sell"),
    }
    return FakeSession({**{f: load_fixture(f"{name}_20261218.json", "witness")
                           for f, name in OPEN_DATA.items()}, **short_sale, **mops_pages()})


def publish(store, dataset, frequency="daily", **fields):
    """Publish Wide Frames given as {Field: {Stock ID: value}} for one date."""
    dates = {"daily": "2026-12-18", "monthly": "2026-12-10", "quarterly": "2026-05-15"}
    index = pd.DatetimeIndex([dates[frequency]], name="date")
    store.write_frames(dataset, {f: pd.DataFrame(v, index=index, dtype=float)
                                 for f, v in fields.items()}, now=NOW, frequency=frequency)


def runs(mongo, dataset="price"):
    return [r for r in mongo.runs(dataset) if r["status"].startswith("witness")]


# ── what each Probe reads ──────────────────────────────────────────────────

# (Dataset, Field) -> what the recorded reports say, read off them by hand and
# in our units. 6488 環球晶 is 上櫃, 2330 and 2317 上市.
EXPECTED = {
    ("price", "收盤價"): {"2330": 2125.0, "6488": 529.0},
    ("price", "成交股數"): {"2330": 54_350_348, "6488": 10_720_785},
    ("price_earning_ratio", "本益比"): {"2330": 21.63, "6488": 29.79},
    ("monthly_revenue", "當月營收"): {"2330": 561_906_541, "6488": 5_035_382},
    ("institutional_investors_trading_summary", "投信買賣超股數"):
        {"2317": 13_271_665, "6488": -323_000},
    ("margin_transactions", "融券今日餘額"): {"2330": 18, "6488": 49},      # 張, from 股
    ("margin_transactions", "融資今日餘額"): {"6488": 7828},
    ("security_lending_sell", "借券賣出餘額"): {"6488": 9_707_000},
    ("foreign_investors_shareholding", "發行股數"): {"6488": 528_113_725},
    ("financial_statement", "資產總額"): {"2330": 8_660_949_685, "6488": 211_036_922},
    ("fundamental_features", "營業利益"): {"2330": 658_966_142},
    ("fundamental_features", "營業毛利率"): {"2330": 100 * 751_295_421 / 1_134_103_440},
    ("fundamental_features", "營業利益率"): {"2330": 100 * 658_966_142 / 1_134_103_440},
    ("fundamental_features", "每股稅後淨利"): {"2330": 22.08},
}


def test_every_probe_is_covered_here():
    assert {(p.dataset, p.field) for p in witness.PROBES} == set(EXPECTED)


@pytest.mark.parametrize("probe", witness.PROBES, ids=lambda p: f"{p.dataset}:{p.field}")
def test_each_probe_reads_its_second_report_in_our_unit(probe, official):
    spec = registry.get_spec(probe.dataset)
    asked = {"quarterly": "2026-05-15"}.get(spec.frequency, "2026-12-18")
    answers = probe.read(witness.Reports(official), [pd.Timestamp(asked)])
    dated = {"monthly": "2026-12-10"}.get(spec.frequency, asked)   # Statutory Deadline
    for stock_id, value in EXPECTED[probe.dataset, probe.field].items():
        assert answers[pd.Timestamp(dated)][stock_id] == pytest.approx(value), stock_id


def test_q4_is_the_annual_summary_less_three_quarters(official):
    """TSMC's fourth quarter of 2025, which no page states on its own."""
    reports = witness.Reports(official)
    revenue = witness._single_quarter(reports, 2025, 4, "營業收入")
    assert revenue["2330"] == 1_046_090_421
    assert len(official.calls) == len(set(official.calls)) == 4        # two quarters × two markets


# ── comparing and logging ──────────────────────────────────────────────────

GOOD_PRICE = {"收盤價": {"2330": 2125.0, "6488": 529.0},
              "成交股數": {"2330": 54_350_348, "6488": 10_720_785}}


def test_agreement_is_logged_once_per_dataset(store, mongo, official):
    publish(store, "price", **GOOD_PRICE)
    reports = witness.run_witness(store, mongo, official, now=NOW)
    assert [(r.field, r.checked, r.mismatches) for r in reports] == [("收盤價", 2, []), ("成交股數", 2, [])]
    assert [r["status"] for r in runs(mongo)] == ["witness_ok"]
    assert len(official.calls) == 2              # both Probes read the same two files


def test_unit_error_is_flagged_as_an_alert(store, mongo, official):
    publish(store, "monthly_revenue", "monthly",
            當月營收={"2330": 561_906_541_000, "6488": 5_035_382_000})      # 元, not 千元
    report, = witness.run_witness(store, mongo, official, now=NOW)
    assert len(report.mismatches) == 2 and not report.ok
    run, = runs(mongo, "monthly_revenue")
    assert run["status"] == "witness_alert"
    assert "當月營收 2330 2026-12-10" in run["detail"][0] and "witness=" in run["detail"][0]


def test_gaps_are_reported_not_treated_as_mismatches(store, mongo, official):
    publish(store, "price", 收盤價={"2330": 2125.0, "9999": 1.0})
    report, = witness.run_witness(store, mongo, official, now=NOW)
    assert (report.checked, report.missing, report.ok) == (2, 1, True)
    run, = runs(mongo)
    assert run["status"] == "witness_ok" and "1 of 2 cells unanswered" in run["detail"][-1]


def test_a_day_we_never_published_is_an_alert(store, mongo, official):
    """The open-data file is for Friday; our newest row is Thursday's."""
    index = pd.DatetimeIndex(["2026-12-17"], name="date")
    store.write_frames("price", {"收盤價": pd.DataFrame({"2330": [2090.0]}, index=index)}, now=NOW)
    report, = witness.run_witness(store, mongo, official, now=NOW)
    assert report.absent == ["2026-12-18"] and not report.ok
    assert "we do not" in runs(mongo)[0]["detail"][0]


def test_a_period_that_is_not_due_yet_is_not_an_alert(store, mongo, official):
    """MOPS lists November revenue as companies file it, before the 10th."""
    index = pd.DatetimeIndex(["2026-11-10"], name="date")
    store.write_frames("monthly_revenue", {"當月營收": pd.DataFrame({"2330": [1.0]}, index=index)},
                       now=NOW, frequency="monthly")
    early = dt.datetime(2026, 12, 6, 23, 30)
    assert witness.run_witness(store, mongo, official, now=early) == []
    assert runs(mongo, "monthly_revenue") == []


def test_an_unreadable_report_is_an_alert_and_does_not_stop_the_others(store, mongo, official):
    publish(store, "price", **GOOD_PRICE)
    publish(store, "price_earning_ratio", 本益比={"2330": 21.63})

    class Renamed:
        def get_json(self, url, params=None):
            payload = official.get_json(url, params)
            return [{"Unknown": 1}] if "STOCK_DAY_ALL" in url else payload

    witness.run_witness(store, mongo, Renamed(), now=NOW)
    price, = runs(mongo)
    assert price["status"] == "witness_alert" and "unreadable" in price["detail"][0]
    assert runs(mongo, "price_earning_ratio")[0]["status"] == "witness_ok"


def test_a_few_restatements_are_tolerated_where_the_probe_allows_them(store):
    agreed = {str(n): 100.0 for n in range(1000, 1100)}
    publish(store, "financial_statement", "quarterly", 資產總額=agreed)

    def check(restated):
        theirs = {**agreed, **{str(1000 + n): 90.0 for n in range(restated)}}
        probe = Probe("financial_statement", "資產總額",
                      lambda reports, dates: {dates[0]: theirs}, allowed=witness.RESTATED)
        return witness.check(probe, store, witness.Reports(None), now=NOW)

    assert check(2).ok and len(check(2).mismatches) == 2
    assert not check(3).ok


def test_dated_reports_compare_the_newest_row_and_some_older_ones():
    import random
    frame = pd.DataFrame({"2330": range(100)}, index=pd.date_range("2026-01-01", periods=100))
    drawn = witness._draw_dates(frame, 3, random.Random(1))
    assert len(drawn) == 3 and drawn[-1] == frame.index[-1]
    assert all(d >= frame.index[-witness.RECENT_ROWS] for d in drawn)


def test_unmaterialized_datasets_are_skipped(store, mongo):
    assert witness.run_witness(store, mongo, FakeSession({}), now=NOW) == []
