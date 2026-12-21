"""margin_transactions across the three seams: 融資融券 from TWSE MI_MARGN and
TPEx margin/balance, against real recordings of 2026-12-18 and of the archive's
first day, 2009-01-05."""
import copy
import datetime as dt

import pandas as pd
import pytest

from twlab import catalog, data, pipeline, registry
from twlab.datasets import margin_transactions as mt
from twlab.errors import ParseError
from twlab.store.parquet import ParquetStore

from conftest import FakeSession, load_fixture

DS = "margin_transactions"
DAY = dt.date(2026, 12, 18)
NOW = dt.datetime(2026, 12, 19, 22, 30)

# Read off the recorded pages by hand.
TSMC = {"融資買進": 704, "融資賣出": 1326, "融資現金償還": 10, "融資前日餘額": 28596,
        "融資今日餘額": 27964, "融資限額": 6483091, "融券買進": 0, "融券賣出": 13,
        "融券現券償還": 0, "融券前日餘額": 5, "融券今日餘額": 18, "資券互抵": 1}
GLOBALWAFERS = {"融資前日餘額": 7989, "融資買進": 200, "融資賣出": 347, "融資現金償還": 14,
                "融資今日餘額": 7828, "融資限額": 132028, "融券賣出": 11, "融券買進": 39,
                "融券今日餘額": 49, "資券互抵": 32, "融資使用率": 5.92, "融券使用率": 0.03}


def payloads(day="20261218"):
    return (load_fixture(f"twse_mi_margn_{day}.json", DS),
            load_fixture(f"tpex_margin_balance_{day}.json", DS))


def session(twse, tpex):
    return FakeSession({"MI_MARGN": twse, "margin/balance": tpex})


def run(twse, tpex, mongo, store, day=DAY):
    return pipeline.run(DS, day, session=session(twse, tpex), mongo=mongo, store=store, now=NOW)


def table_of(payload):
    return next(t for t in payload["tables"] if len(t.get("fields") or []) >= 16)


def test_twse_blocks_are_told_apart_by_position():
    rows = mt.parse({"source": "twse", "payload": payloads()[0]}).set_index("stock_id")
    assert list(rows.columns) == ["date", "market", *mt.FIELDS]
    assert rows["date"].unique() == [pd.Timestamp("2026-12-18")]
    for field, value in TSMC.items():
        assert rows.loc["2330", field] == value, field
    assert rows["融資使用率"].isna().all()          # TWSE publishes no such column


def test_tpex_columns_are_read_by_name():
    rows = mt.parse({"source": "tpex", "payload": payloads()[1]}).set_index("stock_id")
    for field, value in GLOBALWAFERS.items():
        assert rows.loc["6488", field] == value, field


def test_the_archives_first_day_reads_the_same_way(mongo, store):
    result = run(*payloads("20090105"), mongo, store, day=dt.date(2009, 1, 5))
    assert (result.status, result.rows) == ("ok", 702 + 415)


@pytest.mark.parametrize("key", [f.key for f in catalog.dataset_fields(DS)])
def test_every_catalog_key_resolves(key, mongo, store_env):
    assert run(*payloads(), mongo, ParquetStore(store_env)).status == "ok"
    frame = data.get(key)
    assert list(frame.index) == [pd.Timestamp("2026-12-18")]
    assert {"2330", "6488"} <= set(frame.columns)


def test_a_reordered_header_fails_loudly():
    twse = payloads()[0]
    fields = table_of(twse)["fields"]
    fields[5], fields[6] = fields[6], fields[5]
    with pytest.raises(ParseError, match="known header"):
        mt.parse({"source": "twse", "payload": twse})


def test_shifted_data_under_an_intact_header_is_quarantined(mongo, store):
    twse, tpex = copy.deepcopy(payloads())
    for row in table_of(twse)["data"]:
        row[2], row[3] = row[3], row[2]           # 買進 and 賣出 swapped
    result = run(twse, tpex, mongo, store)
    assert result.status == "quarantined"
    assert "roll forward" in result.failures[0]


def test_holiday_is_no_data_but_one_silent_market_is_not(mongo, store):
    holiday = {"stat": "很抱歉，沒有符合條件的資料"}
    twse, tpex = payloads()
    closed = copy.deepcopy(tpex)
    closed["tables"][0]["data"] = []
    assert run(holiday, closed, mongo, store).status == "no_data"
    half = run(twse, closed, mongo, store)
    assert half.status == "quarantined" and "TPEx" in " ".join(half.failures)


def test_collected_the_day_after():
    """An unpublished day looks like a holiday, so day D is only asked for on D+1."""
    cadence = registry.get_spec(DS).cadence
    assert cadence.due_at(DAY) == dt.datetime(2026, 12, 19, 8, 0)
