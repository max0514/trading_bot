"""security_lending_sell across the three seams: the 借券賣出 block of TWSE
TWT93U and TPEx margin/sbl, in both layouts of the TWSE archive."""
import copy
import datetime as dt

import pytest

from twlab import catalog, data, pipeline
from twlab.datasets import security_lending_sell as sbl
from twlab.errors import ParseError
from twlab.store.parquet import ParquetStore

from conftest import FakeSession, load_fixture

DS = "security_lending_sell"
DAY = dt.date(2026, 12, 18)
LEGACY_DAY = dt.date(2011, 3, 17)
NOW = dt.datetime(2026, 12, 19, 22, 30)

TSMC = {"借券賣出": 104_000, "借券賣出還券": 840_000,
        "借券賣出餘額": 12_663_514, "借券賣出限額": 435_096}
GLOBALWAFERS = {"借券賣出": 86_000, "借券賣出還券": 233_000,
                "借券賣出餘額": 9_707_000, "借券賣出限額": 87_426}


def twse(day="20261218"):
    return load_fixture(f"twse_twt93u_{day}.json", DS)


def tpex():
    return load_fixture("tpex_margin_sbl_20261218.json", DS)


def run(session, mongo, store, day=DAY):
    return pipeline.run(DS, day, session=session, mongo=mongo, store=store, now=NOW)


def test_the_second_block_is_read_not_the_first():
    """The page prints 融券 first under the same names: 2330's 融券餘額 is 18,000."""
    rows = sbl.parse({"source": "twse", "payload": twse()}).set_index("stock_id")
    for field, value in TSMC.items():
        assert rows.loc["2330", field] == value, field
    rows = sbl.parse({"source": "tpex", "payload": tpex()}).set_index("stock_id")
    for field, value in GLOBALWAFERS.items():
        assert rows.loc["6488", field] == value, field


def test_legacy_layout_leaves_the_unpublished_return_missing():
    """Before 2012-03-19 the page only had 庫存異動, a signed net change."""
    rows = sbl.parse({"source": "twse", "payload": twse("20110317")}).set_index("stock_id")
    far_eastern = rows.loc["1402"]                 # 59,775,472 + 58,000 − 767,000
    assert far_eastern["借券賣出"] == 58_000
    assert far_eastern["借券賣出餘額"] == 59_066_472
    assert far_eastern["借券賣出限額"] == 142_637_399
    assert rows["借券賣出還券"].isna().all()


def test_before_tpex_had_the_report_only_twse_is_asked(mongo, store):
    session = FakeSession({"TWT93U": twse("20110317")})
    result = run(session, mongo, store, day=LEGACY_DAY)
    assert (result.status, result.rows, len(session.calls)) == ("ok", 763, 1)


@pytest.mark.parametrize("key", [f.key for f in catalog.dataset_fields(DS)])
def test_every_catalog_key_resolves(key, mongo, store_env):
    session = FakeSession({"TWT93U": twse(), "margin/sbl": tpex()})
    assert run(session, mongo, ParquetStore(store_env)).status == "ok"
    field = key.partition(":")[2]
    assert data.get(key).loc["2026-12-18", "2330"] == TSMC[field]
    assert data.get(key).loc["2026-12-18", "6488"] == GLOBALWAFERS[field]


def test_a_balance_that_does_not_add_up_fails_loudly():
    payload = twse()
    for row in payload["data"]:
        row[9], row[10] = row[10], row[9]         # 賣出 and 還券 swapped
    with pytest.raises(ParseError, match="roll forward"):
        sbl.parse({"source": "twse", "payload": payload})


def test_a_missing_market_is_quarantined_and_a_holiday_is_not(mongo, store):
    closed_twse, closed_tpex = copy.deepcopy(twse()), copy.deepcopy(tpex())
    closed_twse["data"], closed_tpex["tables"][0]["data"] = [], []
    half = run(FakeSession({"TWT93U": twse(), "margin/sbl": closed_tpex}), mongo, store)
    assert half.status == "quarantined" and "TPEx" in half.failures[0]
    closed = run(FakeSession({"TWT93U": closed_twse, "margin/sbl": closed_tpex}), mongo, store)
    assert closed.status == "no_data"
