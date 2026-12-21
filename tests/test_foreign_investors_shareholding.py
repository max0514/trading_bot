"""foreign_investors_shareholding across the three seams: TWSE MI_QFIIS (with
its pre-2009 column names) and TPEx insti/qfii."""
import copy
import datetime as dt

import pytest

from twlab import catalog, data, pipeline
from twlab.datasets import foreign_investors_shareholding as fis
from twlab.errors import ParseError
from twlab.store.parquet import ParquetStore

from conftest import FakeSession, load_fixture

DS = "foreign_investors_shareholding"
DAY = dt.date(2026, 12, 18)
NOW = dt.datetime(2026, 12, 19, 22, 30)
NOT_YET = {"stat": "查詢日期大於可查詢最大日期，請重新查詢!"}


def twse(day="20261218"):
    return load_fixture(f"twse_mi_qfiis_{day}.json", DS)


def tpex():
    return load_fixture("tpex_insti_qfii_20261218.json", DS)


def run(session, mongo, store, day=DAY):
    return pipeline.run(DS, day, session=session, mongo=mongo, store=store, now=NOW)


def test_both_markets_land_on_the_same_fields():
    tsmc = fis.parse({"source": "twse", "payload": twse()}).set_index("stock_id").loc["2330"]
    assert tsmc["發行股數"] == 25_932_364_970
    assert tsmc["全體外資及陸資持股比率"] == 67.39

    wafers = fis.parse({"source": "tpex", "payload": tpex()}).set_index("stock_id").loc["6488"]
    assert wafers["發行股數"] == 528_113_725
    assert wafers["外資及陸資尚可投資股數"] == 367_461_554
    assert wafers["全體外資及陸資持有股數"] == 160_652_171
    assert wafers["外資及陸資尚可投資比率"] == 69.58      # printed as "69.58%"
    assert wafers["全體外資及陸資持股比率"] == 30.41
    assert wafers["外資及陸資共用法令投資上限比率"] == 100
    assert wafers.isna()["陸資法令投資上限比率"]          # TPEx prints no such column


def test_the_archives_first_day_uses_the_older_names(mongo, store):
    session = FakeSession({"MI_QFIIS": twse("20070423")})      # TPEx starts 2007-05-02
    result = run(session, mongo, store, day=dt.date(2007, 4, 23))
    assert (result.status, result.rows) == ("ok", 693)
    assert store.read_frame(DS, "全體外資及陸資持股比率").loc["2007-04-23", "0015"] == 43.71
    assert store.read_frame(DS, "陸資法令投資上限比率").isna().all().all()


@pytest.mark.parametrize("key", [f.key for f in catalog.dataset_fields(DS)])
def test_every_catalog_key_resolves(key, mongo, store_env):
    session = FakeSession({"MI_QFIIS": twse(), "insti/qfii": tpex()})
    assert run(session, mongo, ParquetStore(store_env)).status == "ok"
    assert {"2330", "6488"} <= set(data.get(key).columns)


def test_a_late_report_is_retried_but_a_weekend_is_not():
    late = {"source": "twse", "day": dt.date(2026, 12, 21), "payload": NOT_YET}     # Monday
    with pytest.raises(ParseError, match="not published yet"):
        fis.parse(late)
    assert fis.parse({**late, "day": dt.date(2026, 12, 19)}).empty                  # Saturday


def test_ratio_that_disagrees_with_the_shares_is_quarantined(mongo, store):
    payload = copy.deepcopy(twse())
    issued, held = (payload["fields"].index(n) for n in ("發行股數", "全體外資及陸資持有股數"))
    for row in payload["data"]:
        row[issued], row[held] = row[held], row[issued]
    result = run(FakeSession({"MI_QFIIS": payload, "insti/qfii": tpex()}), mongo, store)
    assert result.status == "quarantined"
    assert "ratio_matches_shares" in " ".join(result.failures)


def test_renamed_column_fails_loudly():
    payload = twse()
    payload["fields"] = [f.replace("發行股數", "已發行股數") for f in payload["fields"]]
    with pytest.raises(ParseError, match="發行股數"):
        fis.parse({"source": "twse", "payload": payload})
