"""inventory (集保戶股權分散表) and what `etl` derives from it, against the real
TDCC file of 2026-12-18 — plus etl:market_value, the other `etl` Field that
comes from a holdings report."""
import datetime as dt

import pandas as pd
import pytest

from twlab import catalog, data, pipeline, registry
from twlab.cache import CachedStore, DirectoryRemote, HttpRemote
from twlab.datasets import etl, inventory
from twlab.errors import ParseError
from twlab.store.mongo import UpsertResult
from twlab.store.parquet import ParquetStore

from conftest import FakeSession, load_text_fixture

SATURDAY = dt.date(2026, 12, 19)
NOW = dt.datetime(2026, 12, 19, 22, 30)
FRIDAY = pd.Timestamp("2026-12-18")


@pytest.fixture(scope="module")
def recording() -> str:
    return load_text_fixture("tdcc_1_5_20261218.csv", "inventory")


@pytest.fixture(scope="module")
def batch(recording) -> pd.DataFrame:
    return inventory.parse({"source": "tdcc", "day": SATURDAY, "payload": recording})


@pytest.fixture
def published(batch, store_env) -> ParquetStore:
    store = ParquetStore(store_env)
    store.write_table("inventory", batch, now=NOW)
    close = pd.DataFrame({"2330": [2090.0, 2125.0], "6488": [533.0, 529.0]},
                         index=pd.DatetimeIndex(["2026-12-17", "2026-12-18"], name="date"))
    store.write_frames("price", {f: close for f in etl.PRICE_SOURCE.values()}, now=NOW)
    return store


# ── the scraped table ──────────────────────────────────────────────────────

def test_parse_matches_the_file(batch):
    assert len(batch) == 4160 * 17
    assert batch["date"].unique() == [FRIDAY]
    tsmc = batch[batch["stock_id"] == "2330"].set_index("持股分級")     # printed padded: "2330  "
    assert tuple(tsmc.loc[15, inventory.FIELDS]) == (1467, 21_804_756_662, 84.08)
    assert tuple(tsmc.loc[17, inventory.FIELDS]) == (3_397_562, 25_932_364_970, 100.0)
    assert all(i.check(batch) is None for i in registry.get_spec("inventory").invariants)


def test_levels_that_do_not_add_up_fail_the_gate(batch):
    broken = batch.copy()
    broken.loc[(broken["stock_id"] == "2330") & (broken["持股分級"] == 3), "持有股數"] += 1000
    assert "2330" in inventory.levels_add_up().check(broken)
    assert "absent: [16]" in inventory.levels_add_up().check(batch[batch["持股分級"] != 16])


def test_only_the_week_asked_for_counts(recording):
    def parse(day):
        return inventory.parse({"source": "tdcc", "day": day, "payload": recording})

    with pytest.raises(ParseError, match="not out yet"):
        parse(dt.date(2026, 12, 26))             # next Saturday, file not replaced: retry
    assert parse(dt.date(2026, 12, 12)).empty    # last Saturday: overwritten, gone for good


def test_format_drift_fails_loudly(recording):
    with pytest.raises(ParseError, match="header"):
        inventory.parse({"source": "tdcc", "day": SATURDAY,
                         "payload": recording.replace("持股分級", "級距", 1)})


def test_published_under_the_bare_key(recording, store_env, mongo, monkeypatch):
    # mongomock scans every document per upsert, hopeless at 70,000 rows; keep
    # the batch in memory and test everything around the write.
    kept = {}
    monkeypatch.setattr(mongo, "upsert_batch",
                        lambda spec, b: kept.update(b=b) or UpsertResult(0, len(b)))
    monkeypatch.setattr(mongo, "load_long", lambda spec: kept["b"])
    session = FakeSession({"getOD.ashx?id=1-5": recording})
    result = pipeline.run("inventory", SATURDAY, session=session, mongo=mongo,
                          store=ParquetStore(store_env), now=NOW)
    assert (result.status, result.rows) == ("ok", 70_720)
    table = data.get("inventory")
    assert list(table.columns) == ["stock_id", "date", "持股分級", *inventory.FIELDS]


# ── etl:inventory:* ────────────────────────────────────────────────────────

def test_every_threshold_the_catalog_lists_is_derived():
    listed = {f.field for f in catalog.dataset_fields("etl") if f.field.startswith("inventory:")}
    assert set(etl.INVENTORY_FIELDS) == listed


def test_thresholds_add_up_the_right_levels(published, batch):
    assert pipeline.run("etl", SATURDAY, mongo=_NoMongo(), store=published, now=NOW).status == "ok"
    tsmc = batch[batch["stock_id"] == "2330"].set_index("持股分級")

    def at(name):
        return data.get(f"etl:inventory:{name}").loc[FRIDAY, "2330"]

    assert at("大於一千張佔比") == 84.08                                   # level 15 alone
    assert at("大於四百張佔比") == 86.81                                   # 1.09 + 0.89 + 0.75 + 84.08
    assert at("大於四百張人數") == 583 + 334 + 218 + 1467
    assert at("小於五張人數") == 2_802_892 + 487_681                       # odd lots included
    assert at("零股股數") == 335_292_510
    assert at("全部人數") == 3_397_562
    for name in (n for n in etl.THRESHOLDS if n != "一張"):
        assert at(f"大於{name}人數") + at(f"小於{name}人數") == tsmc.loc[17, "人數"], name


def test_nested_fields_travel_through_both_remotes(published, tmp_path):
    """The colon inside `inventory:大於…` must not end up in a file name, and the
    server and its clients must agree on what replaces it."""
    etl_frames = etl.holding_thresholds(published)
    published.write_frames("etl", etl_frames, now=NOW)
    field = "inventory:大於一千張佔比"
    assert not [p.name for p in (published.root / "etl").iterdir() if ":" in p.name]

    def http_get(url):
        from urllib.parse import unquote
        return (published.root / unquote(url.removeprefix("http://nas/"))).read_bytes()

    for n, remote in enumerate((DirectoryRemote(published.root), HttpRemote("http://nas", http_get))):
        client = CachedStore(ParquetStore(tmp_path / f"client{n}"), remote)
        assert client.read_frame("etl", field).loc[FRIDAY, "2330"] == 84.08


# ── etl:market_value ───────────────────────────────────────────────────────

def test_market_value_is_close_times_shares_issued(published):
    issued = pd.DataFrame({"2330": [25_932_364_970.0], "9999": [1.0]},
                          index=pd.DatetimeIndex(["2026-12-17"], name="date"))
    published.write_frames("foreign_investors_shareholding", {"發行股數": issued}, now=NOW)
    value = etl.market_value(published)["market_value"]
    assert list(value.columns) == ["2330"]                    # securities both cover
    assert value.loc["2026-12-17", "2330"] == 2090 * 25_932_364_970
    assert value.loc["2026-12-18", "2330"] == 2125 * 25_932_364_970      # carried forward


def test_absent_inputs_are_skipped_not_fatal(store_env):
    store = ParquetStore(store_env)
    assert etl.market_value(store) == {} and etl.holding_thresholds(store) == {}


class _NoMongo:
    """A derived run touches Mongo only to log its outcome."""

    def record_run(self, *args, **kwargs):
        pass
