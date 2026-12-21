"""`foreign_investors_shareholding` Dataset: 外資及陸資 holdings per security, daily.

Official Sources: TWSE MI_QFIIS (上市 外資及陸資投資持股統計) and TPEx insti/qfii
(上櫃), merged into one long-form batch with FinLab's field names. Share counts
are in 股 and ratios in %, exactly as both exchanges publish them.

Every column has its own name, so Fields are located BY NAME. Before
2009-05-04 TWSE had not yet merged 陸資 into the report: the same columns were
called 外資… and the separate 陸資 ceiling did not exist. TPEx still prints no
陸資 ceiling. `陸資法令投資上限比率` is missing in both cases, not guessed.

TPEx has no report before 2007-05-02.

`發行股數` is also what `etl:market_value` multiplies the close by.
"""
from __future__ import annotations

import datetime as dt
from typing import Any

import pandas as pd

from twlab import qa, sources
from twlab.errors import ParseError
from twlab.http import PoliteSession
from twlab.sources import SourceTable
from twlab.spec import SATURDAY, Cadence, DatasetSpec

TWSE_URL = "https://www.twse.com.tw/rwd/zh/fund/MI_QFIIS"
TPEX_URL = "https://www.tpex.org.tw/www/zh-tw/insti/qfii"
TPEX_FIRST_DAY = dt.date(2007, 5, 2)

INT_FIELDS = ["發行股數", "外資及陸資尚可投資股數", "全體外資及陸資持有股數"]
RATIO_FIELDS = ["外資及陸資尚可投資比率", "全體外資及陸資持股比率", "外資及陸資共用法令投資上限比率"]
MAINLAND_CEILING = "陸資法令投資上限比率"
# The 7 value Fields of the Dataset, named exactly as the Catalog does.
FIELDS = [*INT_FIELDS, *RATIO_FIELDS, MAINLAND_CEILING]

# How far 持有股數 ÷ 發行股數 may sit from the printed ratio, in percentage
# points: both exchanges print two decimals, and truncate rather than round.
RATIO_SLACK = 0.02


def _parse_percent(value: Any) -> float | None:
    """TPEx writes 87.79%, TWSE writes 87.79 — sometimes as a JSON number."""
    return sources.parse_number(None if value is None else str(value).strip().removesuffix("%"))


_TWSE_TABLE = SourceTable(
    market="TWSE", id_column="證券代號", column_map={f: f for f in FIELDS},
    parse_value=_parse_percent, what="外資及陸資持股 table",
)
_TWSE_TABLE_LEGACY = SourceTable(          # until 2009-04-30
    market="TWSE",
    id_column="證券代號",
    column_map={
        "發行股數": "發行股數",
        "外資尚可投資股數": "外資及陸資尚可投資股數",
        "全體外資持有股數": "全體外資及陸資持有股數",
        "外資尚可投資比率": "外資及陸資尚可投資比率",
        "全體外資持股比率": "全體外資及陸資持股比率",
        "法令投資上限比率": "外資及陸資共用法令投資上限比率",
    },
    parse_value=_parse_percent,
    what="外資持股 table",
)
_TPEX_TABLE = SourceTable(
    market="TPEx",
    id_column="代號",
    column_map={
        "發行股數(A)": "發行股數",
        "僑外資及陸資尚可投資股數B=A*F-C": "外資及陸資尚可投資股數",
        "僑外資及陸資持有股數(C)": "全體外資及陸資持有股數",
        "僑外資及陸資尚可投資比率(D=B/A)": "外資及陸資尚可投資比率",
        "僑外資及陸資持股比率(E=C/A)": "全體外資及陸資持股比率",
        "法令投資上限比率(F)": "外資及陸資共用法令投資上限比率",
    },
    normalize=sources.squeeze,
    parse_value=_parse_percent,
    what="僑外資及陸資持股 table",
)


def fetch(session: PoliteSession, day: dt.date) -> list[dict[str, Any]]:
    """Fetch both markets' 外資持股 tables; returns raw payloads for parse()."""
    twse = session.get_json(
        TWSE_URL,
        params={"date": day.strftime("%Y%m%d"), "selectType": "ALLBUT0999", "response": "json"},
    )
    raws = [{"source": "twse", "day": day, "payload": twse}]
    if day >= TPEX_FIRST_DAY:
        raws.append({"source": "tpex", "day": day, "payload": session.get_json(
            TPEX_URL, params={"date": day.strftime("%Y/%m/%d"), "response": "json"})})
    return raws


def parse(raw: dict[str, Any]) -> pd.DataFrame:
    """parse(raw) → rows: long-form DataFrame with stock_id, date, market + FIELDS.

    Empty DataFrame (no rows) means the source reported no data for the day
    (holiday); malformed structure raises ParseError.
    """
    source = raw.get("source")
    if source == "twse":
        return _parse_twse(raw["payload"], raw.get("day"))
    if source == "tpex":
        return _parse_tpex(raw["payload"])
    raise ParseError(f"unknown raw payload source {source!r}")


def _rows(table: dict, spec: SourceTable, date: pd.Timestamp) -> pd.DataFrame:
    return sources.rows_from_table(table, spec, date).reindex(
        columns=sources.batch_columns(FIELDS))


def _parse_twse(payload: dict, day: dt.date | None) -> pd.DataFrame:
    stat = str(payload.get("stat", ""))
    if stat != "OK":
        if sources.is_no_data(stat):
            return sources.empty_batch(FIELDS)
        if sources.is_unpublished(stat):
            # "Newer than our latest report". For a weekend that is settled;
            # for a weekday the report may simply be late, so fail and retry.
            if day is not None and day.weekday() >= SATURDAY:
                return sources.empty_batch(FIELDS)
            raise ParseError(f"TWSE: {day} is not published yet ({stat})")
        raise ParseError(f"TWSE: unexpected stat {stat!r}")
    table = sources.find_table(payload, _TWSE_TABLE)
    if not table.get("data"):
        return sources.empty_batch(FIELDS)  # non-trading day
    date = sources.parse_date(payload.get("date", ""), "TWSE")
    legacy = "外資尚可投資股數" in table["fields"]
    return _rows(table, _TWSE_TABLE_LEGACY if legacy else _TWSE_TABLE, date)


def _parse_tpex(payload: dict) -> pd.DataFrame:
    stat = str(payload.get("stat", ""))
    if stat.lower() != "ok":
        raise ParseError(f"TPEx: unexpected stat {stat!r}")
    table = sources.find_table(payload, _TPEX_TABLE)
    if not table.get("data"):
        return sources.empty_batch(FIELDS)  # non-trading day
    date = sources.parse_date(table.get("date") or payload.get("date", ""), "TPEx")
    return _rows(table, _TPEX_TABLE, date)


# ── Dataset-specific Invariants ────────────────────────────────────────────

def ratio_matches_shares() -> qa.Invariant:
    """全體外資及陸資持股比率 must be 持有股數 ÷ 發行股數, on every row.

    Every column is located by name; this catches the names surviving while
    the data underneath them shifts.
    """
    held, issued, ratio = "全體外資及陸資持有股數", "發行股數", "全體外資及陸資持股比率"

    def check(batch: pd.DataFrame) -> str | None:
        if not {held, issued, ratio} <= set(batch.columns):
            return None  # required_columns reports absence
        rows = batch.loc[batch[issued] > 0, ["stock_id", held, issued, ratio]].dropna()
        bad = (rows[held] / rows[issued] * 100 - rows[ratio]).abs() > RATIO_SLACK
        if bad.any():
            return (f"{int(bad.sum())} rows where {ratio} ≠ {held} ÷ {issued}, "
                    f"e.g. {rows[bad].head(3).to_dict('records')}")
        return None

    return qa.Invariant("ratio_matches_shares", check)


SPECS = [
    DatasetSpec(
        name="foreign_investors_shareholding",
        official_source="TWSE MI_QFIIS + TPEx insti/qfii",
        # Finished late in the evening; collected the next day, when an empty
        # answer can only mean a holiday.
        cadence=Cadence(kind="daily", at="08:00", lag_days=1),
        frequency="daily",
        fields=tuple(FIELDS),
        int_fields=frozenset(INT_FIELDS),
        key_fields=("stock_id", "date"),
        invariants=(
            qa.required_columns(sources.batch_columns(FIELDS)),
            qa.unique_key(["stock_id", "date"]),
            # 693 上市 rows on the archive's first day; 1,386 + 904 on 2026-12-18.
            qa.min_rows(500),
            qa.non_negative(["發行股數", "全體外資及陸資持有股數", "全體外資及陸資持股比率"]),
            qa.both_markets(tpex_since=TPEX_FIRST_DAY),
            ratio_matches_shares(),
        ),
        backfill_start=dt.date(2007, 4, 23),  # Catalog history start
        fetch=fetch,
        parse=parse,
    ),
]
