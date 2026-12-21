"""`inventory` Dataset: 集保戶股權分散表 — who holds each security, by size of holding.

Official Source: TDCC (臺灣集中保管結算所) open data 1-5, one CSV for every
security: 資料日期, 證券代號, 持股分級, 人數, 股數, 占集保庫存數比例%. Published once
a week, as of the week's last trading day.

持股分級 is TDCC's own code:

    1        1–999 股 (零股)             9   50,001–100,000
    2        1,000–5,000                10  100,001–200,000
    3        5,001–10,000               11  200,001–400,000
    4        10,001–15,000              12  400,001–600,000
    5        15,001–20,000              13  600,001–800,000
    6        20,001–30,000              14  800,001–1,000,000
    7        30,001–40,000              15  1,000,001 以上
    8        40,001–50,000              16  差異數調整    17  合計

The history is what twlab has collected, and nothing more: the file only ever
holds the latest week, and TDCC's query page goes back about a year, one
security and one week per request. A week nobody collected cannot be fetched
again. That is why a stale file raises (the Orchestrator asks again every
night until the new one is out) instead of counting the week as done.

Served as one long table under the bare Data Key `inventory`, as FinLab does.
The per-threshold Wide Frames (`etl:inventory:大於一千張佔比` …) are derived from
it in `etl`.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
from typing import Any

import pandas as pd

from twlab import qa, sources
from twlab.errors import ParseError
from twlab.http import PoliteSession
from twlab.spec import Cadence, DatasetSpec

TDCC_URL = "https://opendata.tdcc.com.tw/getOD.ashx"
HEADER = ["資料日期", "證券代號", "持股分級", "人數", "股數", "占集保庫存數比例%"]

LEVEL = "持股分級"
FIELDS = ["人數", "持有股數", "占集保庫存數比例"]
KEY_FIELDS = ["stock_id", "date", LEVEL]
COLUMNS = [*KEY_FIELDS, *FIELDS]

HOLDER_LEVELS = range(1, 16)
ADJUSTMENT_LEVEL = 16
TOTAL_LEVEL = 17


def fetch(session: PoliteSession, day: dt.date) -> list[dict[str, Any]]:
    """Fetch the current file. `day` is the Saturday closing the week wanted;
    the source takes no date, so parse() checks which week it was given."""
    text = session.get_text(TDCC_URL, params={"id": "1-5"}, encoding="utf-8")
    return [{"source": "tdcc", "day": day, "payload": text}]


def _empty() -> pd.DataFrame:
    return pd.DataFrame(columns=COLUMNS)


def parse(raw: dict[str, Any]) -> pd.DataFrame:
    """parse(raw) → rows: one per security per 持股分級, for the week of raw["day"].

    An older file than that week means TDCC has not published yet: ParseError,
    so the run is retried. A newer one means the week is gone for good: no rows.
    """
    if raw.get("source") != "tdcc":
        raise ParseError(f"unknown raw payload source {raw.get('source')!r}")
    reader = csv.reader(io.StringIO(str(raw["payload"]).lstrip("\ufeff")))
    header = [c.strip() for c in next(reader, [])]
    if header != HEADER:
        raise ParseError(f"TDCC: header is {header[:8]}, expected {HEADER} — source format changed?")

    records = []
    for row in reader:
        if not row:
            continue
        if len(row) != len(HEADER):
            raise ParseError(f"TDCC: row has {len(row)} cells, expected {len(HEADER)}: {row[:3]}")
        level = sources.parse_int(row[2])
        if level is None or not 1 <= level <= TOTAL_LEVEL:
            raise ParseError(f"TDCC: unknown {LEVEL} {row[2]!r} — source format changed?")
        records.append((row[1].strip(), row[0].strip(), level, sources.parse_int(row[3]),
                        sources.parse_int(row[4]), sources.parse_number(row[5])))
    if not records:
        raise ParseError("TDCC: the file has a header and no rows")
    batch = pd.DataFrame(records, columns=COLUMNS)

    dates = batch["date"].unique()
    if len(dates) != 1:
        raise ParseError(f"TDCC: one file should carry one 資料日期, got {sorted(dates)[:5]}")
    as_of = sources.parse_date(dates[0], "TDCC")
    batch["date"] = as_of

    day = raw["day"]
    if as_of.date() > day:
        return _empty()
    if as_of.date() <= day - dt.timedelta(days=7):
        raise ParseError(f"TDCC still serves {as_of.date()}; the week ending {day} is not out yet")
    return batch


# ── Dataset-specific Invariants ────────────────────────────────────────────

def levels_add_up() -> qa.Invariant:
    """Every security has all 17 levels, and levels 1–15 add up to the 合計.

    人數 adds up exactly. 股數 adds up once level 16, the custody difference,
    is subtracted.
    """

    def check(batch: pd.DataFrame) -> str | None:
        if not set(COLUMNS) <= set(batch.columns):
            return None  # required_columns reports absence
        for field, sign in (("人數", 0), ("持有股數", -1)):
            wide = batch.pivot(index="stock_id", columns=LEVEL, values=field)
            absent = [n for n in range(1, TOTAL_LEVEL + 1) if n not in wide.columns]
            if absent or wide.isna().any().any():
                return f"securities without all {TOTAL_LEVEL} levels of {field} (absent: {absent})"
            total = wide[list(HOLDER_LEVELS)].sum(axis=1) + sign * wide[ADJUSTMENT_LEVEL]
            bad = total != wide[TOTAL_LEVEL]
            if bad.any():
                return (f"{int(bad.sum())} securities whose {field} levels do not add up to the "
                        f"合計, e.g. {wide.index[bad][:3].tolist()}")
        return None

    return qa.Invariant("levels_add_up", check)


SPECS = [
    DatasetSpec(
        name="inventory",
        official_source="TDCC 集保戶股權分散表 (open data 1-5)",
        cadence=Cadence(kind="weekly", at="20:00"),
        frequency="static",                 # a long table, never auto-aligned
        fields=tuple(FIELDS),
        int_fields=frozenset({LEVEL, "人數", "持有股數"}),
        key_fields=tuple(KEY_FIELDS),
        invariants=(
            qa.required_columns(COLUMNS),
            qa.unique_key(KEY_FIELDS),
            # 4,160 securities × 17 levels on 2026-12-18.
            qa.min_rows(40_000),
            qa.non_negative(["人數"]),
            levels_add_up(),
        ),
        # Not an archive depth: the source has no archive. The first week
        # twlab read from it; `backfill` cannot reach any earlier one.
        backfill_start=dt.date(2026, 12, 19),
        fetch=fetch,
        parse=parse,
        shape="table",
    ),
]
