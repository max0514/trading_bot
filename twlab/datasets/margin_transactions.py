"""`margin_transactions` Dataset: daily 融資融券 (margin purchase / short sale) per security.

Official Sources: TWSE MI_MARGN (上市 融資融券彙總) and TPEx margin/balance
(上櫃 融資融券餘額), merged into one long-form batch with FinLab's field names.
Every count is in 張 (trading units), exactly as both exchanges publish it.

MI_MARGN repeats 買進 / 賣出 / 今日餘額 … once for 融資 and once for 融券, so its
header is pinned whole and read by position (`sources.PinnedTable`); TPEx names
every column and is read by name. Both layouts are unchanged back to the
Catalog's first day, 2009-01-05.

融資使用率 / 融券使用率 are published by TPEx only. TWSE prints no such column
and twlab does not invent one, so 上市 securities are missing there.

A dataset-specific Invariant replays the balance on every row:
今日餘額 = 前日餘額 + 新增 − 了結 − 償還, for 融資 and for 融券. A swapped or
shifted column cannot survive it.
"""
from __future__ import annotations

import datetime as dt
from typing import Any

import pandas as pd

from twlab import qa, sources
from twlab.errors import ParseError
from twlab.http import PoliteSession
from twlab.sources import PinnedTable, SourceTable
from twlab.spec import Cadence, DatasetSpec

TWSE_URL = "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"
TPEX_URL = "https://www.tpex.org.tw/www/zh-tw/margin/balance"

INT_FIELDS = [
    "融資買進", "融資賣出", "融資現金償還", "融資前日餘額", "融資今日餘額", "融資限額",
    "融券買進", "融券賣出", "融券現券償還", "融券前日餘額", "融券今日餘額", "融券限額",
    "資券互抵",
]
RATE_FIELDS = ["融資使用率", "融券使用率"]
NOTE_FIELD = "註記"
# The 16 value Fields of the Dataset, named exactly as the Catalog does.
FIELDS = [*INT_FIELDS, NOTE_FIELD, *RATE_FIELDS]

_TWSE_SIDE = ("買進", "賣出", "{}償還", "前日餘額", "今日餘額", "次一營業日限額")
_TWSE_TABLE = PinnedTable(
    market="TWSE",
    header=("代號", "名稱",
            *(name.format("現金") for name in _TWSE_SIDE),      # 融資
            *(name.format("現券") for name in _TWSE_SIDE),      # 融券
            "資券互抵", "註記"),
    positions={
        "融資買進": 2, "融資賣出": 3, "融資現金償還": 4,
        "融資前日餘額": 5, "融資今日餘額": 6, "融資限額": 7,
        "融券買進": 8, "融券賣出": 9, "融券現券償還": 10,
        "融券前日餘額": 11, "融券今日餘額": 12, "融券限額": 13,
        "資券互抵": 14, NOTE_FIELD: 15,
    },
    parsers={NOTE_FIELD: sources.parse_text},
    what="融資融券彙總 table",
)

_TPEX_COUNTS = SourceTable(
    market="TPEx",
    id_column="代號",
    column_map={
        "資買": "融資買進", "資賣": "融資賣出", "現償": "融資現金償還",
        "前資餘額(張)": "融資前日餘額", "資餘額": "融資今日餘額", "資限額": "融資限額",
        "券買": "融券買進", "券賣": "融券賣出", "券償": "融券現券償還",
        "前券餘額(張)": "融券前日餘額", "券餘額": "融券今日餘額", "券限額": "融券限額",
        "資券相抵(張)": "資券互抵",
    },
    normalize=sources.squeeze,
    parse_value=sources.parse_int,
    what="融資融券餘額 table",
)
_TPEX_RATES = SourceTable(
    market="TPEx", id_column="代號",
    column_map={"資使用率(%)": "融資使用率", "券使用率(%)": "融券使用率"},
    normalize=sources.squeeze, what="融資融券餘額 table",
)
_TPEX_NOTE = SourceTable(
    market="TPEx", id_column="代號", column_map={"備註": NOTE_FIELD},
    normalize=sources.squeeze, parse_value=sources.parse_text,
    what="融資融券餘額 table",
)


def fetch(session: PoliteSession, day: dt.date) -> list[dict[str, Any]]:
    """Fetch both markets' 融資融券 tables; returns raw payloads for parse()."""
    twse = session.get_json(
        TWSE_URL,
        params={"date": day.strftime("%Y%m%d"), "selectType": "ALL", "response": "json"},
    )
    tpex = session.get_json(
        TPEX_URL,
        params={"date": day.strftime("%Y/%m/%d"), "response": "json"},
    )
    return [
        {"source": "twse", "payload": twse},
        {"source": "tpex", "payload": tpex},
    ]


def _empty() -> pd.DataFrame:
    return sources.empty_batch(FIELDS, str_fields=[NOTE_FIELD])


def parse(raw: dict[str, Any]) -> pd.DataFrame:
    """parse(raw) → rows: long-form DataFrame with stock_id, date, market + FIELDS.

    Empty DataFrame (no rows) means the source reported no data for the day
    (holiday); malformed structure raises ParseError.
    """
    source = raw.get("source")
    if source == "twse":
        return _parse_twse(raw["payload"])
    if source == "tpex":
        return _parse_tpex(raw["payload"])
    raise ParseError(f"unknown raw payload source {source!r}")


def _parse_twse(payload: dict) -> pd.DataFrame:
    stat = str(payload.get("stat", ""))
    if stat != "OK":
        if sources.is_no_data(stat):        # a non-trading day, politely put
            return _empty()
        raise ParseError(f"TWSE: unexpected stat {stat!r}")
    table, layout = sources.find_pinned(payload, _TWSE_TABLE)
    if not table.get("data"):
        return _empty()
    date = sources.parse_date(payload.get("date", ""), "TWSE")
    return sources.rows_from_pinned(table, layout, date, FIELDS)


def _parse_tpex(payload: dict) -> pd.DataFrame:
    stat = str(payload.get("stat", ""))
    if stat.lower() != "ok":
        raise ParseError(f"TPEx: unexpected stat {stat!r}")
    table = sources.find_table(payload, _TPEX_COUNTS)
    if not table.get("data"):
        return _empty()                     # non-trading day
    date = sources.parse_date(table.get("date") or payload.get("date", ""), "TPEx")
    batch = sources.rows_from_table(table, _TPEX_COUNTS, date)
    for part in (_TPEX_NOTE, _TPEX_RATES):
        batch[list(part.fields)] = sources.rows_from_table(table, part, date)[list(part.fields)]
    return batch[sources.batch_columns(FIELDS)]


# ── Dataset-specific Invariants ────────────────────────────────────────────

def balances_roll_forward() -> qa.Invariant:
    """今日餘額 must equal 前日餘額 plus the day's own movements, on every row.

    融資 grows when it is bought and shrinks when sold or repaid in cash;
    融券 grows when it is sold and shrinks when bought back or repaid in stock.
    """
    sides = {
        "融資": ("融資前日餘額", "融資買進", "融資賣出", "融資現金償還", "融資今日餘額"),
        "融券": ("融券前日餘額", "融券賣出", "融券買進", "融券現券償還", "融券今日餘額"),
    }

    def check(batch: pd.DataFrame) -> str | None:
        for side, columns in sides.items():
            if not set(columns) <= set(batch.columns):
                return None  # required_columns reports absence
            complete = batch[list(columns)].dropna()
            opening, added, closed, repaid, today = (complete[c] for c in columns)
            bad = opening + added - closed - repaid != today
            if bad.any():
                sample = batch.loc[bad[bad].index[:3], ["stock_id", *columns]]
                return (f"{int(bad.sum())} rows whose {side}餘額 does not roll forward, "
                        f"e.g. {sample.to_dict('records')}")
        return None

    return qa.Invariant("balances_roll_forward", check)


SPECS = [
    DatasetSpec(
        name="margin_transactions",
        official_source="TWSE MI_MARGN + TPEx margin/balance",
        # Both exchanges finish 信用交易 late in the evening, and a day that is
        # not out yet looks exactly like a holiday: collect it the next day.
        cadence=Cadence(kind="daily", at="08:00", lag_days=1),
        frequency="daily",
        fields=tuple(FIELDS),
        int_fields=frozenset(INT_FIELDS),
        key_fields=("stock_id", "date"),
        invariants=(
            qa.required_columns(sources.batch_columns(FIELDS)),
            qa.unique_key(["stock_id", "date"]),
            # 702 上市 + 415 上櫃 on the archive's first day, 2009-01-05;
            # 1,321 + 930 on 2026-12-18.
            qa.min_rows(1000),
            qa.non_negative([*INT_FIELDS, *RATE_FIELDS]),
            qa.both_markets(),
            balances_roll_forward(),
        ),
        backfill_start=dt.date(2009, 1, 5),  # Catalog history start
        fetch=fetch,
        parse=parse,
    ),
]
