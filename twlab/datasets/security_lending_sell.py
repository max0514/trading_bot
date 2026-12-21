"""`security_lending_sell` Dataset: daily 借券賣出 (sales of borrowed stock) per security.

Official Sources: TWSE TWT93U (上市 融券借券賣出餘額) and TPEx margin/sbl (上櫃),
merged into one long-form batch with FinLab's field names. Every count is in
股, exactly as both exchanges publish it.

Both pages print two blocks under repeated names — 融券 first, 借券賣出 second —
so the header is pinned whole and read by position (`sources.PinnedTable`).
Only the second block belongs to this Dataset; 融券 is `margin_transactions`.

Two layouts exist in the TWSE archive:

* Since 2012-03-19 the block is 前日餘額, 當日賣出, 當日還券, 當日調整, 當日餘額, 限額.
* Before that it is 前日餘額, 賣出, 庫存異動, 今日餘額, 可使用額度. 庫存異動 is the
  SIGNED net change other than sales (餘額 = 前日 + 賣出 + 庫存異動), in which 還券
  and 調整 are not told apart. So 借券賣出還券 is left missing for those years
  rather than filled with a figure the exchange never published.

TPEx has no 借券賣出 report before 2012-10-02.

Every row is checked against the page's own roll-forward while it is parsed:
當日調整 is needed for that sum and is not a Catalog Field, so it never reaches
the batch an Invariant would see.
"""
from __future__ import annotations

import datetime as dt
from typing import Any

import pandas as pd

from twlab import qa, sources
from twlab.errors import ParseError
from twlab.http import PoliteSession
from twlab.sources import PinnedTable
from twlab.spec import Cadence, DatasetSpec

TWSE_URL = "https://www.twse.com.tw/rwd/zh/marginTrading/TWT93U"
TPEX_URL = "https://www.tpex.org.tw/www/zh-tw/margin/sbl"
TPEX_FIRST_DAY = dt.date(2012, 10, 2)

# The 4 value Fields of the Dataset, named exactly as the Catalog does.
FIELDS = ["借券賣出", "借券賣出還券", "借券賣出餘額", "借券賣出限額"]

# Read only to check the arithmetic; dropped before the batch is returned.
_OPENING, _ADJUSTMENT = "_前日餘額", "_調整"
_POSITIONS = {
    _OPENING: 8, "借券賣出": 9, "借券賣出還券": 10, _ADJUSTMENT: 11,
    "借券賣出餘額": 12, "借券賣出限額": 13,
}
_TWSE_SHORT_SALE = ("代號", "名稱", "前日餘額", "賣出", "買進", "現券", "今日餘額", "次一營業日限額")

TWSE_TABLE = PinnedTable(
    market="TWSE",
    header=(*_TWSE_SHORT_SALE,
            "前日餘額", "當日賣出", "當日還券", "當日調整", "當日餘額", "次一營業日可限額", "備註"),
    positions=_POSITIONS,
    what="融券借券賣出餘額 table",
)
TWSE_TABLE_LEGACY = PinnedTable(          # until 2012-03-16
    market="TWSE",
    header=(*_TWSE_SHORT_SALE,
            "前日餘額", "賣出", "庫存異動", "今日餘額", "可使用額度", "備註"),
    positions={_OPENING: 8, "借券賣出": 9, _ADJUSTMENT: 10,
               "借券賣出餘額": 11, "借券賣出限額": 12},
    what="融券借券賣出餘額 table",
)
TPEX_TABLE = PinnedTable(
    market="TPEx",
    header=("股票代號", "股票名稱", "前日餘額", "賣出", "買進", "現券", "當日餘額", "限額",
            "前日餘額", "當日賣出", "當日還券", "當日調整數額", "當日餘額",
            "次一營業日可借券賣出限額", "備註"),
    positions=_POSITIONS,
    what="融券借券賣出餘額 table",
)


def fetch(session: PoliteSession, day: dt.date) -> list[dict[str, Any]]:
    """Fetch both markets' 借券賣出 tables; returns raw payloads for parse()."""
    twse = session.get_json(
        TWSE_URL, params={"date": day.strftime("%Y%m%d"), "response": "json"})
    raws = [{"source": "twse", "payload": twse}]
    if day >= TPEX_FIRST_DAY:
        raws.append({"source": "tpex", "payload": session.get_json(
            TPEX_URL, params={"date": day.strftime("%Y/%m/%d"), "response": "json"})})
    return raws


def parse(raw: dict[str, Any]) -> pd.DataFrame:
    """parse(raw) → rows: long-form DataFrame with stock_id, date, market + FIELDS.

    Empty DataFrame (no rows) means the source reported no data for the day
    (holiday: both exchanges answer OK with an empty table); malformed
    structure or a balance that does not add up raises ParseError.
    """
    source, payload = raw.get("source"), raw.get("payload")
    if source == "twse":
        layouts = (TWSE_TABLE, TWSE_TABLE_LEGACY)
    elif source == "tpex":
        layouts = (TPEX_TABLE,)
    else:
        raise ParseError(f"unknown raw payload source {source!r}")

    market = layouts[0].market
    stat = str(payload.get("stat", ""))
    if stat.lower() != "ok":
        if sources.is_no_data(stat):
            return sources.empty_batch(FIELDS)
        raise ParseError(f"{market}: unexpected stat {stat!r}")
    table, layout = sources.find_pinned(payload, *layouts)
    if not table.get("data"):
        return sources.empty_batch(FIELDS)
    date = sources.parse_date(payload.get("date") or table.get("date", ""), market)
    rows = sources.rows_from_pinned(table, layout, date, [*FIELDS, _OPENING, _ADJUSTMENT])
    _check_roll_forward(rows, market)
    return rows[sources.batch_columns(FIELDS)]


def _check_roll_forward(rows: pd.DataFrame, market: str) -> None:
    """當日餘額 = 前日餘額 + 賣出 − 還券 + 調整, on every row of the page."""
    part = rows[[_OPENING, "借券賣出", "借券賣出還券", _ADJUSTMENT, "借券賣出餘額"]]
    opening, sold, returned, adjusted, today = (
        pd.to_numeric(part[c]) for c in part.columns)
    expected = opening + sold - returned.fillna(0) + adjusted
    bad = (expected != today) & expected.notna() & today.notna()
    if bad.any():
        raise ParseError(
            f"{market}: 借券賣出餘額 does not roll forward on {int(bad.sum())} rows, e.g. "
            f"{rows.loc[bad, 'stock_id'].head(3).tolist()} — column order changed?"
        )


SPECS = [
    DatasetSpec(
        name="security_lending_sell",
        official_source="TWSE TWT93U + TPEx margin/sbl",
        # Finished late in the evening, and an unpublished day looks exactly
        # like a holiday (OK with no rows): collect it the next day.
        cadence=Cadence(kind="daily", at="08:00", lag_days=1),
        frequency="daily",
        fields=tuple(FIELDS),
        int_fields=frozenset(FIELDS),
        key_fields=("stock_id", "date"),
        invariants=(
            qa.required_columns(sources.batch_columns(FIELDS)),
            qa.unique_key(["stock_id", "date"]),
            # 657 上市 rows on the archive's first day; 1,324 + 940 on 2026-12-18.
            qa.min_rows(500),
            qa.non_negative(FIELDS),
            qa.both_markets(tpex_since=TPEX_FIRST_DAY),
        ),
        backfill_start=dt.date(2007, 1, 2),  # Catalog history start
        fetch=fetch,
        parse=parse,
    ),
]
