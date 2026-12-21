"""`monthly_revenue` Dataset: every listed/OTC company's monthly revenue filing.

Official Source: MOPS monthly revenue summaries (公開資訊觀測站 t21sc03), one
Big5 HTML page per market per month — nas/t21/sii/… for 上市 and
nas/t21/otc/… for 上櫃 — on the legacy host mopsov.twse.com.tw. Values are in
千元, exactly as MOPS publishes and FinLab serves them.

Point-in-Time Alignment: rows are stored under their revenue-month period
(first day of the month); materialization re-dates them to the Statutory
Deadline — the 10th of the following month — so a backtest can never see May
revenue before June 10. The batch `day` handed to fetch() is that deadline.

Archive frontier: the IFRS-era `_0` pages exist from 2013; earlier months use
a legacy layout and are a backfill sub-task (see the Phase 1 epic).
"""
from __future__ import annotations

import datetime as dt
import io
import re
from typing import Any

import pandas as pd

from twlab import qa
from twlab.errors import ParseError
from twlab.http import PoliteSession
from twlab.deadlines import align_monthly, previous_month
from twlab.spec import Cadence, DatasetSpec

# The legacy MOPS host: the redesigned mops.twse.com.tw no longer serves the
# nas/t21 summaries (404) and WAF-blocks scripted clients; mopsov does neither.
MOPS_URL = "https://mopsov.twse.com.tw/nas/t21/{market}/t21sc03_{roc_year}_{month}_{page}.html"
# Each market's summary is split over two pages with disjoint filers: _0 lists
# domestic companies, _1 foreign-registered ones (the -KY filers, e.g. 5871
# 中租-KY). Both pages exist for every month since 2013, so both are fetched and
# a missing _1 page is a failure, not an empty market segment.
PAGES = {0: "domestic", 1: "foreign"}

# The 8 value Fields of the Dataset, named exactly as the Catalog does.
FIELDS = [
    "當月營收", "上月營收", "去年當月營收",
    "上月比較增減(%)", "去年同月增減(%)",
    "當月累計營收", "去年累計營收", "前期比較增減(%)",
]
INT_FIELDS = {"當月營收", "上月營收", "去年當月營收", "當月累計營收", "去年累計營收"}
ID_COLUMN = "公司代號"
NAME_COLUMN = "公司名稱"

MARKETS = {"sii": "TWSE", "otc": "TPEx"}
_CODE_RE = re.compile(r"^\d{4,6}$")


def fetch(session: PoliteSession, day: dt.date) -> list[dict[str, Any]]:
    """Fetch both markets' summaries (domestic and foreign pages) for the month before `day`."""
    year, month = previous_month(day)
    raws = []
    for market in MARKETS:
        for page, segment in PAGES.items():
            url = MOPS_URL.format(market=market, roc_year=year - 1911, month=month, page=page)
            raws.append({
                "source": market,
                "page": segment,
                "period": f"{year:04d}-{month:02d}",
                "payload": session.get_text(url),
            })
    return raws


def _flatten(columns: pd.Index) -> list[str]:
    """MOPS uses a two-row header (營業收入 / 當月營收 …); keep the leaf names."""
    out = []
    for col in columns:
        leaf = col[-1] if isinstance(col, tuple) else col
        out.append(re.sub(r"\s+", "", str(leaf)))
    return out


def _to_number(series: pd.Series, field: str) -> pd.Series:
    text = series.astype(str).str.replace(",", "", regex=False).str.strip()
    # 不適用: MOPS prints it for every comparison in January 2013, the first IFRS
    # month, whose previous periods were reported under the old GAAP.
    text = text.replace({"": None, "nan": None, "-": None, "--": None, "不適用": None})
    try:
        return pd.to_numeric(text)
    except (ValueError, TypeError) as exc:
        raise ParseError(f"unparseable number in {field!r}: {exc}") from exc


def parse(raw: dict[str, Any]) -> pd.DataFrame:
    """parse(raw) → rows: long-form DataFrame with stock_id, date, market + FIELDS.

    The period comes from the fetch (raw["period"]) and is verified against
    the page title so MOPS cannot silently serve a different month.
    """
    source = raw.get("source")
    if source not in MARKETS:
        raise ParseError(f"unknown raw payload source {source!r}")
    period = str(raw.get("period", ""))
    try:
        year, month = (int(p) for p in period.split("-"))
    except ValueError as exc:
        raise ParseError(f"{source}: bad period {period!r}") from exc

    html = raw["payload"]
    expected_title = f"{year - 1911}年{month}月份"
    if expected_title not in html:
        raise ParseError(
            f"{source}: page does not announce {expected_title} — "
            f"MOPS served a different month or changed layout"
        )

    try:
        tables = pd.read_html(io.StringIO(html), thousands=",")
    except ValueError as exc:  # "No tables found"
        raise ParseError(f"{source}: no tables in MOPS page: {exc}") from exc

    required = [ID_COLUMN, NAME_COLUMN, *FIELDS]
    parts = []
    seen_columns: list[list[str]] = []
    for table in tables:
        columns = _flatten(table.columns)
        seen_columns.append(columns)
        if ID_COLUMN not in columns:
            continue                      # layout wrapper tables (產業別 / 單位 headers)
        # A per-industry revenue table missing a Field is format drift, not a
        # table to skip: skipping would silently drop that industry's filers.
        missing = [c for c in required if c not in columns]
        if missing:
            raise ParseError(
                f"{source}: revenue table missing columns {missing} "
                f"(got {columns}) — source format changed?"
            )
        table = table.copy()
        table.columns = columns
        table = table.loc[:, ~table.columns.duplicated()]
        # Object dtype throughout: a one-row industry table with a blank cell
        # would otherwise infer float and make concat's dtype resolution noisy.
        parts.append(table[required].astype(object))
    if not parts:
        raise ParseError(
            f"{source}: no revenue table with columns {required} — source format "
            f"changed? saw: {[c[:6] for c in seen_columns][:5]}"
        )

    df = pd.concat(parts, ignore_index=True)
    codes = df[ID_COLUMN].astype(str).str.strip()
    df = df[codes.str.match(_CODE_RE)].copy()          # drops 合計 / header echoes
    if df.empty:
        # Every page has filers (the foreign page has had 16+ per market since
        # 2013); an empty one is a truncated page, not a quiet month.
        raise ParseError(f"{source} {raw.get('page', 'domestic')} page lists no filers")
    df["stock_id"] = df[ID_COLUMN].astype(str).str.strip()
    df["date"] = pd.Timestamp(dt.date(year, month, 1))
    df["market"] = MARKETS[source]
    for f in FIELDS:
        df[f] = _to_number(df[f], f)
    return df[["stock_id", "date", "market", *FIELDS]].reset_index(drop=True)


SPECS = [
    DatasetSpec(
        name="monthly_revenue",
        official_source="MOPS (mopsov) t21sc03 monthly revenue summaries (sii + otc, domestic _0 + foreign _1 pages)",
        # Filings are due by the 10th; collect that evening, after the last filers.
        cadence=Cadence(kind="monthly", at="22:00"),
        frequency="monthly",
        fields=tuple(FIELDS),
        int_fields=frozenset(INT_FIELDS),
        key_fields=("stock_id", "date"),
        invariants=(
            qa.required_columns(["stock_id", "date", "market", *FIELDS]),
            qa.unique_key(["stock_id", "date"]),
            # ~1,090 上市 + ~900 上櫃 filers a month (2026, both pages); about 1,500 in
            # 2013. Far fewer means a truncated page.
            qa.min_rows(1000),
            # Either market's page vanishing must not publish a half universe.
            qa.Invariant("both_markets", lambda b: None if set(MARKETS.values()) <= set(b["market"])
                         else f"markets present: {sorted(set(b['market']))}"),
            # No non-negativity check: MOPS reports negative revenue for filers whose
            # revenue is net investment income (e.g. securities firms in a losing month).
        ),
        backfill_start=dt.date(2013, 1, 1),   # IFRS-era MOPS archive; legacy layout before
        fetch=fetch,
        parse=parse,
        align=align_monthly,
    ),
]
