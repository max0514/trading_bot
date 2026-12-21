"""The Witness: cross-checks published data against a SECOND official report.

A systematically wrong parse (a 千元 column read as 元, a shifted column)
passes structural Invariants but not a comparison with a report that states
the same figure somewhere else. The exchanges and MOPS publish most figures
more than once — the after-market page a Dataset is scraped from, and again in
their open-data API, in another department's daily table, or in a market-wide
summary. The Witness reads that other publication. No third party is involved,
and nothing it reads is ever collected: it alerts only.

Each Probe ties one Data Key to the reader of its second report. Readers come
in two kinds:

* by date — the report can be asked for any past day or quarter, so the Witness
  draws a few recent dates and compares every security on them;
* latest only — the open-data API serves the newest period and no other, so
  the comparison is on whatever date the file carries.

Either way a whole market is compared at once, with one request per report.
Outcomes are logged as `RunStatus.WITNESS_OK` / `WITNESS_ALERT` runs.
"""
from __future__ import annotations

import datetime as dt
import random
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

import lxml.html
import pandas as pd
import requests

from twlab import registry, sources
from twlab.deadlines import monthly_deadline, quarter_due_on
from twlab.errors import DatasetNotMaterializedError, ParseError, TwlabError
from twlab.sources import PinnedTable, SourceTable
from twlab.spec import DatasetSpec
from twlab.status import RunStatus
from twlab.store.mongo import MongoStore
from twlab.store.parquet import ParquetStore

TWSE_OPEN = "https://openapi.twse.com.tw/v1"
TPEX_OPEN = "https://www.tpex.org.tw/openapi/v1"
TWSE_REPORT = "https://www.twse.com.tw/rwd/zh"
TPEX_REPORT = "https://www.tpex.org.tw/www/zh-tw"
MOPS_SUMMARY = "https://mopsov.twse.com.tw/mops/web"

DEFAULT_SAMPLES = 2             # dates drawn per Probe, where the report has a past
RECENT_ROWS = 60                # … from this many of the newest rows

# Our index date -> Stock ID -> the figure the second report prints, in our unit.
Answers = dict[pd.Timestamp, dict[str, float]]


class Reports:
    """Reads second reports over a (polite) session, each one once per run:
    several Probes usually share a report."""

    def __init__(self, session: Any):
        self._session = session
        self._seen: dict[tuple, Any] = {}

    def _once(self, kind: str, url: str, params: dict[str, Any], get: Callable[[], Any]) -> Any:
        key = (kind, url, tuple(sorted(params.items())))
        if key not in self._seen:
            self._seen[key] = get()
        return self._seen[key]

    def json(self, url: str, **params: Any) -> Any:
        return self._once("json", url, params,
                          lambda: self._session.get_json(url, params=params or None))

    def html(self, url: str, **params: Any) -> str:
        return self._once("html", url, params, lambda: self._session.get_text(
            url, params=params, encoding="utf-8"))


Reader = Callable[[Reports, list[pd.Timestamp]], Answers]


@dataclass(frozen=True)
class Probe:
    dataset: str
    field: str
    read: Reader
    tolerance: float = 1e-6       # relative
    slack: float = 0.0            # absolute, for figures printed already rounded
    # Share of compared cells that may differ before it is an alert. Zero where
    # the two reports state the same number; a little where a later filing
    # legitimately restates an earlier one.
    allowed: float = 0.0


# ── Latest only: the exchanges' open-data API ──────────────────────────────

def _roc_day(value: Any) -> pd.Timestamp:
    return sources.parse_announcement_date(value, "open data")        # '1151218'


def _roc_month(value: Any) -> pd.Timestamp:
    """'11511' is revenue of 2026-11, which our frames date 2026-12-10."""
    text = str(value).strip()
    if not text.isdigit() or len(text) not in (4, 5):
        raise ParseError(f"open data: unparseable month {value!r}")
    return pd.Timestamp(monthly_deadline(int(text[:-2]) + 1911, int(text[-2:])))


@dataclass(frozen=True)
class OpenData:
    """One open-data file: a JSON list of records, every value under its own key."""
    url: str
    value: str
    stock_id: str
    date: str = "Date"
    parse_date: Callable[[Any], pd.Timestamp] = _roc_day

    def read(self, reports: Reports) -> Answers:
        records = reports.json(self.url)
        if not isinstance(records, list) or not records:
            raise ParseError(f"{self.url}: expected a list of records")
        missing = [k for k in (self.value, self.stock_id, self.date) if k not in records[0]]
        if missing:
            raise ParseError(f"{self.url}: no {missing} in {list(records[0])} — format changed?")
        answers: Answers = {}
        for record in records:
            value = sources.parse_number(record[self.value])
            if value is not None:
                date = self.parse_date(record[self.date])
                answers.setdefault(date, {})[str(record[self.stock_id]).strip()] = value
        return answers


def _merge(parts: Iterable[Answers]) -> Answers:
    merged: Answers = {}
    for part in parts:
        for date, values in part.items():
            merged.setdefault(date, {}).update(values)
    return merged


def latest(*files: OpenData) -> Reader:
    return lambda reports, dates: _merge(f.read(reports) for f in files)


def _twse(path: str, value: str, stock_id: str = "Code", **kwargs: Any) -> OpenData:
    return OpenData(f"{TWSE_OPEN}/{path}", value, stock_id, **kwargs)


def _tpex(path: str, value: str, stock_id: str = "SecuritiesCompanyCode", **kwargs: Any) -> OpenData:
    return OpenData(f"{TPEX_OPEN}/{path}", value, stock_id, **kwargs)


# ── By date: another table of the same trading day ─────────────────────────

# 投信買賣超彙總表: the 投信 desk's own report, next to T86's all-investor one.
_TRUST_TABLE = SourceTable(market="TWSE", id_column="證券代號",
                           column_map={"買賣超股數": "net"}, what="投信買賣超 table")


def _trust_net(reports: Reports, dates: list[pd.Timestamp]) -> Answers:
    answers: Answers = {}
    for date in dates:
        payload = reports.json(f"{TWSE_REPORT}/fund/TWT44U",
                               date=date.strftime("%Y%m%d"), response="json")
        if payload.get("stat") != "OK" or not payload.get("data"):
            continue
        table = sources.find_table(payload, _TRUST_TABLE)
        rows = sources.rows_from_table(table, _TRUST_TABLE, date)
        answers[date] = dict(zip(rows["stock_id"], rows["net"]))
    newest = _tpex("tpex_3insti_daily_trading",
                   "SecuritiesInvestmentTrustCompanies-Difference").read(reports)
    return _merge([answers, newest])


def _short_balance(reports: Reports, dates: list[pd.Timestamp]) -> Answers:
    """融券餘額 as the 借券賣出 report states it, in 股 where 信用交易 uses 張.

    The layouts are `security_lending_sell`'s; this reads their FIRST block,
    which that Dataset leaves alone.
    """
    from twlab.datasets import security_lending_sell as sbl

    answers: Answers = {}
    for date in dates:
        pages = (
            (sbl.TWSE_URL, date.strftime("%Y%m%d"), (sbl.TWSE_TABLE, sbl.TWSE_TABLE_LEGACY)),
            (sbl.TPEX_URL, date.strftime("%Y/%m/%d"), (sbl.TPEX_TABLE,)),
        )
        for url, day, layouts in pages:
            payload = reports.json(url, date=day, response="json")
            table, layout = sources.find_pinned(payload, *layouts)
            block = PinnedTable(market=layout.market, header=layout.header, positions={"short": 6})
            rows = sources.rows_from_pinned(table, block, date, ["short"])
            for stock_id, shares in zip(rows["stock_id"], rows["short"]):
                if shares is not None:
                    answers.setdefault(date, {})[stock_id] = shares / 1000
    return answers


# ── By date: MOPS's market-wide statement summaries ────────────────────────

# Our Field -> the headers the summary prints it under; the industries
# (一般, 金控, 銀行, 證券, 保險, 異業) each have a table of their own.
_SUMMARY_NAMES = {
    "營業收入": ("營業收入",),
    "營業毛利": ("營業毛利（毛損）",),
    "營業利益": ("營業利益（損失）", "營業利益"),
    "每股盈餘": ("基本每股盈餘（元）",),
    "資產總額": ("資產總計", "資產總額"),
}
_INCOME, _BALANCE = "ajax_t163sb04", "ajax_t163sb05"


def _cells(row: Any) -> list[str]:
    return [sources.squeeze(cell.text_content()) for cell in row.iter("th", "td")]


def _summary(reports: Reports, page: str, year: int, quarter: int, name: str) -> dict[str, float]:
    """{Stock ID: figure} for one line item of one quarter, 上市 and 上櫃.

    The page holds one table per industry, each with its own header row."""
    out: dict[str, float] = {}
    for market in ("sii", "otc"):
        html = reports.html(
            f"{MOPS_SUMMARY}/{page}", encodeURIComponent=1, step=1, firstin=1, off=1,
            isQuery="Y", TYPEK=market, year=year - 1911, season=f"{quarter:02d}")
        for table in lxml.html.fromstring(html).iter("table"):
            rows = [_cells(row) for row in table.iter("tr")]
            columns = next((r for r in rows if "公司代號" in r), [])
            header = next((n for n in _SUMMARY_NAMES[name] if n in columns), None)
            if header is None:
                continue
            for cells in rows:
                if len(cells) != len(columns) or cells == columns:    # repeated header rows
                    continue
                value = sources.parse_number(cells[columns.index(header)])
                if value is not None:
                    out[cells[columns.index("公司代號")]] = value
    return out


def _single_quarter(reports: Reports, year: int, quarter: int, name: str) -> dict[str, float]:
    """The summary is year-to-date, our frames are single-quarter: take the
    previous quarter's figure off. A company without one is left unanswered."""
    current = _summary(reports, _INCOME, year, quarter, name)
    if quarter == 1:
        return current
    before = _summary(reports, _INCOME, year, quarter - 1, name)
    return {s: v - before[s] for s, v in current.items() if s in before}


def _by_quarter(figure: Callable[[Reports, int, int], dict[str, float]]) -> Reader:
    def read(reports: Reports, dates: list[pd.Timestamp]) -> Answers:
        answers: Answers = {}
        for date in dates:
            due = quarter_due_on(date.date())        # our index is the Statutory Deadline
            if due is not None:
                answers[date] = figure(reports, *due)
        return answers

    return read


def _total_assets(reports: Reports, year: int, quarter: int) -> dict[str, float]:
    return _summary(reports, _BALANCE, year, quarter, "資產總額")


def _operating_income(reports: Reports, year: int, quarter: int) -> dict[str, float]:
    return _single_quarter(reports, year, quarter, "營業利益")


def _margin(numerator: str) -> Callable[[Reports, int, int], dict[str, float]]:
    """A percentage of 營業收入, rebuilt from the summary's own two line items.

    Our ratio comes from each company's full statement, this one from MOPS's
    market-wide table, and the units cancel — so agreement is evidence about
    the whole chain, not a restatement of our own inputs.
    """

    def figure(reports: Reports, year: int, quarter: int) -> dict[str, float]:
        top = _single_quarter(reports, year, quarter, numerator)
        bottom = _single_quarter(reports, year, quarter, "營業收入")
        return {s: 100.0 * v / bottom[s] for s, v in top.items() if bottom.get(s)}

    return figure


def _earnings_per_share(reports: Reports, year: int, quarter: int) -> dict[str, float]:
    """Q1 and Q4 only. The Q2 and Q3 reports state a three-month figure over
    that quarter's own share count, which a difference of two cumulative
    figures does not reproduce."""
    if quarter in (2, 3):
        return {}
    return _single_quarter(reports, year, quarter, "每股盈餘")


# A quarter taken as a difference inherits any restatement of the earlier one.
RESTATED = 0.02

PROBES: list[Probe] = [
    Probe("price", "收盤價", latest(
        _twse("exchangeReport/STOCK_DAY_ALL", "ClosingPrice"),
        _tpex("tpex_mainboard_daily_close_quotes", "Close"))),
    Probe("price", "成交股數", latest(
        _twse("exchangeReport/STOCK_DAY_ALL", "TradeVolume"),
        _tpex("tpex_mainboard_daily_close_quotes", "TradingShares"))),
    Probe("price_earning_ratio", "本益比", latest(
        _twse("exchangeReport/BWIBBU_ALL", "PEratio"),
        _tpex("tpex_mainboard_peratio_analysis", "PriceEarningRatio"))),
    Probe("monthly_revenue", "當月營收", latest(*(
        OpenData(url, "營業收入-當月營收", "公司代號", "資料年月", _roc_month)
        for url in (f"{TWSE_OPEN}/opendata/t187ap05_L", f"{TPEX_OPEN}/mopsfin_t187ap05_O")))),
    Probe("institutional_investors_trading_summary", "投信買賣超股數", _trust_net),
    # 信用交易 and 借券賣出 are separate daily reports; both state 融券餘額.
    Probe("margin_transactions", "融券今日餘額", _short_balance),
    Probe("margin_transactions", "融資今日餘額", latest(
        _tpex("tpex_mainboard_margin_balance", "MarginPurchaseBalance"))),
    Probe("security_lending_sell", "借券賣出餘額", latest(
        _tpex("tpex_margin_sbl", "SecuritiesBorrowingBalanceOfTheMarketDay"))),
    # TPEx repeats 發行股數 in its quote file, where a conversion or 減資 shows up
    # on a different day: on 2026-12-18, 124 of 901 differed and 24 by over 5%.
    # Too loose to prove a figure right, tight enough for a wrong column or unit.
    Probe("foreign_investors_shareholding", "發行股數", latest(
        _tpex("tpex_mainboard_daily_close_quotes", "Capitals")), tolerance=0.05, allowed=0.05),
    # The 千元-vs-元 class of error on statements: a point-in-time balance.
    Probe("financial_statement", "資產總額", _by_quarter(_total_assets),
          tolerance=1e-4, allowed=RESTATED),
    Probe("fundamental_features", "營業利益", _by_quarter(_operating_income),
          tolerance=1e-4, slack=2, allowed=RESTATED),
    Probe("fundamental_features", "營業毛利率", _by_quarter(_margin("營業毛利")),
          tolerance=1e-4, slack=0.01, allowed=RESTATED),
    Probe("fundamental_features", "營業利益率", _by_quarter(_margin("營業利益")),
          tolerance=1e-4, slack=0.01, allowed=RESTATED),
    Probe("fundamental_features", "每股稅後淨利", _by_quarter(_earnings_per_share),
          slack=0.011, allowed=RESTATED),
]


# ── Comparison ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Mismatch:
    dataset: str
    field: str
    stock_id: str
    date: str
    ours: float
    witness: float


@dataclass
class WitnessReport:
    dataset: str
    field: str
    allowed: float = 0.0
    checked: int = 0                    # our cells on the dates compared
    missing: int = 0                    # … the second report has no figure for
    mismatches: list[Mismatch] = field(default_factory=list)
    absent: list[str] = field(default_factory=list)   # dates it has and we should
    error: str | None = None            # the second report could not be read

    @property
    def compared(self) -> int:
        return self.checked - self.missing

    @property
    def ok(self) -> bool:
        """Did a comparison happen, and did it agree?"""
        return (self.compared > 0 and not self.absent
                and len(self.mismatches) <= self.allowed * self.compared)

    @property
    def idle(self) -> bool:
        """The second report only covers a date that is not due here yet."""
        return not (self.checked or self.absent or self.error)

    def detail(self) -> list[str]:
        where = f"{self.dataset}:{self.field}"
        lines = [f"{where} {m.stock_id} {m.date}: ours={m.ours:g} witness={m.witness:g}"
                 for m in self.mismatches[:5]]
        if len(self.mismatches) > 5:
            lines.append(f"{where}: {len(self.mismatches)} of {self.compared} differ")
        if self.absent:
            lines.append(f"{where}: the official report has {', '.join(self.absent)}, we do not")
        if self.error:
            lines.append(f"{where}: second report unreadable — {self.error}")
        elif not self.compared and not self.absent:
            lines.append(f"{where}: nothing could be compared")
        return lines

    def summary(self) -> str:
        head = (f"{self.dataset}:{self.field}: {self.checked} checked, "
                f"{self.missing} unanswered, {len(self.mismatches)} mismatches")
        return "\n".join([head, *(f"  {line}" for line in self.detail())])


def _draw_dates(frame: pd.DataFrame, n: int, rng: random.Random) -> list[pd.Timestamp]:
    """The newest date with data, plus n − 1 others from the recent rows."""
    dates = [pd.Timestamp(d) for d in frame.dropna(how="all").index[-RECENT_ROWS:]]
    if not dates or n < 1:
        return []
    *older, newest = dates
    return sorted([newest, *rng.sample(older, min(n - 1, len(older)))])


def check(probe: Probe, store: ParquetStore, reports: Reports, *, now: dt.datetime,
          samples: int = DEFAULT_SAMPLES, rng: random.Random | None = None) -> WitnessReport | None:
    """Compare one Data Key with its second report; None if unmaterialized."""
    try:
        frame = store.read_frame(probe.dataset, probe.field)
    except DatasetNotMaterializedError:
        return None
    report = WitnessReport(probe.dataset, probe.field, probe.allowed)
    try:
        answers = probe.read(reports, _draw_dates(frame, samples, rng or random.Random()))
    except (requests.RequestException, TwlabError, ValueError) as exc:
        report.error = f"{type(exc).__name__}: {exc}"
        return report

    spec = registry.get_spec(probe.dataset)
    for date, witnessed in sorted(answers.items()):
        if not witnessed:
            continue
        if date not in frame.index:
            if spec.cadence.due_at(date.date()) <= now:
                report.absent.append(f"{date.date()}")
            continue
        ours = frame.loc[date].dropna()
        report.checked += len(ours)
        for stock_id, value in ours.items():
            theirs = witnessed.get(str(stock_id))
            if theirs is None:
                report.missing += 1
                continue
            value = float(value)
            if abs(value - theirs) > max(probe.slack, probe.tolerance * max(1.0, abs(value))):
                report.mismatches.append(Mismatch(
                    probe.dataset, probe.field, str(stock_id), f"{date.date()}", value, theirs))
    return report


def run_witness(store: ParquetStore, mongo: MongoStore, session: Any, *,
                now: dt.datetime, probes: list[Probe] | None = None,
                only: str | None = None, samples: int = DEFAULT_SAMPLES,
                seed: int | None = None) -> list[WitnessReport]:
    """Run every Probe whose Dataset is materialized; log one run per Dataset."""
    rng = random.Random(seed)
    reports = Reports(session)
    results: list[WitnessReport] = []
    for probe in (probes if probes is not None else PROBES):
        if only is not None and probe.dataset != only:
            continue
        report = check(probe, store, reports, now=now, samples=samples, rng=rng)
        if report is not None and not report.idle:
            results.append(report)

    # One run record per Dataset, combining every probe on it.
    by_dataset: dict[str, list[WitnessReport]] = {}
    for report in results:
        by_dataset.setdefault(report.dataset, []).append(report)
    for dataset, group in by_dataset.items():
        _record(registry.get_spec(dataset), group, mongo, now)
    return results


def _record(spec: DatasetSpec, group: list[WitnessReport], mongo: MongoStore,
            now: dt.datetime) -> None:
    status = RunStatus.WITNESS_OK if all(r.ok for r in group) else RunStatus.WITNESS_ALERT
    # What went wrong first, so the status table's few lines show it.
    detail = [line for r in sorted(group, key=lambda r: r.ok) for line in r.detail()][:10]
    checked, missing = sum(r.checked for r in group), sum(r.missing for r in group)
    if missing:
        detail.append(f"{missing} of {checked} cells unanswered by the Witness")
    mongo.record_run(spec, now.date(), status, now, rows=checked, detail=detail)
