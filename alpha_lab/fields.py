"""Canonical alpha inputs, mapped from WorldQuant BRAIN field names to finlab data.

The BRAIN alphas in ``/Users/max/Desktop/Alpha_Factory_db`` are written against US
datasets (``pv1``, ``fundamental7``, ``institutions20`` ...).  This module exposes
the same *concepts* on Taiwan data so an expression can be transcribed with the
field names it already uses.  Every accessor returns a daily DataFrame shaped
(trading day x stock_id), aligned on one calendar and one column set.

Point-in-time discipline
------------------------
* quarterly statements are moved to their statutory filing deadline with
  finlab's ``.deadline()`` before being forward-filled onto trading days, so a
  quarter is never visible before it could have been read;
* monthly revenue is already stamped with its announcement date;
* the BRAIN ``Delay 1`` setting is applied once, in the evaluation layer, not
  here.

See ``docs/alpha_translation.md`` for the field-by-field provenance table.
"""

from __future__ import annotations

import functools
import os
from dataclasses import dataclass

import numpy as np
import pandas as pd

from . import ops

# BRAIN field name -> finlab dataset, for the fields that map one to one.
FIELD_MAP: dict[str, str] = {
    # pv1 (price / volume)
    "close": "etl:adj_close",
    "open": "etl:adj_open",
    "high": "etl:adj_high",
    "low": "etl:adj_low",
    "volume": "price:成交股數",
    "turnover": "price:成交金額",
    "cap": "etl:market_value",
    # valuation ratios published daily by the exchange
    "pe": "price_earning_ratio:本益比",
    "pb": "price_earning_ratio:股價淨值比",
    "dividend_yield": "price_earning_ratio:殖利率(%)",
    # fundamental7 analogues (quarterly, consolidated)
    "sales": "financial_statement:營業收入淨額",
    "cogs": "financial_statement:營業成本",
    "gross_profit": "financial_statement:營業毛利",
    "opex": "financial_statement:營業費用",
    "op_income": "financial_statement:營業利益",
    "net_income": "fundamental_features:歸屬母公司淨利",
    "cfo": "financial_statement:營業活動之淨現金流入_流出",
    "assets": "financial_statement:資產總額",
    "liabilities": "financial_statement:負債總額",
    "equity": "financial_statement:股東權益總額",
    "cash": "financial_statement:現金及約當現金",
    "eps": "financial_statement:每股盈餘",
    "depreciation": "fundamental_features:折舊",
    "gross_margin_pct": "fundamental_features:營業毛利率",
    "op_margin_pct": "fundamental_features:營業利益率",
    "roe": "fundamental_features:ROE稅後",
    "free_cash_flow": "fundamental_features:自由現金流量",
    # short interest (short_interest_pred / risk59 analogues)
    "short_balance": "margin_transactions:融券今日餘額",
    "short_sell": "margin_transactions:融券賣出",
    "margin_balance": "margin_transactions:融資今日餘額",
    "lending_short_balance": "security_lending_sell:借券賣出餘額",
    "lending_short_sell": "security_lending_sell:借券賣出",
    # institutions18 / institutions20 analogues
    "foreign_net": "institutional_investors_trading_summary:外陸資買賣超股數(不含外資自營商)",
    "trust_net": "institutional_investors_trading_summary:投信買賣超股數",
    "dealer_net": "institutional_investors_trading_summary:自營商買賣超股數(自行買賣)",
    "foreign_hold_pct": "foreign_investors_shareholding:全體外資及陸資持股比率",
    "big_holder_pct": "etl:inventory:大於一千張佔比",
    # Taiwan-only: monthly revenue, the local high-frequency fundamental
    "revenue_m": "monthly_revenue:當月營收",
    "revenue_m_yoy": "monthly_revenue:去年同月增減(%)",
    # finlab's own quality composite, used as a sanity benchmark
    "quality_profitability": "quality_factor_z_score:profitability",
    "quality_growth": "quality_factor_z_score:growth",
    "quality_safety": "quality_factor_z_score:safety",
}

QUARTERLY = {
    "sales", "cogs", "gross_profit", "opex", "op_income", "net_income", "cfo",
    "assets", "liabilities", "equity", "cash", "eps", "depreciation",
    "gross_margin_pct", "op_margin_pct", "roe", "free_cash_flow",
    "quality_profitability", "quality_growth", "quality_safety",
}

FLOW_FIELDS = {"sales", "cogs", "gross_profit", "opex", "op_income",
               "net_income", "cfo", "eps", "depreciation", "free_cash_flow"}


def login(cache_dir: str | None = None) -> None:
    """Authenticate against finlab and point the cache at a local directory."""
    import finlab
    from finlab import data
    from dotenv import load_dotenv

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    load_dotenv(os.path.join(repo, ".env"))
    token = os.getenv("FINLAB_API")
    if not token:
        raise RuntimeError("FINLAB_API missing from .env")
    finlab.login(str(token))
    data.set_storage(data.FileStorage(cache_dir or os.path.join(repo, ".finlab_cache")))


@dataclass
class Universe:
    """Which stocks and days an alpha is allowed to see.

    ``top`` keeps the ``top`` most liquid names by 60-day dollar volume, which
    is how the BRAIN ``TOP500`` / ``TOP3000`` universes are built.
    """

    market: str = "TSE_OTC"
    top: int | None = 300
    start: str | None = "2013-01-01"
    end: str | None = None
    min_price: float = 5.0


class Fields:
    """Lazily loads and aligns every alpha input for one universe."""

    def __init__(self, universe: Universe | None = None):
        self.u = universe or Universe()
        self._cache: dict[str, pd.DataFrame] = {}
        from finlab import data

        self._data = data
        data.set_universe(market=self.u.market)
        px = self._raw("etl:adj_close")
        if self.u.start:
            px = px.loc[px.index >= pd.Timestamp(self.u.start)]
        if self.u.end:
            px = px.loc[px.index <= pd.Timestamp(self.u.end)]
        self.calendar: pd.DatetimeIndex = pd.DatetimeIndex(px.index)
        self.columns: pd.Index = px.columns
        self._close = px

    # ---------------------------------------------------------------- loading
    def _raw(self, dataset: str) -> pd.DataFrame:
        if dataset not in self._cache:
            self._cache[dataset] = pd.DataFrame(self._data.get(dataset))
        return self._cache[dataset]

    def _align(self, df: pd.DataFrame, quarterly: bool) -> pd.DataFrame:
        """Put any frequency onto the daily trading calendar, point in time."""
        if quarterly:
            df = pd.DataFrame(self._to_deadline(df))
        df = df[~df.index.duplicated(keep="last")].sort_index()
        df = df.reindex(df.index.union(self.calendar)).ffill()
        return df.reindex(index=self.calendar, columns=self.columns).astype(float)

    def _to_deadline(self, df: pd.DataFrame) -> pd.DataFrame:
        """Index a '2023-Q1'-style frame by its statutory filing deadline."""
        try:
            return df.deadline()  # FinlabDataFrame
        except AttributeError:
            from finlab.dataframe import FinlabDataFrame

            return FinlabDataFrame(df).deadline()

    def get(self, name: str) -> pd.DataFrame:
        """Return one canonical field as a daily, aligned DataFrame."""
        key = f"field::{name}"
        if key in self._cache:
            return self._cache[key]
        if name not in FIELD_MAP:
            raise KeyError(f"unknown field {name!r}; add it to FIELD_MAP")
        out = self._align(self._raw(FIELD_MAP[name]), quarterly=name in QUARTERLY)
        self._cache[key] = out
        return out

    # ------------------------------------------------------------- pv1 blocks
    @property
    def close(self) -> pd.DataFrame:
        return self.get("close")

    @property
    def open(self) -> pd.DataFrame:
        return self.get("open")

    @property
    def high(self) -> pd.DataFrame:
        return self.get("high")

    @property
    def low(self) -> pd.DataFrame:
        return self.get("low")

    @property
    def volume(self) -> pd.DataFrame:
        return self.get("volume")

    @property
    def cap(self) -> pd.DataFrame:
        return self.get("cap")

    @property
    def vwap(self) -> pd.DataFrame:
        """Daily volume-weighted price: turnover / shares traded."""
        return (self.get("turnover") / self.get("volume").replace(0, np.nan))

    @property
    def adv20(self) -> pd.DataFrame:
        """20-day average dollar volume (BRAIN ``adv20``)."""
        return ops.ts_mean(self.get("turnover"), 20)

    @property
    def advol20(self) -> pd.DataFrame:
        """20-day average share volume, for days-to-cover style ratios."""
        return ops.ts_mean(self.get("volume"), 20)

    @property
    def returns(self) -> pd.DataFrame:
        """1-day total return on the split/dividend-adjusted close."""
        return self.close.pct_change(fill_method=None)

    @property
    def vs(self) -> pd.DataFrame:
        """``volume / adv20`` -- the volume confirmation used by every reversal leg."""
        return self.get("turnover") / self.adv20.replace(0, np.nan)

    # ------------------------------------------------- derived fundamentals
    def _on_native_grid(self, name: str, fn, quarterly: bool) -> pd.DataFrame:
        """Aggregate on the data's own reporting grid, then align to trading days.

        Rolling windows must be counted in quarters (or months), never in the
        forward-filled daily rows: companies file on different dates, so "the
        last four daily changes" is four copies of one quarter, not a year.
        """
        key = f"grid::{name}::{getattr(fn, '__name__', repr(fn))}"
        if key in self._cache:
            return self._cache[key]
        raw = self._raw(FIELD_MAP[name]).sort_index()
        out = self._align(fn(raw), quarterly=quarterly)
        self._cache[key] = out
        return out

    def ttm(self, name: str) -> pd.DataFrame:
        """Trailing-twelve-month sum of a quarterly flow item.

        finlab's ``financial_statement`` rows are single-quarter figures, so the
        trailing year is a 4-quarter rolling sum taken on the quarterly index
        before the result is stamped with its filing deadline.
        """
        if name not in FLOW_FIELDS:
            raise ValueError(f"{name} is not a flow item; use get() for a balance")
        return self._on_native_grid(
            name, lambda df: df.rolling(4, min_periods=4).sum(), quarterly=True)

    @property
    def enterprise_value(self) -> pd.DataFrame:
        """cap + total liabilities - cash (the ``fnd23_ve`` analogue)."""
        return self.cap + self.get("liabilities") - self.get("cash")

    @property
    def accruals(self) -> pd.DataFrame:
        """(net income - CFO) / assets: high accruals are a red flag."""
        return (self.ttm("net_income") - self.ttm("cfo")) / self.get("assets")

    @property
    def gross_margin(self) -> pd.DataFrame:
        """(sales - COGS) / sales, from the statements rather than the ratio table."""
        sales = self.ttm("sales")
        return (sales - self.ttm("cogs")) / sales.replace(0, np.nan)

    @property
    def opex_to_sales(self) -> pd.DataFrame:
        """Operating expense ratio -- the SG&A/sales leg of the quality composite."""
        return self.ttm("opex") / self.ttm("sales").replace(0, np.nan)

    # ------------------------------------------- Taiwan-specific flow fields
    @property
    def short_ratio(self) -> pd.DataFrame:
        """券資比: short balance over margin balance, Taiwan's short-crowding gauge."""
        return self.get("short_balance") / self.get("margin_balance").replace(0, np.nan)

    @property
    def days_to_cover(self) -> pd.DataFrame:
        """Short balance in days of average volume (``rsk59_daystocover10day``)."""
        shorts = self.get("short_balance") + self.get("lending_short_balance").fillna(0)
        return shorts / self.advol20.replace(0, np.nan)

    @property
    def inst_imbalance(self) -> pd.DataFrame:
        """Foreign + trust net buying as a share of volume.

        Stands in for the US ``customer_vol_imbalance`` order-flow field: both
        measure which side of the tape informed money is on.
        """
        net = self.get("foreign_net").fillna(0) + self.get("trust_net").fillna(0)
        return net / self.get("volume").replace(0, np.nan)

    @property
    def revenue_ttm(self) -> pd.DataFrame:
        """TTM monthly revenue -- a 1-month-lagged sales line, unique to Taiwan.

        Summed over 12 monthly prints on the monthly grid, so seasonality is
        averaged out rather than annualised from whatever month is latest.
        """
        return self._on_native_grid(
            "revenue_m", lambda df: df.rolling(12, min_periods=12).sum(),
            quarterly=False)

    @property
    def revenue_surprise(self) -> pd.DataFrame:
        """Monthly revenue YoY, z-scored over 3 years.

        The local stand-in for ``star_new_eps_smart_estimate_fy1`` revisions:
        Taiwan has no broad analyst-estimate feed, but every listed company
        reports revenue by the 10th of the following month, and that print is
        what moves local estimates.
        """
        return self._on_native_grid(
            "revenue_m_yoy", lambda df: ops.ts_zscore(df, 36), quarterly=False)

    @property
    def return_streak(self) -> pd.DataFrame:
        """Signed length of the current run of same-sign daily returns.

        Direct reimplementation of ``consecutive_return_streak_length``
        (behavioral_signals).
        """
        sign = np.sign(self.returns.fillna(0))
        streak = pd.DataFrame(0.0, index=sign.index, columns=sign.columns)
        prev = np.zeros(sign.shape[1])
        vals = sign.values
        out = np.zeros_like(vals, dtype=float)
        for i in range(vals.shape[0]):
            s = vals[i]
            same = (s != 0) & (np.sign(prev) == s)
            prev = np.where(same, prev + s, s)
            out[i] = prev
        streak.loc[:, :] = out
        return streak

    # ------------------------------------------------------------- grouping
    @functools.cached_property
    def industry(self) -> pd.Series:
        """stock_id -> exchange industry category, for ``group_rank``/neutralisation."""
        cats = pd.DataFrame(self._data.get("security_categories"))
        s = cats.set_index("stock_id")["category"]
        s = s[~s.index.duplicated(keep="first")]
        return s.reindex(self.columns)

    # ------------------------------------------------------------- universe
    @functools.cached_property
    def tradable(self) -> pd.DataFrame:
        """Boolean mask of the liquid, investable names on each day."""
        dollar = ops.ts_mean(self.get("turnover"), 60)
        mask = self.close.notna() & (self.close >= self.u.min_price) & dollar.notna()
        if self.u.top:
            keep = dollar.where(mask).rank(axis=1, ascending=False) <= self.u.top
            mask &= keep.fillna(False)
        return mask

    def apply_universe(self, x: pd.DataFrame) -> pd.DataFrame:
        """Blank out everything the alpha is not allowed to trade."""
        return x.where(self.tradable)
