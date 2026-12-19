"""Which legs point the wrong way in Taiwan, and whether flipping them holds up.

A leg that loses *reliably* is not noise -- a signal with no edge earns about
zero, not a steady loss -- so the loss itself says the edge is real and the sign
is backwards.  Taiwan inverts several of the BRAIN bank's legs that way: US
momentum traders ride a winning streak, the retail-heavy Taipei market reverses
it.

The trap is that flipping after seeing the result always "works": pick whatever
lost and it wins by construction.  So this module never decides a sign from the
full sample.  It chooses the sign on the early years only, then scores that
choice on the later years, which the choice never saw.  A flip that survives
that is a property of the market; one that does not was curve fitting.

    .venv/bin/python run_alpha_backtest.py --sign-audit
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

import numpy as np
import pandas as pd

from . import ops
from .alphas import intraday_range, vwap_reversal
from .fields import Fields
from .ops import group_rank, rank, ts_delta, ts_mean, ts_rank, ts_std_dev, ts_sum, ts_zscore

TRADING_DAYS = 252
DEFAULT_SPLIT = "2019-01-01"

# The building blocks the bank composes its alphas from, each written with the
# sign BRAIN gives it.  A positive score means "go long" in both markets, so a
# negative Sharpe here is the leg disagreeing with Taiwan, not a coding error.
LEGS: dict[str, Callable[[Fields], pd.DataFrame]] = {
    # reversal family
    "intraday_range": lambda f: intraday_range(f),
    "vwap_reversal_r1": lambda f: vwap_reversal(f),
    "vwap_close_5d": lambda f: ts_sum(f.vwap / f.close, 5),
    "reversal_1d": lambda f: -f.returns,
    "reversal_3d": lambda f: -ts_delta(f.close, 3) * f.vs,
    "reversal_5d_vol": lambda f: rank(-ts_delta(f.close, 5)) * rank(f.vs),
    # behavioural
    "return_streak": lambda f: f.return_streak,
    # risk / momentum
    "low_volatility": lambda f: -ts_std_dev(f.returns, 126),
    "momentum_12_1": lambda f: ts_sum(f.returns, 250) - ts_sum(f.returns, 20),
    # quality
    "gross_margin_z": lambda f: ts_zscore(f.gross_margin, 252),
    "opex_to_sales_z": lambda f: -ts_zscore(f.opex_to_sales, 252),
    "cfo_to_assets_z": lambda f: ts_zscore(f.ttm("cfo") / f.get("assets"), 252),
    "accruals": lambda f: -f.accruals,
    "roa_z": lambda f: ts_zscore(f.ttm("net_income") / f.get("assets"), 252),
    # value
    "earnings_yield": lambda f: ts_rank(f.ttm("eps") / f.close, 21),
    "cfo_yield": lambda f: ts_rank(f.ttm("cfo") / f.cap, 21),
    "sales_yield": lambda f: rank(f.ttm("sales") / f.cap),
    "ebit_to_ev": lambda f: ts_rank(f.ttm("op_income") / f.enterprise_value, 126),
    # Taiwan-native stand-ins
    "revenue_surprise": lambda f: f.revenue_surprise,
    "short_ratio": lambda f: -ts_rank(f.short_ratio, 63),
    "days_to_cover": lambda f: -ts_rank(f.days_to_cover, 63),
    "inst_imbalance": lambda f: ts_mean(f.inst_imbalance, 20),
    "foreign_holding_chg": lambda f: rank(ts_delta(f.get("foreign_hold_pct"), 63)),
    "big_holder_chg": lambda f: rank(ts_delta(f.get("big_holder_pct"), 20)),
}


@dataclass
class SignVerdict:
    """What the early years say about a leg's sign, and whether the later years agree."""

    leg: str
    is_sharpe: float          # Sharpe over the early window, as BRAIN writes it
    chosen_sign: int          # +1 keep, -1 flip -- decided on the early window ONLY
    oos_sharpe: float         # later window, as BRAIN writes it
    oos_with_sign: float      # later window after applying the chosen sign
    is_years_pos: str         # "5/6" -- how steady the early sign was
    oos_years_pos: str
    full_sharpe: float
    verdict: str

    def as_row(self) -> dict:
        return self.__dict__.copy()


def _sharpe(pnl: pd.Series) -> float:
    if pnl.empty or not pnl.std():
        return float("nan")
    return float(pnl.mean() / pnl.std() * np.sqrt(TRADING_DAYS))


def _years_positive(pnl: pd.Series, sign: int = 1) -> str:
    by = [(_sharpe(g) * sign) for _, g in pnl.groupby(pnl.index.year) if g.std()]
    if not by:
        return "0/0"
    return f"{sum(1 for v in by if v > 0)}/{len(by)}"


def leg_pnl(fn: Callable[[Fields], pd.DataFrame], f: Fields, decay: int = 4) -> pd.Series:
    """Daily PnL of one leg, booked the way the bank's composites book it.

    Every leg goes through ``group_rank(leg, industry)`` first, as it does
    inside the alphas: without it a raw count like the return-streak length is
    booked on its own heavy-tailed scale rather than as a rank, which measures
    a different object than the composite actually trades.
    """
    raw = f.apply_universe(pd.DataFrame(fn(f)).astype(float))
    ranked = group_rank(raw, f.industry)
    w = ops.to_weights(ranked, groups=f.industry, neut="market", decay=decay,
                       max_weight=0.05)
    pnl = (w.shift(1) * f.returns).sum(axis=1, min_count=1)
    return pnl[w.shift(1).notna().any(axis=1)].fillna(0.0)


def audit_leg(name: str, fn, f: Fields, split: str = DEFAULT_SPLIT,
              min_years: int = 3, steady: float = 0.75,
              min_sharpe: float = 0.5) -> SignVerdict:
    """Choose the leg's sign on the early years; score that choice on the later ones.

    Two guards keep this from rubber-stamping whatever lost:

    ``steady`` is the share of early years that must agree with the chosen sign
    before a flip is called for -- a leg that merely totals negative while its
    yearly signs alternate is weak, not inverted.

    ``min_sharpe`` is how far from zero the early Sharpe must be.  A leg at
    -0.01 is not pointing the wrong way, it is pointing nowhere, and calling
    that a flip reads the sign off noise.
    """
    pnl = leg_pnl(fn, f)
    cut = pd.Timestamp(split)
    is_pnl, oos_pnl = pnl[pnl.index < cut], pnl[pnl.index >= cut]
    is_sr, oos_sr, full_sr = _sharpe(is_pnl), _sharpe(oos_pnl), _sharpe(pnl)

    is_by = [_sharpe(g) for _, g in is_pnl.groupby(is_pnl.index.year) if g.std()]
    n_years = len(is_by)
    agree = max(sum(1 for v in is_by if v > 0), sum(1 for v in is_by if v < 0))
    consistent = n_years >= min_years and agree / n_years >= steady

    if abs(is_sr) < min_sharpe:
        sign, verdict = 1, "early Sharpe too near zero to read a sign"
    elif not consistent:
        sign, verdict = 1, "no stable sign in the early years -- leave it"
    elif is_sr < 0:
        sign = -1
        verdict = ("FLIP HOLDS -- inverted in Taiwan" if oos_sr < 0
                   else "flip did NOT hold out of sample")
    else:
        sign = 1
        verdict = ("keep as written" if oos_sr > 0
                   else "as written, but the later years disagree")

    return SignVerdict(
        leg=name, is_sharpe=round(is_sr, 2), chosen_sign=sign,
        oos_sharpe=round(oos_sr, 2), oos_with_sign=round(oos_sr * sign, 2),
        is_years_pos=_years_positive(is_pnl), oos_years_pos=_years_positive(oos_pnl),
        full_sharpe=round(full_sr, 2), verdict=verdict,
    )


def audit(f: Fields, split: str = DEFAULT_SPLIT, legs: dict | None = None,
          steady: float = 0.75, min_sharpe: float = 0.5) -> pd.DataFrame:
    """Audit every leg's sign. Returns one row per leg, worst early Sharpe first."""
    rows, failures = [], {}
    for name, fn in (legs or LEGS).items():
        try:
            rows.append(audit_leg(name, fn, f, split=split, steady=steady,
                                  min_sharpe=min_sharpe).as_row())
        except Exception as exc:
            failures[name] = f"{type(exc).__name__}: {exc}"
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("is_sharpe")
    if failures:
        df.attrs["failures"] = failures
    return df
