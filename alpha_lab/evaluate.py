"""Score an alpha the way BRAIN does, on Taiwan data.

``evaluate`` builds the dollar-neutral long/short book an expression implies and
reports the metrics the alpha bank is indexed by -- Sharpe, annualised return,
turnover, fitness, drawdown -- plus the information coefficient, which is what
survives when shorting is expensive (it is, in Taiwan).

Delay 1 is applied here: the score from day t-1 is what trades on day t.
"""

from __future__ import annotations

from dataclasses import dataclass, asdict

import numpy as np
import pandas as pd

from . import ops
from .alphas import AlphaSpec
from .fields import Fields

TRADING_DAYS = 252


@dataclass
class AlphaResult:
    """BRAIN-shaped metrics for one translated alpha."""

    key: str
    source: str
    source_sharpe: float
    title: str
    sharpe: float
    returns: float
    turnover: float
    fitness: float
    drawdown: float
    ic: float
    ic_ir: float
    long_short_sharpe: float
    n_days: int
    start: str
    end: str
    coverage: float
    yearly_sharpe: dict[str, float] = None
    note: str = ""

    def as_row(self) -> dict:
        d = asdict(self)
        d.pop("yearly_sharpe", None)
        return d


def _max_drawdown(cum: pd.Series) -> float:
    peak = cum.cummax()
    return float((peak - cum).max())


def _fitness(sharpe: float, returns: float, turnover: float) -> float:
    """BRAIN fitness = sharpe * sqrt(|returns| / max(turnover, 0.125))."""
    if not np.isfinite(sharpe) or not np.isfinite(returns) or turnover <= 0:
        return float("nan")
    return float(sharpe * np.sqrt(abs(returns) / max(turnover, 0.125)))


def build_weights(spec: AlphaSpec, f: Fields) -> pd.DataFrame:
    """Raw expression -> universe mask -> decay -> neutralise -> scale -> truncate."""
    raw = spec.fn(f)
    raw = f.apply_universe(pd.DataFrame(raw).astype(float))
    return ops.to_weights(raw, groups=f.industry, neut=spec.neut,
                          decay=spec.decay, max_weight=spec.trunc)


def evaluate(spec: AlphaSpec, f: Fields, weights: pd.DataFrame | None = None,
             curves: dict[str, pd.Series] | None = None) -> AlphaResult:
    """Run the long/short book and return BRAIN-comparable metrics.

    Pass ``curves`` to collect the cumulative PnL series for plotting.
    """
    w = build_weights(spec, f) if weights is None else weights
    fwd = f.returns                       # return realised on day t
    held = w.shift(1)                     # Delay 1: yesterday's alpha trades today
    pnl = (held * fwd).sum(axis=1, min_count=1)
    traded = held.notna().any(axis=1)
    pnl = pnl[traded].fillna(0.0)
    if pnl.empty or pnl.std() == 0:
        raise ValueError(f"{spec.key}: empty or constant pnl")

    sharpe = float(pnl.mean() / pnl.std() * np.sqrt(TRADING_DAYS))
    annual_return = float(pnl.mean() * TRADING_DAYS)
    turnover = float((w.fillna(0).diff().abs().sum(axis=1) / 2).reindex(pnl.index).mean())
    fitness = _fitness(sharpe, annual_return, turnover)
    drawdown = _max_drawdown(pnl.cumsum())

    # information coefficient: cross-sectional rank correlation, score vs next return
    score = pd.DataFrame(spec.fn(f))
    score = f.apply_universe(score.astype(float)).shift(1)
    ic_daily = score.corrwith(fwd, axis=1, method="spearman").reindex(pnl.index).dropna()
    ic = float(ic_daily.mean())
    ic_ir = float(ic_daily.mean() / ic_daily.std() * np.sqrt(TRADING_DAYS)) if ic_daily.std() else float("nan")

    # decile long/short, the tradable read on the same signal
    ls = quantile_spread(score, fwd, n=5)
    ls_sharpe = float(ls.mean() / ls.std() * np.sqrt(TRADING_DAYS)) if ls.std() else float("nan")

    by_year = {str(y): float(g.mean() / g.std() * np.sqrt(TRADING_DAYS))
               for y, g in pnl.groupby(pnl.index.year) if g.std() > 0}
    if curves is not None:
        curves[spec.key] = pnl.cumsum()

    return AlphaResult(
        key=spec.key, source=spec.source, source_sharpe=spec.source_sharpe,
        title=spec.title, sharpe=round(sharpe, 2), returns=round(annual_return, 4),
        turnover=round(turnover, 4), fitness=round(fitness, 2),
        drawdown=round(drawdown, 4), ic=round(ic, 4), ic_ir=round(ic_ir, 2),
        long_short_sharpe=round(ls_sharpe, 2), n_days=int(len(pnl)),
        start=str(pnl.index[0].date()), end=str(pnl.index[-1].date()),
        coverage=round(float(w.notna().sum(axis=1).mean()), 1),
        yearly_sharpe={k: round(v, 2) for k, v in by_year.items()},
        note=spec.note,
    )


def quantile_spread(score: pd.DataFrame, fwd: pd.DataFrame, n: int = 5) -> pd.Series:
    """Daily return of (top quintile - bottom quintile), equal weighted."""
    r = score.rank(axis=1, pct=True)
    top = fwd.where(r > 1 - 1.0 / n).mean(axis=1)
    bot = fwd.where(r < 1.0 / n).mean(axis=1)
    return (top - bot).dropna()


def quantile_table(score: pd.DataFrame, fwd: pd.DataFrame, n: int = 5) -> pd.Series:
    """Annualised return of each score quantile -- is the signal monotone?"""
    r = score.rank(axis=1, pct=True)
    out = {}
    for i in range(n):
        lo, hi = i / n, (i + 1) / n
        bucket = fwd.where((r > lo) & (r <= hi)).mean(axis=1)
        out[f"Q{i + 1}"] = round(float(bucket.mean() * TRADING_DAYS), 4)
    return pd.Series(out)
