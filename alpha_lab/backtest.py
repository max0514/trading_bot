"""Turn a translated alpha into a Taiwan-tradable portfolio and backtest it.

``evaluate.py`` measures an alpha the way BRAIN does: dollar neutral, long and
short, close to close, one day of delay.  That is the number comparable with
``alpha_db.json`` -- but it is not what a Taiwan account can trade.  Shorting
single names is capacity-limited, and every sale pays 0.3% securities
transaction tax on top of brokerage.

This module runs the version that could be traded: the top slice of the score,
long only, bought at the *next open* after the signal is known, through
``finlab.backtest.sim``.  Each alpha is reported gross and net, because for the
fast reversal legs the whole result is turnover cost and that should be visible
rather than mysterious.
"""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from . import ops
from .alphas import AlphaSpec
from .fields import Fields

# Taiwan retail defaults: 0.1425% brokerage at a 1/3 discount, 0.3% sell-side tax.
FEE_RATIO = 1.425 / 1000 / 3
TAX_RATIO = 3 / 1000


@dataclass
class BacktestResult:
    """Long-only outcome for one alpha, gross and net of Taiwan trading costs."""

    key: str
    source: str
    n_stocks: int
    resample: str
    annual_return: float          # net of fees and tax
    sharpe: float
    max_drawdown: float
    gross_annual_return: float    # same portfolio, zero costs
    gross_sharpe: float
    cost_drag: float              # gross - net, i.e. what trading it costs
    names_replaced_per_day: float
    avg_positions: float
    exit_mult: float
    market_annual_return: float
    market_sharpe: float
    market_max_drawdown: float
    excess_vs_market: float       # gross excess, the signal's own contribution
    trades: int
    start: str
    end: str
    equity: pd.Series | None = None   # net cumulative return, for plotting

    def as_row(self) -> dict:
        """The flat record for the CSV -- the curve is saved separately."""
        row = self.__dict__.copy()
        row.pop("equity", None)
        return row


def selection_score(spec: AlphaSpec, f: Fields) -> pd.DataFrame:
    """The score used to pick names: decayed and neutralised, but not truncated.

    Truncation clips the extremes to a common cap, which would make "the top N
    weights" a tie-break between capped names rather than a ranking.
    """
    raw = f.apply_universe(pd.DataFrame(spec.fn(f)).astype(float))
    decayed = ops.decay_linear_setting(raw, spec.decay)
    return ops.neutralize(decayed, f.industry, spec.neut)


def long_only_position(spec: AlphaSpec, f: Fields, n_stocks: int = 30,
                       exit_mult: float = 2.0) -> pd.DataFrame:
    """Top-``n_stocks`` names as equal-weight longs, with BRAIN's Delay 1.

    The score is shifted one day, so a position dated D was decided from data up
    to the close of D-1 and is bought at D's open.

    ``exit_mult`` adds a hysteresis band: a name is bought when it enters the top
    ``n_stocks`` and held until it falls out of the top ``n_stocks * exit_mult``.
    Without it a hard rank cut re-trades a quarter of the book every day on
    near-ties between names whose scores barely moved -- which in Taiwan is paid
    for twice, in brokerage and in the 0.3% sell tax.  ``exit_mult = 1`` restores
    the plain top-N cut.
    """
    score = selection_score(spec, f).shift(1)
    ranks = score.rank(axis=1, ascending=False)
    enter = ranks <= n_stocks
    if exit_mult and exit_mult > 1:
        leave = ranks > n_stocks * exit_mult
        state = enter.where(enter | leave)          # NaN = neither, i.e. keep holding
        held = state.ffill().fillna(False).astype(bool)
    else:
        held = enter
    return held & f.tradable


def run_sim(spec: AlphaSpec, f: Fields, n_stocks: int = 30,
            resample: str | None = None, fee_ratio: float = FEE_RATIO,
            tax_ratio: float = TAX_RATIO, position: pd.DataFrame | None = None,
            exit_mult: float = 2.0):
    """Backtest the long-only portfolio with finlab's simulator."""
    from finlab.backtest import sim

    pos = (long_only_position(spec, f, n_stocks=n_stocks, exit_mult=exit_mult)
           if position is None else position)
    return sim(position=pos, resample=resample, fee_ratio=fee_ratio,
               tax_ratio=tax_ratio, trade_at_price="open", upload=False, name=spec.key)


def market_stats(f: Fields) -> dict[str, float]:
    """Equal-weight buy-and-hold of the tradable universe -- the honest benchmark.

    An alpha that beats this gross but not net has not beaten anything: the
    comparison is against holding the same names with no signal at all.
    """
    mkt = f.returns.where(f.tradable).mean(axis=1).dropna()
    equity = (1 + mkt).cumprod()
    peak = equity.cummax()
    return {
        "annual_return": float(mkt.mean() * 252),
        "sharpe": float(mkt.mean() / mkt.std() * (252 ** 0.5)),
        "max_drawdown": -float(((peak - equity) / peak).max()),
    }


def market_return(f: Fields) -> float:
    """Annualised return of the equal-weight universe."""
    return market_stats(f)["annual_return"]


def run(spec: AlphaSpec, f: Fields, n_stocks: int = 30,
        resample: str | None = None, exit_mult: float = 2.0) -> BacktestResult:
    """Run the long-only portfolio twice -- with costs and without -- and compare."""
    pos = long_only_position(spec, f, n_stocks=n_stocks, exit_mult=exit_mult)
    net = run_sim(spec, f, n_stocks, resample, position=pos)
    gross = run_sim(spec, f, n_stocks, resample, fee_ratio=0.0, tax_ratio=0.0,
                    position=pos)

    ns, gs = net.get_stats(), gross.get_stats()
    equity = pd.Series(net.creturn)
    trades = getattr(net, "trades", None)
    # shift() on a bool frame yields object dtype, where ~True is -2, so the
    # cast back to bool is what makes this a set difference and not arithmetic
    was_held = pos.shift(1).fillna(False).astype(bool)
    churn = float((pos & ~was_held).sum(axis=1).mean())
    avg_positions = float(pos.sum(axis=1).replace(0, float("nan")).mean())
    mkt = market_stats(f)
    gross_ret = float(gs.get("cagr", float("nan")))
    net_ret = float(ns.get("cagr", float("nan")))

    return BacktestResult(
        key=spec.key, source=spec.source, n_stocks=n_stocks,
        resample=str(resample or "daily"),
        annual_return=round(net_ret, 4),
        sharpe=round(float(ns.get("daily_sharpe", float("nan"))), 2),
        max_drawdown=round(float(ns.get("max_drawdown", float("nan"))), 4),
        gross_annual_return=round(gross_ret, 4),
        gross_sharpe=round(float(gs.get("daily_sharpe", float("nan"))), 2),
        cost_drag=round(gross_ret - net_ret, 4),
        names_replaced_per_day=round(churn, 1),
        avg_positions=round(avg_positions, 1),
        exit_mult=exit_mult,
        market_annual_return=round(mkt["annual_return"], 4),
        market_sharpe=round(mkt["sharpe"], 2),
        market_max_drawdown=round(mkt["max_drawdown"], 4),
        excess_vs_market=round(gross_ret - mkt["annual_return"], 4),
        trades=int(len(trades)) if trades is not None else -1,
        start=str(equity.index[0].date()), end=str(equity.index[-1].date()),
        equity=equity,
    )
