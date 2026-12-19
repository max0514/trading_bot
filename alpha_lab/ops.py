"""WorldQuant BRAIN Fast Expression operators, implemented on pandas DataFrames.

Every operator takes and returns a DataFrame shaped (date x stock_id) so that an
alpha written in BRAIN syntax can be transcribed almost line for line.

Conventions that match BRAIN:
  * cross-sectional operators (``rank``, ``scale``, ``group_*``) work row-wise,
    skipping NaN, and never leak a stock's own value across dates;
  * ``rank`` and ``ts_rank`` return values in [0, 1];
  * time-series operators use a trailing window that includes today.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

__all__ = [
    "rank", "zscore", "scale", "winsorize", "truncate", "signed_power", "log",
    "ts_mean", "ts_std_dev", "ts_sum", "ts_delta", "ts_delay", "ts_rank",
    "ts_zscore", "ts_decay_linear", "ts_backfill", "ts_min", "ts_max",
    "ts_corr", "ts_count_nans",
    "group_rank", "group_zscore", "group_neutralize", "group_mean",
    "if_else", "trade_when", "decay_linear_setting", "neutralize", "to_weights",
]


def _as_frame(x) -> pd.DataFrame:
    if isinstance(x, pd.DataFrame):
        return x
    raise TypeError(f"expected DataFrame, got {type(x).__name__}")


# --------------------------------------------------------------------------
# cross-sectional
# --------------------------------------------------------------------------
def rank(x: pd.DataFrame) -> pd.DataFrame:
    """Cross-sectional rank scaled to [0, 1] (BRAIN ``rank``)."""
    return _as_frame(x).rank(axis=1, pct=True)


def zscore(x: pd.DataFrame) -> pd.DataFrame:
    """Cross-sectional z-score (BRAIN ``zscore``)."""
    x = _as_frame(x)
    return x.sub(x.mean(axis=1), axis=0).div(x.std(axis=1).replace(0, np.nan), axis=0)


def scale(x: pd.DataFrame, booksize: float = 1.0) -> pd.DataFrame:
    """Rescale each row so that the sum of absolute values equals ``booksize``."""
    x = _as_frame(x)
    norm = x.abs().sum(axis=1).replace(0, np.nan)
    return x.div(norm, axis=0) * booksize


def winsorize(x: pd.DataFrame, std: float = 4.0) -> pd.DataFrame:
    """Clip each row at +/- ``std`` cross-sectional standard deviations."""
    x = _as_frame(x)
    mu, sd = x.mean(axis=1), x.std(axis=1)
    lo, hi = mu - std * sd, mu + std * sd
    return x.clip(lower=lo, upper=hi, axis=0)


def truncate(x: pd.DataFrame, max_weight: float = 0.05, iters: int = 20) -> pd.DataFrame:
    """BRAIN truncation: cap any single weight at ``max_weight`` of the book.

    Clipping shrinks the book, and re-scaling can push a capped name back over
    the cap, so clip and re-scale alternate until nothing exceeds the cap.  Rows
    with too few names to spread the book stay under-deployed rather than
    breaking the cap, which is what BRAIN does too.
    """
    x = _as_frame(x)
    w = scale(x)
    for _ in range(iters):
        if not (w.abs() > max_weight + 1e-12).to_numpy().any():
            break
        w = scale(w.clip(lower=-max_weight, upper=max_weight))
    return w.clip(lower=-max_weight, upper=max_weight)


def signed_power(x: pd.DataFrame, e: float) -> pd.DataFrame:
    x = _as_frame(x)
    return np.sign(x) * x.abs().pow(e)


def log(x: pd.DataFrame) -> pd.DataFrame:
    x = _as_frame(x)
    return np.log(x.where(x > 0))


# --------------------------------------------------------------------------
# time series
# --------------------------------------------------------------------------
def _roll(x: pd.DataFrame, d: int, min_periods: int | None = None):
    return _as_frame(x).rolling(d, min_periods=min_periods or max(2, d // 2))


def ts_mean(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _roll(x, d).mean()


def ts_std_dev(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _roll(x, d).std()


def ts_sum(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _roll(x, d).sum()


def ts_min(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _roll(x, d).min()


def ts_max(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _roll(x, d).max()


def ts_delta(x: pd.DataFrame, d: int) -> pd.DataFrame:
    x = _as_frame(x)
    return x - x.shift(d)


def ts_delay(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _as_frame(x).shift(d)


def ts_rank(x: pd.DataFrame, d: int) -> pd.DataFrame:
    """Rank of today's value inside the trailing ``d`` observations, in [0, 1]."""
    return _roll(x, d).rank(pct=True)


def ts_zscore(x: pd.DataFrame, d: int) -> pd.DataFrame:
    r = _roll(x, d)
    return (_as_frame(x) - r.mean()) / r.std().replace(0, np.nan)


def ts_decay_linear(x: pd.DataFrame, d: int) -> pd.DataFrame:
    """Linearly weighted trailing average: today gets weight d, t-d+1 gets 1.

    Weights are renormalised over the observations that are actually present, so
    a missing day shrinks the window rather than the value.
    """
    x = _as_frame(x)
    if d <= 1:
        return x
    num = None
    den = None
    for i in range(d):
        w = float(d - i)
        shifted = x.shift(i)
        contrib = shifted * w
        mass = shifted.notna().astype(float) * w
        num = contrib if num is None else num.add(contrib, fill_value=0.0)
        den = mass if den is None else den.add(mass, fill_value=0.0)
    return num / den.replace(0.0, np.nan)


def ts_backfill(x: pd.DataFrame, d: int) -> pd.DataFrame:
    """Carry the last observed value forward for at most ``d`` periods."""
    return _as_frame(x).ffill(limit=d)


def ts_corr(x: pd.DataFrame, y: pd.DataFrame, d: int) -> pd.DataFrame:
    return _as_frame(x).rolling(d, min_periods=max(2, d // 2)).corr(_as_frame(y))


def ts_count_nans(x: pd.DataFrame, d: int) -> pd.DataFrame:
    return _as_frame(x).isna().rolling(d, min_periods=1).sum()


# --------------------------------------------------------------------------
# group operators
# --------------------------------------------------------------------------
def _group_apply(x: pd.DataFrame, groups: pd.Series, how: str) -> pd.DataFrame:
    """Apply a row-wise operation inside each group of columns."""
    x = _as_frame(x)
    if groups is None:
        return {"rank": rank, "zscore": zscore, "neutralize": lambda f: f.sub(f.mean(axis=1), axis=0),
                "mean": lambda f: f.apply(lambda r: r.mean(), axis=1)}[how](x)

    g = groups.reindex(x.columns)
    out = pd.DataFrame(np.nan, index=x.index, columns=x.columns, dtype=float)
    # unlabelled stocks form their own bucket so they are not silently dropped
    labels = g.fillna("__other__")
    for _, cols in labels.groupby(labels):
        sub = x[cols.index]
        if how == "rank":
            res = sub.rank(axis=1, pct=True)
        elif how == "zscore":
            res = sub.sub(sub.mean(axis=1), axis=0).div(sub.std(axis=1).replace(0, np.nan), axis=0)
        elif how == "neutralize":
            res = sub.sub(sub.mean(axis=1), axis=0)
        elif how == "mean":
            res = pd.DataFrame(
                np.repeat(sub.mean(axis=1).values[:, None], sub.shape[1], axis=1),
                index=sub.index, columns=sub.columns,
            )
        else:  # pragma: no cover - guarded by callers
            raise ValueError(how)
        out[cols.index] = res
    return out


def group_rank(x: pd.DataFrame, groups: pd.Series | None) -> pd.DataFrame:
    """Rank within group, in [0, 1] (BRAIN ``group_rank``)."""
    return _group_apply(x, groups, "rank")


def group_zscore(x: pd.DataFrame, groups: pd.Series | None) -> pd.DataFrame:
    return _group_apply(x, groups, "zscore")


def group_neutralize(x: pd.DataFrame, groups: pd.Series | None) -> pd.DataFrame:
    """Subtract the group mean (BRAIN ``group_neutralize``)."""
    return _group_apply(x, groups, "neutralize")


def group_mean(x: pd.DataFrame, groups: pd.Series | None) -> pd.DataFrame:
    return _group_apply(x, groups, "mean")


# --------------------------------------------------------------------------
# conditionals
# --------------------------------------------------------------------------
def if_else(cond: pd.DataFrame, a, b) -> pd.DataFrame:
    cond = _as_frame(cond).astype("boolean")
    a = a if isinstance(a, pd.DataFrame) else pd.DataFrame(a, index=cond.index, columns=cond.columns)
    b = b if isinstance(b, pd.DataFrame) else pd.DataFrame(b, index=cond.index, columns=cond.columns)
    return a.where(cond.fillna(False), b)


def trade_when(cond: pd.DataFrame, alpha: pd.DataFrame, exit_value=-1) -> pd.DataFrame:
    """Hold the previous position while ``cond`` is false (BRAIN ``trade_when``).

    ``exit_value = -1`` means "never force an exit", which is how the BRAIN
    alphas in this repo use it.
    """
    alpha = _as_frame(alpha)
    held = alpha.where(_as_frame(cond).fillna(False))
    if exit_value == -1:
        return held.ffill()
    return held.ffill().where(held.notna(), exit_value)


# --------------------------------------------------------------------------
# simulation settings (applied after the expression is evaluated)
# --------------------------------------------------------------------------
def decay_linear_setting(x: pd.DataFrame, decay: int) -> pd.DataFrame:
    """BRAIN's ``Decay`` setting: linear blend of the last ``decay`` alpha values."""
    if not decay or decay <= 1:
        return _as_frame(x)
    return ts_decay_linear(x, int(decay))


def neutralize(x: pd.DataFrame, groups: pd.Series | None, mode: str = "market") -> pd.DataFrame:
    """BRAIN's ``Neutralization`` setting.

    ``market`` subtracts the cross-sectional mean, ``industry``/``subindustry``
    subtract the group mean, ``none`` leaves the alpha alone.
    """
    x = _as_frame(x)
    mode = (mode or "none").lower()
    if mode in ("none", ""):
        return x
    if mode in ("market", "statistical"):
        return x.sub(x.mean(axis=1), axis=0)
    if mode in ("industry", "subindustry", "sector", "group"):
        return group_neutralize(x, groups)
    raise ValueError(f"unknown neutralization {mode!r}")


def to_weights(x: pd.DataFrame, groups: pd.Series | None = None,
               neut: str = "market", decay: int = 0,
               max_weight: float | None = 0.05) -> pd.DataFrame:
    """Turn a raw alpha score into BRAIN-style dollar-neutral weights."""
    x = decay_linear_setting(_as_frame(x), decay)
    x = neutralize(x, groups, neut)
    x = scale(x)
    if max_weight:
        x = truncate(x, max_weight)
    return x
