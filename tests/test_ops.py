"""Checks on the BRAIN operators -- they decide every alpha's sign.

Run with:  .venv/bin/python tests/test_ops.py
"""

import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from alpha_lab import ops  # noqa: E402

FAILS: list[str] = []


def check(label, got, want, tol=1e-6):
    ok = abs(float(got) - float(want)) <= tol
    print(f"{'ok  ' if ok else 'FAIL'} {label}: got {got!r}, want {want!r}")
    if not ok:
        FAILS.append(label)


def check_le(label, got, bound, tol=1e-9):
    ok = float(got) <= float(bound) + tol
    print(f"{'ok  ' if ok else 'FAIL'} {label}: got {got!r}, want <= {bound!r}")
    if not ok:
        FAILS.append(label)


def test_decay_weights_newest_first():
    """The whole alpha bank decays its reversal legs; the newest day must dominate."""
    old_spike = pd.DataFrame({"a": [1.0, 0, 0, 0, 0, 0]})
    new_spike = pd.DataFrame({"a": [0.0, 0, 0, 0, 0, 1]})
    check("decay ignores a 6-day-old spike", ops.ts_decay_linear(old_spike, 3)["a"].iloc[-1], 0.0)
    check("decay weights today 3/6", ops.ts_decay_linear(new_spike, 3)["a"].iloc[-1], 0.5)
    ramp = pd.DataFrame({"a": [1.0, 2.0, 3.0]})
    check("decay of a ramp", ops.ts_decay_linear(ramp, 3)["a"].iloc[-1], (3 * 3 + 2 * 2 + 1) / 6)
    gap = pd.DataFrame({"a": [1.0, np.nan, 3.0]})
    check("decay renormalises over missing days", ops.ts_decay_linear(gap, 3)["a"].iloc[-1], 2.5)


def test_cross_sectional():
    row = pd.DataFrame([[1.0, 2.0, 3.0, 4.0]])
    check("rank is a percentile", ops.rank(row).iloc[0, -1], 1.0)
    check("rank bottom", ops.rank(row).iloc[0, 0], 0.25)
    scaled = ops.scale(pd.DataFrame([[1.0, -1.0, 2.0]]))
    check("scale books to 1.0", scaled.abs().sum(axis=1).iloc[0], 1.0)


def test_truncation_respects_cap():
    for row, cap in ([[0.9, -0.05, -0.05], 0.5], [[5.0, 1.0, -1.0], 0.4], [[1.0] * 25, 0.05]):
        t = ops.truncate(pd.DataFrame([row]), cap)
        # the cap is a ceiling, not a target: 25 equal names book 0.04 each
        check_le(f"truncate respects cap {cap}", t.abs().max(axis=1).iloc[0], cap)
        check(f"truncate books to 1.0 at cap {cap}", t.abs().sum(axis=1).iloc[0], 1.0, tol=1e-4)


def test_time_series():
    s = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0, 5.0]})
    check("ts_rank of a new high", ops.ts_rank(s, 3)["a"].iloc[-1], 1.0)
    check("ts_zscore of a ramp", ops.ts_zscore(s, 3)["a"].iloc[-1], 1.0)
    check("ts_delta", ops.ts_delta(s, 2)["a"].iloc[-1], 2.0)
    check("ts_mean", ops.ts_mean(s, 3)["a"].iloc[-1], 4.0)


def test_groups():
    g = pd.Series({"a": "X", "b": "X", "c": "Y", "d": "Y"})
    row = pd.DataFrame([[1.0, 2.0, 10.0, 20.0]], columns=["a", "b", "c", "d"])
    gr = ops.group_rank(row, g)
    check("group_rank is within group", gr.iloc[0]["c"], 0.5)
    gn = ops.group_neutralize(row, g)
    check("group_neutralize removes group mean", gn.iloc[0]["c"], -5.0)
    check("group_neutralize sums to zero in group", gn.iloc[0][["a", "b"]].sum(), 0.0)


def test_trade_when_holds():
    cond = pd.DataFrame({"a": [True, False, False, True]})
    alpha = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0]})
    held = ops.trade_when(cond, alpha, -1)
    check("trade_when holds the last traded value", held["a"].iloc[2], 1.0)
    check("trade_when updates when the gate opens", held["a"].iloc[3], 4.0)


def test_bool_shift_set_difference():
    """pandas shifts bools to object dtype, where ~True is -2, not False.

    Portfolio churn is a set difference between today's and yesterday's holdings;
    without the cast back to bool it silently becomes integer arithmetic.
    """
    pos = pd.DataFrame({"a": [False, True, True, False], "b": [True, True, False, False]})
    was = pos.shift(1).fillna(False).astype(bool)
    entered = (pos & ~was).sum(axis=1)
    check("names entered on day 1", entered.iloc[1], 1.0)   # 'a' entered, 'b' stayed
    check("names entered on day 2", entered.iloc[2], 0.0)
    check("average names entered", entered.mean(), 0.5)


if __name__ == "__main__":
    for fn in [v for k, v in sorted(globals().items()) if k.startswith("test_")]:
        print(f"\n== {fn.__name__}")
        fn()
    print("\n" + ("FAILED: " + ", ".join(FAILS) if FAILS else "all operator checks passed"))
    raise SystemExit(1 if FAILS else 0)
