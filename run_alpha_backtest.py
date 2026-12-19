#!/usr/bin/env python
"""Backtest the Taiwan translations of the BRAIN alpha bank.

    python run_alpha_backtest.py                      # every alpha, factor metrics
    python run_alpha_backtest.py -a tw_intraday_range_reversal --sim
    python run_alpha_backtest.py --top 150 --start 2015-01-01 --sim --n-stocks 20

Factor metrics (Sharpe / returns / turnover / fitness) are the dollar-neutral
long-short book, directly comparable with the US numbers in alpha_db.json.
``--sim`` additionally runs the long-only, top-N, fee-and-tax version through
finlab's simulator, which is the part that could be traded in Taiwan.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from alpha_lab import alphas as A           # noqa: E402
from alpha_lab import backtest as B         # noqa: E402
from alpha_lab import evaluate as E         # noqa: E402
from alpha_lab import signs as S            # noqa: E402
from alpha_lab.fields import Fields, Universe, login  # noqa: E402

OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "alpha_results")


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-a", "--alpha", action="append", default=None,
                   help="alpha key to run (repeatable); default: all registered")
    p.add_argument("--top", type=int, default=300,
                   help="liquidity universe size, the TOPxxxx analogue (default 300)")
    p.add_argument("--start", default="2013-01-01")
    p.add_argument("--end", default=None)
    p.add_argument("--market", default="TSE_OTC")
    p.add_argument("--sim", action="store_true",
                   help="also run the long-only finlab backtest")
    p.add_argument("--n-stocks", type=int, default=30,
                   help="positions in the long-only portfolio (default 30)")
    p.add_argument("--exit-mult", type=float, default=2.0,
                   help="hold a name until it leaves the top n_stocks*exit_mult "
                        "(1.0 = plain top-N cut, default 2.0)")
    p.add_argument("--resample", default="D",
                   help="long-only rebalance frequency: D (daily), W, M (default D)")
    p.add_argument("--list", action="store_true", help="list the alphas and exit")
    p.add_argument("--sign-audit", action="store_true",
                   help="audit each leg's sign: choose it on the years before "
                        "--split, then score that choice on the years after")
    p.add_argument("--steady", type=float, default=0.75,
                   help="share of early years that must agree before a flip is "
                        "called for (default 0.75); raise it to be stricter")
    p.add_argument("--min-sharpe", type=float, default=0.5,
                   help="how far from zero the early Sharpe must be before a "
                        "sign is read off it at all (default 0.5)")
    p.add_argument("--split", default=S.DEFAULT_SPLIT,
                   help=f"sign-audit in/out-of-sample boundary (default {S.DEFAULT_SPLIT})")
    p.add_argument("--out", default=OUT_DIR)
    return p.parse_args(argv)


def list_alphas() -> None:
    print(f"{'key':34s} {'from':9s} {'US SR':>6s}  families")
    for k, spec in A.REGISTRY.items():
        print(f"{k:34s} {spec.source:9s} {spec.source_sharpe:6.2f}  {','.join(spec.families)}")
    print("\nnot translated:")
    for fam, why in A.UNTRANSLATED.items():
        print(f"  {fam:16s} {why}")


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.list:
        list_alphas()
        return 0

    keys = args.alpha or A.keys()
    unknown = [k for k in keys if k not in A.REGISTRY]
    if unknown:
        print(f"unknown alpha(s): {', '.join(unknown)}\n", file=sys.stderr)
        list_alphas()
        return 2

    os.makedirs(args.out, exist_ok=True)
    login()
    universe = Universe(market=args.market, top=args.top, start=args.start, end=args.end)
    f = Fields(universe)
    print(f"universe: {args.market} top{args.top}  "
          f"{f.calendar[0].date()} -> {f.calendar[-1].date()}  "
          f"{len(f.columns)} symbols, {len(f.calendar)} days\n")

    if args.sign_audit:
        df = S.audit(f, split=args.split, steady=args.steady,
                     min_sharpe=args.min_sharpe)
        cols = ["leg", "is_sharpe", "is_years_pos", "chosen_sign", "oos_sharpe",
                "oos_with_sign", "oos_years_pos", "full_sharpe", "verdict"]
        print(f"sign audit: sign chosen on data before {args.split}, "
              f"scored on data after it\n")
        print(df[cols].to_string(index=False))
        path = os.path.join(args.out, "sign_audit.csv")
        df.to_csv(path, index=False)
        print(f"\nwrote {path}")
        for k, v in (df.attrs.get("failures") or {}).items():
            print(f"  FAILED {k}: {v}")
        return 0

    rows, bt_rows, curves, equity, net_equity, failures = [], [], {}, {}, {}, {}
    for key in keys:
        spec = A.get(key)
        print(f"-> {key} (from {spec.source}, US Sharpe {spec.source_sharpe})", flush=True)
        try:
            w = E.build_weights(spec, f)
            res = E.evaluate(spec, f, weights=w, curves=equity)
            rows.append(res.as_row())
            curves[key] = res.yearly_sharpe
            print(f"   TW Sharpe {res.sharpe:5.2f} | ret {res.returns:7.2%} | "
                  f"turnover {res.turnover:6.2%} | fitness {res.fitness:5.2f} | "
                  f"IC {res.ic:+.4f} (IR {res.ic_ir:.2f})")
            if args.sim:
                bt = B.run(spec, f, n_stocks=args.n_stocks,
                           resample=None if args.resample in ("", "D", "daily") else args.resample,
                           exit_mult=args.exit_mult)
                bt_rows.append(bt.as_row())
                net_equity[key] = bt.equity
                print(f"   long-only  net CAGR {bt.annual_return:7.2%} | "
                      f"gross {bt.gross_annual_return:7.2%} | cost {bt.cost_drag:6.2%} | "
                      f"excess vs mkt {bt.excess_vs_market:+7.2%} | "
                      f"{bt.names_replaced_per_day:.1f} names/day of {bt.avg_positions:.0f}")
        except Exception as exc:  # keep going; one broken alpha must not stop the sweep
            failures[key] = f"{type(exc).__name__}: {exc}"
            print(f"   FAILED {failures[key]}", flush=True)
            traceback.print_exc(limit=3)

    if rows:
        df = pd.DataFrame(rows).sort_values("sharpe", ascending=False)
        path = os.path.join(args.out, "factor_metrics.csv")
        df.to_csv(path, index=False)
        cols = ["key", "source", "source_sharpe", "sharpe", "returns", "turnover",
                "fitness", "ic", "ic_ir", "long_short_sharpe", "n_days"]
        print("\n" + df[cols].to_string(index=False))
        print(f"\nwrote {path}")
        with open(os.path.join(args.out, "yearly_sharpe.json"), "w") as fh:
            json.dump(curves, fh, indent=1)
    if equity:
        # cumulative PnL of the dollar-neutral book, one column per alpha
        eq = pd.DataFrame(equity).sort_index()
        eq.index.name = "date"
        eq.round(5).to_csv(os.path.join(args.out, "factor_equity.csv"))
        print(f"wrote {os.path.join(args.out, 'factor_equity.csv')}")
    if net_equity:
        ne = pd.DataFrame(net_equity).sort_index()
        ne.index.name = "date"
        ne.round(5).to_csv(os.path.join(args.out, "long_only_equity.csv"))
        print(f"wrote {os.path.join(args.out, 'long_only_equity.csv')}")
    if bt_rows:
        bdf = pd.DataFrame(bt_rows).sort_values("sharpe", ascending=False)
        bpath = os.path.join(args.out, "long_only_backtest.csv")
        bdf.to_csv(bpath, index=False)
        print("\n" + bdf.to_string(index=False))
        print(f"wrote {bpath}")
    if failures:
        print("\nfailures:")
        for k, v in failures.items():
            print(f"  {k}: {v}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
