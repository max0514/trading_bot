"""Turn the sweep's CSVs into a readable comparison of Taiwan vs US results.

    .venv/bin/python -m alpha_lab.report            # writes alpha_results/REPORT.md
"""

from __future__ import annotations

import json
import os

import pandas as pd

from .alphas import REGISTRY, UNTRANSLATED

RESULTS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       "alpha_results")

# BRAIN's consultant submission gates, from alpha_db.json lesson #1.
GATES = {"sharpe": 1.58, "fitness": 1.0, "turnover": 0.70}


def verdict(row: pd.Series) -> str:
    """Apply the BRAIN gates to the Taiwan numbers."""
    if row["sharpe"] >= GATES["sharpe"] and row["fitness"] >= GATES["fitness"] \
            and row["turnover"] <= GATES["turnover"]:
        return "PASS"
    why = []
    if row["sharpe"] < GATES["sharpe"]:
        why.append(f"Sharpe {row['sharpe']:.2f}<{GATES['sharpe']}")
    if row["fitness"] < GATES["fitness"]:
        why.append(f"fitness {row['fitness']:.2f}<1.0")
    if row["turnover"] > GATES["turnover"]:
        why.append(f"turnover {row['turnover']:.0%}>70%")
    return "FAIL: " + ", ".join(why)


def load() -> tuple[pd.DataFrame, pd.DataFrame | None, dict]:
    f = pd.read_csv(os.path.join(RESULTS, "factor_metrics.csv"))
    bt_path = os.path.join(RESULTS, "long_only_backtest.csv")
    bt = pd.read_csv(bt_path) if os.path.exists(bt_path) else None
    yr_path = os.path.join(RESULTS, "yearly_sharpe.json")
    yearly = json.load(open(yr_path)) if os.path.exists(yr_path) else {}
    return f, bt, yearly


def build() -> str:
    f, bt, yearly = load()
    f = f.sort_values("sharpe", ascending=False).reset_index(drop=True)
    f["verdict"] = f.apply(verdict, axis=1)
    f["transfer"] = (f["sharpe"] / f["source_sharpe"]).round(2)

    out = ["# BRAIN alpha bank on Taiwan data", ""]
    out.append(f"Sample: {f['start'].min()} to {f['end'].max()}  "
               f"({int(f['n_days'].max())} trading days, finlab free tier ends 2023-12-29)")
    out.append("")
    out.append("`sharpe`/`returns`/`turnover`/`fitness` are the dollar-neutral long-short "
               "book under BRAIN's own definitions, so they sit next to `US SR`, the Sharpe "
               "the same expression scored on US data. `transfer` is TW Sharpe / US Sharpe.")
    out.append("")
    out.append("| alpha | from | US SR | TW SR | transfer | ann.ret | turnover | fitness | IC | IC IR | verdict |")
    out.append("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|---|")
    for _, r in f.iterrows():
        out.append(
            f"| `{r['key']}` | {r['source']} | {r['source_sharpe']:.2f} | **{r['sharpe']:.2f}** | "
            f"{r['transfer']:.2f} | {r['returns']:.1%} | {r['turnover']:.0%} | {r['fitness']:.2f} | "
            f"{r['ic']:+.4f} | {r['ic_ir']:.1f} | {r['verdict']} |")
    out.append("")

    if bt is not None:
        bt = bt.sort_values("gross_annual_return", ascending=False)
        mkt = bt["market_annual_return"].iloc[0]
        out.append("## Long-only, as a Taiwan account would trade it")
        out.append("")
        out.append(f"Top {int(bt['n_stocks'].iloc[0])} names, equal weight, bought at the next "
                   f"open, 0.1425%/3 brokerage + 0.3% transaction tax, holding a name until it "
                   f"leaves the top {int(bt['n_stocks'].iloc[0] * bt['exit_mult'].iloc[0])}.")
        out.append("")
        out.append("| alpha | gross | net | cost drag | excess vs mkt | net Sharpe | max DD | names/day |")
        out.append("|---|--:|--:|--:|--:|--:|--:|--:|")
        out.append(f"| **buy the universe, no signal** | {mkt:.1%} | {mkt:.1%} | 0.0% | - | "
                   f"**{bt['market_sharpe'].iloc[0]:.2f}** | {bt['market_max_drawdown'].iloc[0]:.1%} | 0 |")
        for _, r in bt.iterrows():
            out.append(
                f"| `{r['key']}` | {r['gross_annual_return']:.1%} | {r['annual_return']:.1%} | "
                f"{r['cost_drag']:.1%} | {r['excess_vs_market']:+.1%} | {r['sharpe']:.2f} | "
                f"{r['max_drawdown']:.1%} | {r['names_replaced_per_day']:.0f} |")
        out.append("")

    if yearly:
        years = sorted({y for d in yearly.values() if d for y in d})
        out.append("## Sharpe by year (the local IS-ladder check)")
        out.append("")
        out.append("| alpha | " + " | ".join(years) + " |")
        out.append("|---" * (len(years) + 1) + "|")
        for key in f["key"]:
            d = yearly.get(key) or {}
            out.append(f"| `{key}` | " + " | ".join(
                f"{d[y]:.2f}" if y in d else "-" for y in years) + " |")
        out.append("")

    out.append("## Substitutions")
    out.append("")
    for key in f["key"]:
        spec = REGISTRY.get(key)
        if spec and spec.note:
            out.append(f"* **`{key}`** (from {spec.source}) -- {spec.note}")
    out.append("")
    out.append("## Families with no Taiwan equivalent")
    out.append("")
    for fam, why in UNTRANSLATED.items():
        out.append(f"* `{fam}` -- {why}")
    out.append("")
    out.append("Generated by `python -m alpha_lab.report` from `alpha_results/*.csv`.")
    return "\n".join(out)


def main() -> None:
    md = build()
    path = os.path.join(RESULTS, "REPORT.md")
    with open(path, "w") as fh:
        fh.write(md + "\n")
    print(md)
    print(f"\nwrote {path}")


if __name__ == "__main__":
    main()
