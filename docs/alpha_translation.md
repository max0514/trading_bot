# Porting the BRAIN alpha bank to Taiwan with finlab

`/Users/max/Desktop/Alpha_Factory_db/alpha_db.json` holds 118 WorldQuant BRAIN
alphas (22 live, 12 ready to submit) built on **US** data: `pv1`, `fundamental7`,
`behavioral_signals`, `earningscall_sentiment`, `order_flow_imb`, `institutions20`.
`alpha_lab/` re-implements the ideas on **Taiwan** data through finlab, and
`run_alpha_backtest.py` scores them.

Nothing here re-uses BRAIN's data or simulator. What is carried over is the
*structure* of each expression: which legs, what sign, what horizon, what
neutralisation, what decay — so that a Taiwan result can be read next to the US
Sharpe in the bank.

## What the code does

| file | role |
|---|---|
| `alpha_lab/ops.py` | BRAIN Fast Expression operators on pandas frames: `rank`, `ts_zscore`, `ts_decay_linear`, `group_rank`, `trade_when`, `scale`, truncation … |
| `alpha_lab/fields.py` | the field dictionary: BRAIN field name → finlab dataset, aligned onto one daily calendar, point in time |
| `alpha_lab/alphas.py` | the 17 translated alphas, each tagged with the BRAIN id it came from |
| `alpha_lab/evaluate.py` | BRAIN-shaped metrics: Sharpe, return, turnover, fitness, drawdown, IC |
| `alpha_lab/backtest.py` | the long-only, fee-and-tax version through `finlab.backtest.sim` |
| `tests/test_ops.py` | operator checks — these decide every alpha's sign |

```bash
.venv/bin/python run_alpha_backtest.py --list              # what is registered
.venv/bin/python run_alpha_backtest.py --top 300 --sim      # full sweep
.venv/bin/python run_alpha_backtest.py -a tw_quality_value_reversal --sim
```

## Field map

### Price / volume (`pv1`) — exact, no substitution

| BRAIN | Taiwan |
|---|---|
| `close` / `open` / `high` / `low` | `etl:adj_close` / `adj_open` / `adj_high` / `adj_low` |
| `volume` | `price:成交股數` |
| `vwap` | `price:成交金額 / price:成交股數` |
| `adv20` | 20-day mean of `price:成交金額` |
| `cap` | `etl:market_value` |
| `returns` | `adj_close.pct_change()` |
| `industry` / `subindustry` | `security_categories.category` (exchange industry) |
| `TOP3000` / `TOP500` universe | top *N* by 60-day dollar volume, ≥ NT$5, TSE+OTC |

### Quarterly fundamentals (`fundamental7`, `fundamental23`, `fundamental6`)

| BRAIN field | Taiwan |
|---|---|
| `fnd7_ointfund_qelas` (sales) | `financial_statement:營業收入淨額` |
| `fnd7_ointfund_qsgoc` (COGS) | `financial_statement:營業成本` |
| `fnd7_ointfund_qagsx` (SG&A) | `financial_statement:營業費用` |
| `fnd7_ointfund_qfcnao` (CFO) | `financial_statement:營業活動之淨現金流入_流出` |
| `fnd7_ointfund_qta` (assets) | `financial_statement:資產總額` |
| `fnd7_ointfund_qin` (net income) | `fundamental_features:歸屬母公司淨利` |
| `fnd7_ointfund_21fpeo` (TTM EPS) | `financial_statement:每股盈餘`, 4-quarter sum |
| `fnd7_ointfund_qdpxt` (depreciation) | `fundamental_features:折舊` |
| `fnd23_ebit` | `financial_statement:營業利益`, TTM |
| `fnd23_ve` (enterprise value) | `etl:market_value + 負債總額 − 現金及約當現金` |
| accruals | `(TTM 淨利 − TTM 營業現金流) / 資產總額` |

Quarterly data is stamped with its statutory filing deadline (finlab's
`.deadline()`) before being forward-filled onto trading days, so a quarter is
never visible before it could have been read. Taiwan statements start **2013**,
which is what bounds the fundamental alphas.

### US-only datasets — what stands in, and why

| BRAIN dataset | Taiwan stand-in | why it is the right analogue |
|---|---|---|
| `short_interest_pred`, `risk59_daystocover` | `margin_transactions:融券今日餘額`, `security_lending_sell:借券賣出餘額`, 券資比 | Taiwan publishes short balances **daily** per stock; days-to-cover is the same ratio against 20-day volume |
| `order_flow_imb` (`customer_vol_imbalance`) | `institutional_investors_trading_summary` 外資 + 投信 net buy ÷ volume | both measure which side of the tape informed money is on, as a share of volume |
| `institutions18` (`hedge_fund_ownership_percent`) | `foreign_investors_shareholding:全體外資及陸資持股比率` | the local "institutional ownership %" series, published daily |
| `analyst4`, `model30` (`star_new_eps_smart_estimate_fy1`) | `monthly_revenue:去年同月增減(%)`, z-scored over 3 years | Taiwan has no broad analyst-estimate feed; every listed company reports revenue by the 10th of the following month and **that print is what moves local numbers** |
| `behavioral_signals:consecutive_return_streak_length` | reimplemented from returns | a pure price construct, no vendor data needed |
| `earningscall_sentiment` | monthly revenue surprise (same series as above) | no Taiwan call-transcript sentiment exists; monthly revenue is the local soft-news flow |
| `option8` IV skew | `etl:inventory:大於一千張佔比` change (集保大戶持股) | no free per-stock Taiwan IV surface; the >1000-lot holder share is the local "who is accumulating" signal |

### Families left untranslated

`options_iv`, `options_flow` (TAIFEX single-stock option flow is not in finlab),
`call_sentiment` (no transcript feed), `hiring` (no job-postings panel),
`ml_predictions` (`model262`, `multifactor_return_pred` are vendor US models),
`insiders` (`director_supervisor_shareholding_detail` and `major_shareholders_10pct`
are VIP-only), `risk_model`, `ma_likelihood`. `run_alpha_backtest.py --list`
prints this list with reasons.

## How an alpha is scored

Two numbers, because they answer different questions.

**1. Factor metrics (`evaluate.py`) — comparable with `alpha_db.json`.**
The expression is masked to the universe, decayed by the BRAIN `Decay` setting,
neutralised (`Statistical` → market, `Subindustry` → industry), scaled to a
1-unit book and truncated at the BRAIN cap. Yesterday's weights earn today's
return (BRAIN `Delay 1`), close to close. Sharpe, annual return, turnover and
`fitness = sharpe × √(|return| / max(turnover, 0.125))` follow BRAIN's own
definitions. Also reported: the information coefficient (daily cross-sectional
Spearman of score vs next-day return) and the quintile long-short Sharpe.

**2. Long-only backtest (`backtest.py`) — what a Taiwan account could trade.**
Top *N* of the score, equal weight, **bought at the next open** after the signal
is known, through `finlab.backtest.sim` with 0.1425%/3 brokerage and 0.3%
securities transaction tax. Each alpha is run twice, gross and net, so the cost
drag is a column rather than a mystery, and reported against the equal-weight
return of the same universe.

Selection uses a **hysteresis band** (`--exit-mult`, default 2.0): a name is
bought when it enters the top *N* and held until it leaves the top *2N*. A hard
top-*N* cut re-trades a large part of the book every day on near-ties between
names whose scores barely moved, and in Taiwan that noise is paid for twice — in
brokerage and in the 0.3% sell tax. `--exit-mult 1.0` restores the plain cut if
you want to see the difference.

The gap between the two is not a bug, it is the Taiwan market: a close-to-close
reversal signal is realised mostly in the overnight gap, so an account that can
only buy at the next open gives up most of that edge, and the 0.3% sell tax
charges for every attempt.

## What transferred (sweep of 2013-02 to 2023-12, TOP300)

Numbers are regenerated by `python -m alpha_lab.report` into
`alpha_results/REPORT.md`; the conclusions below are the stable part.

**Six of the twenty clear BRAIN's own submission gates on Taiwan data**
(Sharpe >= 1.58, fitness >= 1.0, turnover <= 70%). The best is
`tw_revenue_streak_fade` at 2.63, then the localised flagship at 2.47, the
intraday range reversal at 2.00, revenue tone + quality at 1.98, the faithful
flagship at 1.92 and revenue revision + short crowding at 1.87.

**The price/volume legs travel; the fundamental composites lose about half.**
The pure range-reversal alpha keeps 93% of its US Sharpe. The multi-leg
fundamental composites land near 0.5x -- the US versions rank six quarterly
z-scores across 3000 names with decades of history, where Taiwan offers 300
liquid names and statements only from 2013. `tw_ebit_lowvol_range` (US 3.83)
collapses to 0.40 and `tw_ev_quality_lowvol` (US 2.20) to -0.27: the
low-volatility leg that carries them in the US does not pay in Taipei.

**Three legs run backwards in Taiwan, and the flips survive an honest test.**
`alpha_lab/signs.py` scores each building block on its own, with the sign BRAIN
gives it. Because flipping a sign after seeing the result always "works" --
pick whatever lost and it wins by construction -- the audit never reads a sign
off the full sample. It chooses the sign on 2013-2018 and then scores that
choice on 2019-2023, which the choice never saw:

```
.venv/bin/python run_alpha_backtest.py --sign-audit --steady 0.66
```

| leg | 2013-18 (sign picked here) | 2019-23 (unseen) | verdict |
|---|--:|--:|---|
| `return_streak` | -2.50, 0 of 6 years up | -1.50, flipped **+1.50** | flip holds |
| `vwap_reversal_r1` | -1.31, 0 of 6 up | -0.80, flipped **+0.80** | flip holds |
| `vwap_close_5d` | -1.02, 2 of 6 up | -1.08, flipped **+1.08** | flip holds at `--steady 0.66` |
| `revenue_surprise` | +3.27, 6 of 6 up | **+2.44**, 5 of 5 | keep as written |
| `intraday_range` | +3.95, 6 of 6 up | **+1.47**, 4 of 5 | keep as written |

Taiwan **fades** return streaks instead of continuing them, so lesson #7's
"POSITIVE sign" is a US-only result. The same goes for the close-versus-VWAP
push, which continues here rather than reverting -- and that `r1` leg carries
weight in every composite that passed, so those alphas were passing *despite*
it. Flipping it inside the flagship lifts it from 1.92 to **2.47** Sharpe and
1.19 to 1.61 fitness (`tw_quality_value_localized`); flipping the streak leg
lifts `tw_revenue_streak_reversal` from 1.18 to **2.63** with fitness 2.02
(`tw_revenue_streak_fade`).

Two guards stop the audit rubber-stamping losses. `--steady` is the share of
early years that must agree with the chosen sign, so a leg whose yearly signs
alternate is called weak rather than inverted. `--min-sharpe` is how far from
zero the early Sharpe must be before a sign is read off it at all: without it
`big_holder_chg`, at -0.01 in the early window, was declared a flip purely on
noise. Note also that a leg must be measured as the composites trade it --
`group_rank(leg, industry)` -- not raw: booked raw, the streak leg's inversion
reads as nothing at all, because an integer run-length on its own heavy-tailed
scale is a different object than its industry rank.

**Many fundamental legs faded after 2019.** This matters more than the flips.
Of the legs that work as written, only `revenue_surprise` (3.27 -> 2.44),
`intraday_range` (3.95 -> 1.47), `reversal_3d`, `roa_z` and
`foreign_holding_chg` keep most of their strength. `accruals` falls 1.12 ->
0.12, `days_to_cover` 1.19 -> 0.01, `cfo_to_assets_z` 0.84 -> -0.06,
`cfo_yield` 0.85 -> -0.03, `opex_to_sales_z` 1.09 -> 0.09 and `reversal_1d`
2.62 -> 0.38. The quality and value legs the US composites lean on are the ones
losing ground in Taiwan, which is the likelier reason those composites
transfer at about half strength.

**Lesson #11's recipe is the best-behaved structure here.** One leg from a
single new dataset, two quality z-scores, and 0.5x two decayed reversal legs
gives the best turnover-adjusted result of anything that passes.

**Costs decide the tradable version.** Taiwan's 0.3% securities transaction tax
plus brokerage costs between 2% and 29% a year in the long-only portfolios.
Several alphas beat the universe *gross*; **none beats it risk-adjusted net** --
the best net Sharpe is 0.56 against 0.74 for simply buying the same 300 names.
The reversal edge in particular is realised in the overnight gap, so an account
that can only buy at the next open forfeits most of it and pays the tax for
trying. Note that the factor-level winners and the long-only winners are
different alphas: `tw_revenue_streak_fade` tops the factor table and still
loses 4.6% a year long-only, because its 21.9% cost drag eats a 17.3% gross
return. Read the factor table as "is there signal here" and the long-only table
as "could I trade it alone" -- the way to use these in Taiwan is as an
entry-timing overlay on a slower selection, which is exactly what the 0.5x
reversal weights in the BRAIN originals are doing.

## Reading the results

`alpha_results/factor_metrics.csv` has one row per alpha with `source` (the
BRAIN id) and `source_sharpe` (its US Sharpe) beside the Taiwan numbers.
`alpha_results/yearly_sharpe.json` is the per-year breakdown — the local version
of the IS-ladder check in lesson #1 of the bank.

Caveats worth keeping in mind:

* **The sample ends 2023-12-29.** The finlab token is on the free tier, so
  Taiwan history stops there. Nothing here is an out-of-sample test on 2024-26.
* **Fundamental alphas start 2013**, price-only ones 2007 (2013 by default so
  every alpha shares one window).
* Industry groups come from today's `security_categories`; the point-in-time
  version is VIP-only, so a company that changed category is grouped by where it
  sits now.
* The factor metrics assume a dollar-neutral book. Shorting Taiwan single names
  is capacity-limited and the borrow is not free, so treat the long-short Sharpe
  as a measure of the signal, not of a strategy.
