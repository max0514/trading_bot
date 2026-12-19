# BRAIN alpha bank on Taiwan data

Sample: 2013-02-22 to 2023-12-29  (2661 trading days, finlab free tier ends 2023-12-29)

`sharpe`/`returns`/`turnover`/`fitness` are the dollar-neutral long-short book under BRAIN's own definitions, so they sit next to `US SR`, the Sharpe the same expression scored on US data. `transfer` is TW Sharpe / US Sharpe.

| alpha | from | US SR | TW SR | transfer | ann.ret | turnover | fitness | IC | IC IR | verdict |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|---|
| `tw_revenue_streak_fade` | 88vEn2gX | 2.94 | **2.63** | 0.89 | 12.2% | 21% | 2.02 | +0.0468 | 6.9 | PASS |
| `tw_quality_value_localized` | kqJ3rGaK | 4.03 | **2.47** | 0.61 | 10.6% | 25% | 1.61 | +0.0361 | 6.3 | PASS |
| `tw_intraday_range_reversal` | GrdnZreQ | 2.15 | **2.00** | 0.93 | 7.3% | 27% | 1.05 | +0.0519 | 7.8 | PASS |
| `tw_revenue_quality_reversal` | gJWgxpjJ | 2.36 | **1.98** | 0.84 | 9.0% | 5% | 1.68 | +0.0150 | 2.4 | PASS |
| `tw_quality_value_reversal` | kqJ3rGaK | 4.03 | **1.92** | 0.48 | 9.8% | 26% | 1.19 | +0.0324 | 4.7 | PASS |
| `tw_revision_short_quality` | j2e8Rgej | 3.11 | **1.87** | 0.60 | 6.2% | 14% | 1.23 | +0.0146 | 3.2 | PASS |
| `tw_margin_quality_recipe` | leMaKVa2 | 3.35 | **1.55** | 0.46 | 5.6% | 8% | 1.04 | +0.0169 | 3.3 | FAIL: Sharpe 1.55<1.58 |
| `tw_sales_yield_reversal` | 9qA6Vx5d | 1.74 | **1.32** | 0.76 | 5.7% | 13% | 0.89 | +0.0480 | 6.4 | FAIL: Sharpe 1.32<1.58, fitness 0.89<1.0 |
| `tw_inst_flow_quality` | O0JMblLY | 2.15 | **1.25** | 0.58 | 4.9% | 7% | 0.78 | +0.0071 | 1.3 | FAIL: Sharpe 1.25<1.58, fitness 0.78<1.0 |
| `tw_revenue_streak_reversal` | 88vEn2gX | 2.94 | **1.18** | 0.40 | 4.6% | 17% | 0.61 | -0.0201 | -3.8 | FAIL: Sharpe 1.18<1.58, fitness 0.61<1.0 |
| `tw_vol_gated_reversal` | vRJeVzav | 2.00 | **1.05** | 0.52 | 3.3% | 13% | 0.52 | +0.0220 | 4.3 | FAIL: Sharpe 1.05<1.58, fitness 0.52<1.0 |
| `tw_ownership_smart_money` | KPN1nzzl | 1.61 | **0.81** | 0.50 | 3.1% | 4% | 0.40 | +0.0013 | 0.2 | FAIL: Sharpe 0.81<1.58, fitness 0.40<1.0 |
| `tw_multi_horizon_reversal` | vRJOZRnG | 1.53 | **0.75** | 0.49 | 4.1% | 19% | 0.35 | +0.0574 | 6.4 | FAIL: Sharpe 0.75<1.58, fitness 0.35<1.0 |
| `tw_range_lowvol_momentum` | ZYmpkGK3 | 3.53 | **0.63** | 0.18 | 2.8% | 13% | 0.30 | +0.0430 | 7.0 | FAIL: Sharpe 0.63<1.58, fitness 0.30<1.0 |
| `tw_vwap_continuation` | 9GvQoqe | 1.70 | **0.57** | 0.34 | 3.3% | 2% | 0.29 | +0.0184 | 2.9 | FAIL: Sharpe 0.57<1.58, fitness 0.29<1.0 |
| `tw_ebit_lowvol_range` | rKdo3VNJ | 3.83 | **0.40** | 0.10 | 2.1% | 10% | 0.17 | +0.0491 | 7.3 | FAIL: Sharpe 0.40<1.58, fitness 0.17<1.0 |
| `tw_volume_confirmed_reversal` | A1OG0YmW | 1.52 | **0.14** | 0.09 | 0.6% | 13% | 0.03 | +0.0333 | 4.4 | FAIL: Sharpe 0.14<1.58, fitness 0.03<1.0 |
| `tw_cfo_margin_value` | 6XjKvA9P | 2.05 | **-0.15** | -0.07 | -0.5% | 3% | -0.03 | +0.0142 | 2.6 | FAIL: Sharpe -0.15<1.58, fitness -0.03<1.0 |
| `tw_ev_quality_lowvol` | LL5OlQra | 2.20 | **-0.27** | -0.12 | -1.6% | 12% | -0.10 | +0.0252 | 3.1 | FAIL: Sharpe -0.27<1.58, fitness -0.10<1.0 |
| `tw_vwap_reversal` | 9GvQoqe | 1.70 | **-0.57** | -0.34 | -3.3% | 2% | -0.29 | -0.0184 | -2.9 | FAIL: Sharpe -0.57<1.58, fitness -0.29<1.0 |

## Long-only, as a Taiwan account would trade it

Top 30 names, equal weight, bought at the next open, 0.1425%/3 brokerage + 0.3% transaction tax, holding a name until it leaves the top 60.

| alpha | gross | net | cost drag | excess vs mkt | net Sharpe | max DD | names/day |
|---|--:|--:|--:|--:|--:|--:|--:|
| **buy the universe, no signal** | 13.5% | 13.5% | 0.0% | - | **0.74** | -31.7% | 0 |
| `tw_revenue_streak_reversal` | 20.7% | 1.5% | 19.2% | +7.2% | 0.10 | -59.0% | 6 |
| `tw_quality_value_localized` | 18.5% | -4.9% | 23.4% | +5.0% | -0.21 | -56.0% | 7 |
| `tw_quality_value_reversal` | 17.7% | -4.8% | 22.4% | +4.2% | -0.16 | -61.4% | 6 |
| `tw_revenue_quality_reversal` | 17.5% | 13.3% | 4.2% | +4.0% | 0.56 | -42.1% | 1 |
| `tw_revenue_streak_fade` | 17.3% | -4.6% | 21.9% | +3.8% | -0.17 | -64.4% | 7 |
| `tw_multi_horizon_reversal` | 16.6% | -3.4% | 20.0% | +3.1% | -0.12 | -64.7% | 6 |
| `tw_revision_short_quality` | 15.1% | 2.2% | 12.8% | +1.6% | 0.12 | -45.2% | 4 |
| `tw_vwap_continuation` | 13.5% | 11.3% | 2.1% | -0.1% | 0.55 | -34.2% | 0 |
| `tw_margin_quality_recipe` | 13.3% | 5.3% | 8.0% | -0.2% | 0.26 | -44.0% | 2 |
| `tw_sales_yield_reversal` | 13.0% | 5.1% | 7.9% | -0.5% | 0.26 | -39.6% | 2 |
| `tw_ownership_smart_money` | 12.6% | 7.8% | 4.8% | -0.9% | 0.38 | -37.8% | 1 |
| `tw_vol_gated_reversal` | 12.1% | -0.1% | 12.2% | -1.4% | 0.00 | -48.0% | 4 |
| `tw_volume_confirmed_reversal` | 10.9% | -2.7% | 13.6% | -2.6% | -0.13 | -62.7% | 4 |
| `tw_inst_flow_quality` | 10.8% | 3.6% | 7.2% | -2.7% | 0.19 | -47.5% | 2 |
| `tw_range_lowvol_momentum` | 9.9% | -2.9% | 12.8% | -3.6% | -0.15 | -56.7% | 3 |
| `tw_ev_quality_lowvol` | 7.4% | -0.2% | 7.6% | -6.1% | -0.02 | -50.5% | 2 |
| `tw_vwap_reversal` | 6.0% | 3.9% | 2.1% | -7.5% | 0.20 | -52.2% | 0 |
| `tw_intraday_range_reversal` | 5.6% | -23.3% | 28.9% | -7.9% | -1.24 | -95.6% | 8 |
| `tw_cfo_margin_value` | 4.3% | 0.0% | 4.3% | -9.2% | -0.01 | -43.4% | 1 |
| `tw_ebit_lowvol_range` | 3.8% | -4.2% | 8.1% | -9.7% | -0.25 | -59.2% | 2 |

## Sharpe by year (the local IS-ladder check)

| alpha | 2013 | 2014 | 2015 | 2016 | 2017 | 2018 | 2019 | 2020 | 2021 | 2022 | 2023 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `tw_revenue_streak_fade` | 4.29 | 2.57 | 3.98 | 3.15 | 4.39 | 1.73 | 4.40 | 1.84 | 2.63 | 2.22 | 0.27 |
| `tw_quality_value_localized` | - | 4.77 | 4.66 | 2.34 | 2.03 | 2.93 | 2.80 | 1.38 | 2.39 | 3.00 | 0.92 |
| `tw_intraday_range_reversal` | 2.10 | 0.86 | 4.18 | 4.07 | 3.01 | 2.07 | 5.09 | -0.15 | 0.39 | 3.22 | 0.19 |
| `tw_revenue_quality_reversal` | - | 4.48 | 3.48 | 0.65 | 3.13 | 0.82 | 2.09 | 2.29 | 3.04 | 1.41 | 0.77 |
| `tw_quality_value_reversal` | - | 4.14 | 3.92 | 1.59 | 2.43 | 1.61 | 2.35 | 1.15 | 2.41 | 2.05 | 0.10 |
| `tw_revision_short_quality` | - | 4.32 | 5.20 | 2.68 | 1.16 | 1.30 | 1.54 | 0.02 | 1.45 | 1.48 | 1.30 |
| `tw_margin_quality_recipe` | - | 5.21 | 3.73 | 0.72 | 1.71 | 0.14 | 1.78 | 0.79 | 1.97 | 1.62 | 1.02 |
| `tw_sales_yield_reversal` | - | 1.76 | 1.24 | 3.30 | 0.79 | 1.33 | 0.80 | -0.24 | 0.94 | 2.83 | 1.39 |
| `tw_inst_flow_quality` | - | 1.09 | 2.59 | 0.76 | 2.58 | 1.09 | 0.32 | 1.84 | 1.56 | 0.47 | -0.56 |
| `tw_revenue_streak_reversal` | 1.96 | -0.02 | 0.92 | 0.13 | 2.44 | -0.66 | 1.12 | 2.16 | 2.19 | 1.54 | 0.77 |
| `tw_vol_gated_reversal` | 3.51 | 2.93 | 2.56 | 1.50 | 1.16 | 2.30 | 0.90 | -2.54 | 0.37 | 1.19 | -0.37 |
| `tw_ownership_smart_money` | - | - | - | -4.83 | 0.58 | 0.95 | -0.86 | 3.08 | 1.35 | -0.19 | 0.76 |
| `tw_multi_horizon_reversal` | 0.30 | 1.78 | 1.27 | 2.14 | -0.34 | 1.19 | 2.25 | -0.87 | 0.11 | 1.92 | -0.14 |
| `tw_range_lowvol_momentum` | - | 2.62 | 2.72 | 2.42 | -0.38 | 0.93 | 0.45 | -2.90 | -0.81 | 2.99 | 0.36 |
| `tw_vwap_continuation` | 0.87 | 1.26 | -0.71 | -0.26 | -0.53 | 1.30 | 0.53 | -0.13 | -0.20 | 1.98 | 2.39 |
| `tw_ebit_lowvol_range` | - | 3.96 | 1.04 | 0.76 | -0.94 | 0.45 | 0.34 | -1.42 | 0.17 | 2.35 | -0.41 |
| `tw_volume_confirmed_reversal` | -0.92 | 1.55 | 0.09 | 1.34 | -1.29 | 0.53 | 0.52 | -1.59 | -0.29 | 2.04 | -0.10 |
| `tw_cfo_margin_value` | - | 1.97 | 2.04 | 0.38 | -0.95 | 0.54 | 0.53 | -2.30 | -1.41 | 0.58 | -0.70 |
| `tw_ev_quality_lowvol` | - | 4.34 | -0.40 | 0.12 | -1.36 | -0.11 | 0.38 | -1.86 | -0.60 | 1.39 | -0.70 |
| `tw_vwap_reversal` | -0.87 | -1.26 | 0.71 | 0.26 | 0.53 | -1.30 | -0.53 | 0.13 | 0.20 | -1.98 | -2.39 |

## Substitutions

* **`tw_revenue_streak_fade`** (from 88vEn2gX) -- tw_revenue_streak_reversal with the streak leg negated. Taiwan fades return streaks instead of continuing them: the leg alone scores Sharpe -1.55 (IC -0.0506) on BRAIN's positive sign and +1.48 (IC +0.0504) flipped, negative in 10 of 11 years as written. Lesson #7's 'POSITIVE sign' is a US-only result.
* **`tw_quality_value_localized`** (from kqJ3rGaK) -- tw_quality_value_reversal with r1 = -(close/vwap-1)*vs negated. That leg scores Sharpe -0.54 (IC -0.0089) standalone on Taiwan data, negative in 7 of 11 years, yet it carries weight in every composite that passed -- so this tests whether those alphas pass despite it. Beyond the two legs asked about; kept separate so the faithful transcription stays intact.
* **`tw_intraday_range_reversal`** (from GrdnZreQ) -- Exact transcription; OHLCV only, no substitution.
* **`tw_revenue_quality_reversal`** (from gJWgxpjJ) -- Same substitution as tw_revenue_streak_reversal; this is lesson #11's recipe: 1 new-dataset leg + 2 quality legs + 0.5x two reversal legs.
* **`tw_quality_value_reversal`** (from kqJ3rGaK) -- fnd7 quarterly fields -> 財務報表: 營業毛利率, 營業費用率, TTM 每股盈餘, TTM 營業現金流, 應計項目, ROA. Same six legs, same two reversal legs.
* **`tw_revision_short_quality`** (from j2e8Rgej) -- star_new_eps_smart_estimate_fy1 -> 月營收 YoY z-score (Taiwan has no broad estimate feed; the monthly revenue print is what moves local numbers); short_interest_predicted_change -> Δ券資比; rsk59_daystocover10day -> (融券+借券賣出餘額)/20日均量. Signs kept.
* **`tw_margin_quality_recipe`** (from leMaKVa2) -- Lesson #11 recipe applied to Taiwan margin data: two legs from one new dataset (融資融券) -- Δ券資比 and days-to-cover -- plus the two quality z-scores and the two decayed reversal legs.
* **`tw_sales_yield_reversal`** (from 9qA6Vx5d) -- Exact transcription (sales/cap - returns).
* **`tw_inst_flow_quality`** (from O0JMblLY) -- customer_vol_imbalance / customer_trade_imbalance -> 三大法人買賣超: leg a = (外資+投信)淨買超/成交量, leg b = 投信淨買超/成交量. Both are informed-flow imbalance, 20-day mean, exactly as in the original.
* **`tw_revenue_streak_reversal`** (from 88vEn2gX) -- earningscall_sentiment -> 月營收 YoY z-score (no Taiwan call-sentiment feed; monthly revenue is the local soft-news flow). consecutive_return_streak_length reimplemented exactly.
* **`tw_vol_gated_reversal`** (from vRJeVzav) -- Exact transcription, including trade_when on the 126d vol rank.
* **`tw_ownership_smart_money`** (from KPN1nzzl) -- hedge_fund_ownership_percent -> 全體外資及陸資持股比率 (63d change). The IV-skew leg has no free Taiwan per-stock option data, so it is replaced by the change in 大於一千張大戶持股比率 (集保): the local 'who is accumulating' signal. Structure (rank product, group neutralize, 30d decay, signed_power 2.75, large-cap gate) is kept.
* **`tw_multi_horizon_reversal`** (from vRJOZRnG) -- Exact transcription of MHR-V (1d + 5d + 3d reversal).
* **`tw_range_lowvol_momentum`** (from ZYmpkGK3) -- mdl262_ebit_ttm_predict -> realised TTM 營業利益 (no Taiwan estimate feed); sales_estimate_average_annual -> TTM 月營收, which is the local forward-looking sales print.
* **`tw_vwap_continuation`** (from 9GvQoqe) -- Same expression as tw_vwap_reversal with the sign reversed. The BRAIN original is long a weak close (close below vwap); on Taiwan data that loses, so this is long a strong close -- continuation rather than reversal. Flipping after seeing the result is an in-sample decision, so judge it on the yearly table, not the total.
* **`tw_ebit_lowvol_range`** (from rKdo3VNJ) -- fnd23_ebit -> 營業利益 TTM; fnd23_ve -> 市值+負債總額-現金; fnd23_ofc -> 營業活動現金流 TTM.
* **`tw_volume_confirmed_reversal`** (from A1OG0YmW) -- Exact transcription.
* **`tw_cfo_margin_value`** (from 6XjKvA9P) -- fnd6_newa2_oancf -> 營業活動現金流 TTM; sale -> 營業收入淨額 TTM.
* **`tw_ev_quality_lowvol`** (from LL5OlQra) -- Earnings-before-items -> 營業利益 TTM; EV as above; qdpxt -> 折舊.
* **`tw_vwap_reversal`** (from 9GvQoqe) -- Exact transcription. vwap = 成交金額 / 成交股數.

## Families with no Taiwan equivalent

* `options_iv` -- no free per-stock implied-vol surface for Taiwan single names
* `options_flow` -- tw_option_* covers index options only, not per-stock flow
* `call_sentiment` -- no Taiwan earnings-call transcript sentiment feed
* `hiring` -- no Taiwan job-postings panel
* `ml_predictions` -- vendor return-prediction models (model262/multifactor) are US only
* `insiders` -- director_supervisor_shareholding_detail and major_shareholders_10pct are VIP-only
* `risk_model` -- risk59 factor exposures have no finlab equivalent
* `ma_likelihood` -- acquisition_model is US only

Generated by `python -m alpha_lab.report` from `alpha_results/*.csv`.
