"""Taiwan translations of the BRAIN alpha bank in /Users/max/Desktop/Alpha_Factory_db.

Each entry keeps the structure of the original Fast Expression and records the
BRAIN id it came from, so a result here can be compared with the US metrics in
``alpha_db.json``.  Where a US dataset has no Taiwan equivalent on the finlab
free tier, the substitution is named in ``note`` -- those alphas test the *idea*,
not the same data.

Signs follow BRAIN: a positive score means "go long".
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

import numpy as np
import pandas as pd

from .fields import Fields
from .ops import (
    group_neutralize, group_rank, if_else, rank, scale, signed_power,
    trade_when, ts_decay_linear, ts_delay, ts_delta, ts_mean, ts_rank,
    ts_std_dev, ts_sum, ts_zscore,
)


@dataclass
class AlphaSpec:
    """One translated alpha plus the BRAIN simulation settings it was run with."""

    key: str
    fn: Callable[[Fields], pd.DataFrame]
    source: str                      # BRAIN alpha id
    source_sharpe: float             # its US Sharpe, for reference
    families: list[str]
    decay: int = 0
    neut: str = "market"             # BRAIN Neutralization
    trunc: float = 0.05
    top: int | None = 300            # Taiwan liquidity universe
    note: str = ""
    title: str = ""


REGISTRY: dict[str, AlphaSpec] = {}


def alpha(source: str, source_sharpe: float, families: list[str], *,
          decay: int = 0, neut: str = "market", trunc: float = 0.05,
          top: int | None = 300, note: str = "", title: str = ""):
    """Register a translated alpha under the name of the function."""

    def deco(fn: Callable[[Fields], pd.DataFrame]) -> Callable[[Fields], pd.DataFrame]:
        REGISTRY[fn.__name__] = AlphaSpec(
            key=fn.__name__, fn=fn, source=source, source_sharpe=source_sharpe,
            families=families, decay=decay, neut=neut, trunc=trunc, top=top,
            note=note, title=title or fn.__name__,
        )
        return fn

    return deco


# ---------------------------------------------------------------------------
# shared legs -- these appear in nearly every BRAIN alpha in the bank
# ---------------------------------------------------------------------------
def intraday_range(f: Fields) -> pd.DataFrame:
    """h = (high + low - 2*close)/(high - low) * rank(volume/adv20).

    Positive when the close sits at the bottom of the day's range on heavy
    volume: the range-reversal leg lesson #2 calls the strongest 2022-23 leg.
    """
    rng = (f.high - f.low).replace(0.0, np.nan)
    return (f.high + f.low - 2 * f.close) / rng * rank(f.vs)


def vwap_reversal(f: Fields) -> pd.DataFrame:
    """r1 = -(close/vwap - 1) * volume/adv20: fade the intraday push."""
    return -(f.close / f.vwap - 1) * f.vs


# ---------------------------------------------------------------------------
# 1. pure price/volume alphas -- transcribed field for field
# ---------------------------------------------------------------------------
@alpha("GrdnZreQ", 2.15, ["reversal_intraday_range"], decay=6, neut="industry",
       title="Intraday range reversal",
       note="Exact transcription; OHLCV only, no substitution.")
def tw_intraday_range_reversal(f: Fields) -> pd.DataFrame:
    return intraday_range(f)


@alpha("9GvQoqe", 1.70, ["reversal_vwap"], decay=4, neut="industry", trunc=0.08,
       title="VWAP-to-close reversal (5d)",
       note="Exact transcription. vwap = 成交金額 / 成交股數.")
def tw_vwap_reversal(f: Fields) -> pd.DataFrame:
    return ts_sum(f.vwap / f.close, 5)


@alpha("9GvQoqe", 1.70, ["reversal_vwap"], decay=4, neut="industry", trunc=0.08,
       title="VWAP-to-close continuation (5d, sign flipped)",
       note="Same expression as tw_vwap_reversal with the sign reversed. The "
            "BRAIN original is long a weak close (close below vwap); on Taiwan "
            "data that loses, so this is long a strong close -- continuation "
            "rather than reversal. Flipping after seeing the result is an "
            "in-sample decision, so judge it on the yearly table, not the total.")
def tw_vwap_continuation(f: Fields) -> pd.DataFrame:
    return -ts_sum(f.vwap / f.close, 5)


@alpha("vRJOZRnG", 1.53, ["reversal_short"], decay=10, neut="industry",
       trunc=0.08, title="Multi-horizon reversal with volume confirmation",
       note="Exact transcription of MHR-V (1d + 5d + 3d reversal).")
def tw_multi_horizon_reversal(f: Fields) -> pd.DataFrame:
    return (-rank(f.returns)
            + rank(-ts_delta(f.close, 5)) * rank(f.vs)
            + rank(-ts_mean(f.returns, 3)))


@alpha("A1OG0YmW", 1.52, ["reversal_short"], decay=15, neut="industry",
       title="5-day reversal x relative volume",
       note="Exact transcription.")
def tw_volume_confirmed_reversal(f: Fields) -> pd.DataFrame:
    return rank(-ts_delta(f.close, 5)) * rank(f.vs)


@alpha("vRJeVzav", 2.00, ["low_volatility", "reversal_short"], decay=5,
       neut="industry", title="Vol-gated reversal blend",
       note="Exact transcription, including trade_when on the 126d vol rank.")
def tw_vol_gated_reversal(f: Fields) -> pd.DataFrame:
    volatility = ts_std_dev(f.returns, 60)
    when = ts_rank(volatility, 126) > 0.55
    prev = ts_delay(f.close, 2)
    mr = -rank((f.close - prev) / prev / ts_std_dev(f.returns, 20))
    vol_signal = rank(f.vs)
    return trade_when(when, 0.6 * mr + 0.4 * vol_signal, -1)


# ---------------------------------------------------------------------------
# 2. quality + value + reversal -- fundamental7 -> Taiwan statements
# ---------------------------------------------------------------------------
@alpha("kqJ3rGaK", 4.03, ["fund_quality", "fund_value", "reversal_short",
                          "reversal_vwap"], decay=1, neut="market",
       title="Quality+value 6-leg + reversal (flagship)",
       note="fnd7 quarterly fields -> 財務報表: 營業毛利率, 營業費用率, TTM 每股盈餘, "
            "TTM 營業現金流, 應計項目, ROA. Same six legs, same two reversal legs.")
def tw_quality_value_reversal(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ta = f.get("assets")
    a = group_rank(ts_zscore(f.gross_margin, 252), ind)
    b = group_rank(-ts_zscore(f.opex_to_sales, 252), ind)
    c = group_rank(ts_rank(f.ttm("eps") / f.close, 21), ind)
    d = group_rank(ts_rank(f.ttm("cfo") / f.cap, 21), ind)
    e = group_rank(ts_zscore((f.ttm("cfo") - f.ttm("net_income")) / ta, 252), ind)
    g = group_rank(ts_zscore(f.ttm("net_income") / ta, 252), ind)
    r1 = group_rank(vwap_reversal(f), ind)
    r2 = group_rank(-ts_delta(f.close, 3) * f.vs, ind)
    return a + b + c + d + e + g + r1 + r2


@alpha("kqJ3rGaK", 4.03, ["fund_quality", "fund_value", "reversal_short",
                          "reversal_vwap"], decay=1, neut="market",
       title="Quality+value 6-leg, vwap leg flipped for Taiwan",
       note="tw_quality_value_reversal with r1 = -(close/vwap-1)*vs negated. "
            "That leg scores Sharpe -0.54 (IC -0.0089) standalone on Taiwan "
            "data, negative in 7 of 11 years, yet it carries weight in every "
            "composite that passed -- so this tests whether those alphas pass "
            "despite it. Beyond the two legs asked about; kept separate so the "
            "faithful transcription stays intact.")
def tw_quality_value_localized(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ta = f.get("assets")
    a = group_rank(ts_zscore(f.gross_margin, 252), ind)
    b = group_rank(-ts_zscore(f.opex_to_sales, 252), ind)
    c = group_rank(ts_rank(f.ttm("eps") / f.close, 21), ind)
    d = group_rank(ts_rank(f.ttm("cfo") / f.cap, 21), ind)
    e = group_rank(ts_zscore((f.ttm("cfo") - f.ttm("net_income")) / ta, 252), ind)
    g = group_rank(ts_zscore(f.ttm("net_income") / ta, 252), ind)
    r1 = group_rank(-vwap_reversal(f), ind)      # flipped for Taiwan
    r2 = group_rank(-ts_delta(f.close, 3) * f.vs, ind)
    return a + b + c + d + e + g + r1 + r2


@alpha("rKdo3VNJ", 3.83, ["fund_value", "low_volatility",
                          "reversal_intraday_range"], decay=6, neut="industry",
       title="EBIT yield + low vol + range reversal",
       note="fnd23_ebit -> 營業利益 TTM; fnd23_ve -> 市值+負債總額-現金; "
            "fnd23_ofc -> 營業活動現金流 TTM.")
def tw_ebit_lowvol_range(f: Fields) -> pd.DataFrame:
    ind = f.industry
    h = rank(intraday_range(f))
    a = group_rank(ts_rank(f.ttm("op_income") / f.enterprise_value, 126), ind)
    b = group_rank(-ts_std_dev(f.returns, 126), ind)
    c = group_rank(ts_rank(f.ttm("cfo") / f.cap, 126), ind)
    return h + a + b + c


@alpha("ZYmpkGK3", 3.53, ["analyst_estimates", "low_volatility", "momentum",
                          "reversal_intraday_range"], decay=8, neut="industry",
       top=150, title="Range reversal + low vol + 12-1 momentum + yields",
       note="mdl262_ebit_ttm_predict -> realised TTM 營業利益 (no Taiwan estimate "
            "feed); sales_estimate_average_annual -> TTM 月營收, which is the "
            "local forward-looking sales print.")
def tw_range_lowvol_momentum(f: Fields) -> pd.DataFrame:
    ind = f.industry
    h = rank(ts_mean(intraday_range(f), 3))
    b = group_rank(-ts_std_dev(f.returns, 126), ind)
    m = group_rank(ts_sum(f.returns, 250) - ts_sum(f.returns, 20), ind)
    e = group_rank(f.ttm("op_income") / f.cap, ind)
    s = group_rank(f.revenue_ttm / f.cap, ind)
    return 3 * h + b + m + e + s


@alpha("LL5OlQra", 2.20, ["fund_quality", "fund_value", "low_volatility"],
       decay=1, neut="industry", title="EBIT/EV + depreciation + sales/EV + low vol",
       note="Earnings-before-items -> 營業利益 TTM; EV as above; "
            "qdpxt -> 折舊.")
def tw_ev_quality_lowvol(f: Fields) -> pd.DataFrame:
    ind = f.industry
    evx = f.enterprise_value
    a = group_rank(ts_rank(f.ttm("op_income") / evx, 126), ind)
    b = group_rank(ts_zscore(f.ttm("depreciation") / f.get("assets"), 252), ind)
    c = group_rank(ts_rank(f.ttm("sales") / evx, 126), ind)
    d = group_rank(-ts_std_dev(f.returns, 126), ind)
    return a + b + c + d


@alpha("6XjKvA9P", 2.05, ["fund_value"], decay=10, neut="industry",
       title="Cash-flow margin + CFO yield",
       note="fnd6_newa2_oancf -> 營業活動現金流 TTM; sale -> 營業收入淨額 TTM.")
def tw_cfo_margin_value(f: Fields) -> pd.DataFrame:
    cfo = f.ttm("cfo")
    return rank(cfo / f.ttm("sales")) + 0.5 * ts_rank(cfo / f.cap, 63)


@alpha("9qA6Vx5d", 1.74, ["fund_value", "reversal_short"], decay=10,
       neut="industry", title="Sales yield minus 1-day return",
       note="Exact transcription (sales/cap - returns).")
def tw_sales_yield_reversal(f: Fields) -> pd.DataFrame:
    return rank(f.ttm("sales") / f.cap) - rank(f.returns)


# ---------------------------------------------------------------------------
# 3. Taiwan-native substitutes for US-only datasets
# ---------------------------------------------------------------------------
@alpha("j2e8Rgej", 3.11, ["analyst_estimates", "short_interest", "fund_quality",
                          "reversal_short", "reversal_vwap"], decay=1,
       neut="market", title="Revenue revision + short crowding + quality + reversal",
       note="star_new_eps_smart_estimate_fy1 -> 月營收 YoY z-score (Taiwan has no "
            "broad estimate feed; the monthly revenue print is what moves local "
            "numbers); short_interest_predicted_change -> Δ券資比; "
            "rsk59_daystocover10day -> (融券+借券賣出餘額)/20日均量. Signs kept.")
def tw_revision_short_quality(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ta = f.get("assets")
    # the original divides the estimate revision by price to make it a yield;
    # revenue_surprise is already a z-score, so the division is dropped
    rv = group_rank(-ts_rank(ts_delta(f.revenue_surprise, 21), 63), ind)
    si = group_rank(-ts_rank(ts_decay_linear(ts_delta(f.short_ratio, 5), 5), 63), ind)
    dtc = group_rank(-ts_rank(f.days_to_cover, 63), ind)
    cfo = group_rank(f.ttm("cfo") / ta, ind)
    acc = group_rank(-(f.ttm("net_income") - f.ttm("cfo")) / ta, ind)
    r1 = group_rank(vwap_reversal(f), ind)
    r3 = group_rank(-f.returns, ind)
    return (rv + si + dtc + cfo + acc
            + ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(r3, 3))


@alpha("O0JMblLY", 2.15, ["options_flow", "fund_quality",
                          "reversal_intraday_range", "reversal_vwap"], decay=3,
       neut="market", title="Institutional flow imbalance + quality + reversal",
       note="customer_vol_imbalance / customer_trade_imbalance -> 三大法人買賣超: "
            "leg a = (外資+投信)淨買超/成交量, leg b = 投信淨買超/成交量. Both are "
            "informed-flow imbalance, 20-day mean, exactly as in the original.")
def tw_inst_flow_quality(f: Fields) -> pd.DataFrame:
    ind = f.industry
    a = group_rank(ts_mean(f.inst_imbalance, 20), ind)
    trust = f.get("trust_net") / f.volume.replace(0.0, np.nan)
    b = group_rank(ts_mean(trust, 20), ind)
    q1 = group_rank(ts_zscore(f.gross_margin, 252), ind)
    q2 = group_rank(ts_zscore(f.ttm("cfo") / f.get("assets"), 252), ind)
    r1 = group_rank(vwap_reversal(f), ind)
    h = group_rank(intraday_range(f), ind)
    return a + b + q1 + q2 + 0.5 * ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(h, 3)


@alpha("88vEn2gX", 2.94, ["call_sentiment", "behavioral",
                          "reversal_intraday_range", "reversal_vwap"], decay=4,
       neut="market", title="Revenue tone + return streak + reversal",
       note="earningscall_sentiment -> 月營收 YoY z-score (no Taiwan call-sentiment "
            "feed; monthly revenue is the local soft-news flow). "
            "consecutive_return_streak_length reimplemented exactly.")
def tw_revenue_streak_reversal(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ec = group_rank(f.revenue_surprise, ind)
    stk = group_rank(f.return_streak, ind)
    r1 = group_rank(vwap_reversal(f), ind)
    h = group_rank(intraday_range(f), ind)
    return ec + stk + 0.5 * ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(h, 3)


@alpha("88vEn2gX", 2.94, ["call_sentiment", "behavioral",
                          "reversal_intraday_range", "reversal_vwap"], decay=4,
       neut="market", title="Revenue tone + streak FADED + reversal",
       note="tw_revenue_streak_reversal with the streak leg negated. Taiwan "
            "fades return streaks instead of continuing them: the leg alone "
            "scores Sharpe -1.55 (IC -0.0506) on BRAIN's positive sign and "
            "+1.48 (IC +0.0504) flipped, negative in 10 of 11 years as written. "
            "Lesson #7's 'POSITIVE sign' is a US-only result.")
def tw_revenue_streak_fade(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ec = group_rank(f.revenue_surprise, ind)
    stk = group_rank(-f.return_streak, ind)
    r1 = group_rank(vwap_reversal(f), ind)
    h = group_rank(intraday_range(f), ind)
    return ec + stk + 0.5 * ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(h, 3)


@alpha("gJWgxpjJ", 2.36, ["call_sentiment", "fund_quality",
                          "reversal_intraday_range", "reversal_vwap"], decay=4,
       neut="market", title="Revenue tone + gross margin + CFO/TA + reversal",
       note="Same substitution as tw_revenue_streak_reversal; this is lesson #11's "
            "recipe: 1 new-dataset leg + 2 quality legs + 0.5x two reversal legs.")
def tw_revenue_quality_reversal(f: Fields) -> pd.DataFrame:
    ind = f.industry
    ec = group_rank(f.revenue_surprise, ind)
    q1 = group_rank(ts_zscore(f.gross_margin, 252), ind)
    q2 = group_rank(ts_zscore(f.ttm("cfo") / f.get("assets"), 252), ind)
    r1 = group_rank(vwap_reversal(f), ind)
    h = group_rank(intraday_range(f), ind)
    return ec + q1 + q2 + 0.5 * ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(h, 3)


@alpha("KPN1nzzl", 1.61, ["ownership_hf", "options_iv"], decay=0,
       neut="industry", title="Smart-money ownership change",
       note="hedge_fund_ownership_percent -> 全體外資及陸資持股比率 (63d change). "
            "The IV-skew leg has no free Taiwan per-stock option data, so it is "
            "replaced by the change in 大於一千張大戶持股比率 (集保): the local "
            "'who is accumulating' signal. Structure (rank product, group "
            "neutralize, 30d decay, signed_power 2.75, large-cap gate) is kept.")
def tw_ownership_smart_money(f: Fields) -> pd.DataFrame:
    big = rank(ts_delta(f.get("big_holder_pct"), 20))
    frn = rank(ts_delta(f.get("foreign_hold_pct"), 63))
    x = ts_decay_linear(group_neutralize(rank(big * frn), f.industry), 30)
    y = signed_power(x, 2.75)
    return if_else(rank(f.cap) > 0.4, y, 0.0)


@alpha("leMaKVa2", 3.35, ["short_interest", "fund_quality", "reversal_vwap"],
       decay=4, neut="market", title="Short-crowding release + quality + reversal",
       note="Lesson #11 recipe applied to Taiwan margin data: two legs from one "
            "new dataset (融資融券) -- Δ券資比 and days-to-cover -- plus the two "
            "quality z-scores and the two decayed reversal legs.")
def tw_margin_quality_recipe(f: Fields) -> pd.DataFrame:
    ind = f.industry
    s1 = group_rank(-ts_rank(f.short_ratio, 63), ind)
    s2 = group_rank(-ts_rank(f.days_to_cover, 63), ind)
    q1 = group_rank(ts_zscore(f.gross_margin, 252), ind)
    q2 = group_rank(ts_zscore(f.ttm("cfo") / f.get("assets"), 252), ind)
    r1 = group_rank(vwap_reversal(f), ind)
    h = group_rank(intraday_range(f), ind)
    return s1 + s2 + q1 + q2 + 0.5 * ts_decay_linear(r1, 3) + 0.5 * ts_decay_linear(h, 3)


# ---------------------------------------------------------------------------
# families that could not be translated, kept here so the gap is explicit
# ---------------------------------------------------------------------------
UNTRANSLATED = {
    "options_iv": "no free per-stock implied-vol surface for Taiwan single names",
    "options_flow": "tw_option_* covers index options only, not per-stock flow",
    "call_sentiment": "no Taiwan earnings-call transcript sentiment feed",
    "hiring": "no Taiwan job-postings panel",
    "ml_predictions": "vendor return-prediction models (model262/multifactor) are US only",
    "insiders": "director_supervisor_shareholding_detail and major_shareholders_10pct are VIP-only",
    "risk_model": "risk59 factor exposures have no finlab equivalent",
    "ma_likelihood": "acquisition_model is US only",
}


def get(key: str) -> AlphaSpec:
    return REGISTRY[key]


def keys() -> list[str]:
    return list(REGISTRY)
