"""`etl` derived Dataset: adjusted prices, market value and 集保 holding thresholds.

No Official Source — computed locally from other materialized Datasets.

**etl:adj_close / adj_open / adj_high / adj_low** come from `price` and the six
Corporate Action ratio Fields. FinLab's adjusted prices are 向後調整 (back-adjusted):
quotes on and after the latest event are the raw quotes, and every earlier
quote is scaled by the product of the ratios of all events after it, so the
series is continuous across ex-dates, capital reductions, and par-value changes:

    adj[t] = raw[t] × ∏ R[d]   over event dates d > t
    R[d]   = ∏ (reference price ÷ pre-event close) of that day's events

Implemented as a reversed cumulative product over the union of price and
event dates, aligned back onto the price index. A Corporate Action table that
is not materialized yet contributes no events — the platform stays usable
while event tables backfill — but a missing `price` frame is a DeriveError
(the run is Quarantined and the last good adj_* frames keep being served).

**etl:market_value** is the close × 發行股數 of `foreign_investors_shareholding`,
in 元. 發行股數 is what the exchange itself reports for that day, so a capital
change moves it on the day it takes effect; a day without a report carries the
last known count forward.

**etl:inventory:*** adds up `inventory`'s 持股分級 on either side of a threshold:
大於X張 is every level above it, 小於X張 every level below it, odd lots
included, so the two always cover all holders. These frames are weekly, dated
by 資料日期.

Both groups are skipped while their input is not materialized, like an absent
Corporate Action table.

Coverage is partial: the Catalog's other etl:* keys (the disposal/notice
filters, …) belong to later tickets.
"""
from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd

from twlab.datasets import inventory
from twlab.errors import DatasetNotMaterializedError, DeriveError
from twlab.spec import Cadence, DatasetSpec
from twlab.store.parquet import ParquetStore

ADJUSTED_FIELDS = ("adj_close", "adj_open", "adj_high", "adj_low")
MARKET_VALUE = "market_value"

# Threshold -> the lowest 持股分級 above it. 一張 has no 小於 side in the
# Catalog: below one 張 is 零股, which has Fields of its own.
THRESHOLDS = {
    "一張": 2, "五張": 3, "十張": 4, "十五張": 5, "二十張": 6, "三十張": 7, "四十張": 8,
    "五十張": 9, "一百張": 10, "二百張": 11, "四百張": 12, "六百張": 13, "八百張": 14, "一千張": 15,
}
# Suffix of the Field -> the `inventory` column it adds up.
MEASURES = {"股數": "持有股數", "人數": "人數", "佔比": "占集保庫存數比例"}
# Group of holders -> the 持股分級 it covers.
HOLDER_GROUPS: dict[str, range] = {
    "零股": range(1, 2),
    **{f"大於{name}": range(first, inventory.ADJUSTMENT_LEVEL) for name, first in THRESHOLDS.items()},
    **{f"小於{name}": range(1, first) for name, first in THRESHOLDS.items() if name != "一張"},
}
ALL_HOLDERS = "inventory:全部人數"
INVENTORY_FIELDS = (
    *(f"inventory:{group}{suffix}" for group in HOLDER_GROUPS for suffix in MEASURES),
    ALL_HOLDERS,
)

FIELDS = (*ADJUSTED_FIELDS, MARKET_VALUE, *INVENTORY_FIELDS)
PRICE_SOURCE = {
    "adj_close": "收盤價", "adj_open": "開盤價", "adj_high": "最高價", "adj_low": "最低價",
}
# (Dataset, ratio Field) — each ratio is reference price ÷ pre-event close.
RATIO_SOURCES = (
    ("dividend_tse", "twse_divide_ratio"),
    ("dividend_otc", "otc_divide_ratio"),
    ("capital_reduction_tse", "twse_cap_divide_ratio"),
    ("capital_reduction_otc", "otc_cap_divide_ratio"),
    ("par_value_change_tse", "twse_par_value_change_divide_ratio"),
    ("par_value_change_otc", "otc_par_value_change_divide_ratio"),
)


def _empty_ratio() -> pd.DataFrame:
    return pd.DataFrame(index=pd.DatetimeIndex([], name="date"))


def combined_ratio(store: ParquetStore) -> pd.DataFrame:
    """One ratio frame R over every materialized Corporate Action table:
    index = event dates, columns = Stock IDs, the product where several
    events share a date and 1.0 elsewhere. Unmaterialized tables are skipped."""
    frames = []
    for dataset, field in RATIO_SOURCES:
        try:
            frame = store.read_frame(dataset, field)
        except DatasetNotMaterializedError:
            continue
        if not frame.empty:
            frames.append(frame)
    if not frames:
        return _empty_ratio()
    index, columns = frames[0].index, frames[0].columns
    for frame in frames[1:]:
        index, columns = index.union(frame.index), columns.union(frame.columns)
    combined = pd.DataFrame(1.0, index=pd.DatetimeIndex(index, name="date"), columns=columns)
    for frame in frames:
        combined = combined * frame.reindex(index=index, columns=columns).astype(float).fillna(1.0)
    return combined.sort_index()


def back_adjust(raw: pd.DataFrame, ratio: pd.DataFrame) -> pd.DataFrame:
    """adj[t] = raw[t] × ∏ ratio[d] for event dates d > t, per Stock ID.

    Events for securities not in `raw` are ignored; a missing ratio counts as
    no event; NaN prices stay NaN."""
    if ratio.empty or raw.empty:
        return raw.copy()
    events = ratio.reindex(columns=raw.columns).astype(float).fillna(1.0)
    events.index = pd.DatetimeIndex(events.index)
    union = raw.index.union(events.index)
    full = events.reindex(union).fillna(1.0)
    # Reversed cumulative product = ∏ over d ≥ t; shift up one row = ∏ over d > t.
    factor = full.iloc[::-1].cumprod().iloc[::-1].shift(-1).fillna(1.0)
    return raw * factor.reindex(raw.index)


def market_value(store: ParquetStore) -> dict[str, pd.DataFrame]:
    """收盤價 × 發行股數, for the Stock IDs both Datasets cover."""
    try:
        issued = store.read_frame("foreign_investors_shareholding", "發行股數")
    except DatasetNotMaterializedError:
        return {}
    close = store.read_frame("price", "收盤價").astype(float)
    columns = close.columns.intersection(issued.columns)
    known = issued[columns].astype(float)
    known = known.reindex(known.index.union(close.index)).ffill().reindex(close.index)
    value = close[columns] * known
    value.index = pd.DatetimeIndex(value.index, name="date")
    return {MARKET_VALUE: value}


def holding_thresholds(store: ParquetStore) -> dict[str, pd.DataFrame]:
    """The etl:inventory:* Wide Frames, from the long `inventory` table."""
    try:
        table = store.read_table("inventory")
    except DatasetNotMaterializedError:
        return {}
    frames = {}
    for suffix, column in MEASURES.items():
        # One column per 持股分級, one row per (date, Stock ID).
        levels = table.pivot(index=["date", "stock_id"], columns=inventory.LEVEL, values=column)
        for group, members in HOLDER_GROUPS.items():
            frames[f"inventory:{group}{suffix}"] = levels[list(members)].sum(axis=1, min_count=1)
        if suffix == "人數":
            frames[ALL_HOLDERS] = levels[inventory.TOTAL_LEVEL]
    out = {}
    for field, series in frames.items():
        wide = series.unstack("stock_id").sort_index()
        wide.index = pd.DatetimeIndex(wide.index, name="date")
        wide.columns.name = None
        # 佔比 is printed to two decimals; adding floats would smear it.
        out[field] = wide.round(2) if field.endswith("佔比") else wide
    return out


def derive(store: ParquetStore) -> dict[str, pd.DataFrame]:
    """Compute every `etl` Wide Frame whose inputs are materialized."""
    try:
        raws = {f: store.read_frame("price", source) for f, source in PRICE_SOURCE.items()}
    except DatasetNotMaterializedError as exc:
        raise DeriveError(f"price is not materialized: {exc}") from exc

    ratio = combined_ratio(store)
    if not ratio.empty:
        values = ratio.to_numpy(dtype=float)
        if not np.isfinite(values).all() or (values <= 0).any():
            raise DeriveError(
                "Corporate Action ratio frames hold non-positive or non-finite values"
            )

    frames = {}
    for name, raw in raws.items():
        adjusted = back_adjust(raw.astype(float), ratio)
        adjusted.index = pd.DatetimeIndex(adjusted.index, name="date")
        frames[name] = adjusted
    frames.update(market_value(store))
    frames.update(holding_thresholds(store))
    return frames


SPECS = [
    DatasetSpec(
        name="etl",
        official_source="derived locally from price, Corporate Action ratios, "
                        "foreign_investors_shareholding and inventory (no Official Source)",
        # After price (21:32) and the Corporate Action tables (20:00) have run.
        cadence=Cadence(kind="daily", at="22:00"),
        frequency="daily",
        fields=FIELDS,
        int_fields=frozenset(),
        key_fields=("stock_id", "date"),
        invariants=(),
        backfill_start=dt.date(2007, 4, 23),   # Catalog history start for etl:adj_* (= price)
        derive=derive,
        depends_on=("price", *(dataset for dataset, _ in RATIO_SOURCES),
                    "foreign_investors_shareholding", "inventory"),
        coverage="partial",
    ),
]
