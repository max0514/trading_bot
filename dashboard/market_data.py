"""One security's market data for the Data Explorer tab, read through twlab.

The tab used to read the Mongo collections the FinMind scrapers filled. It now
reads the same published frames every strategy does. Each data type is a table
of twlab Fields; price and revenue keep the column names the charts plot.
"""
from __future__ import annotations

import pandas as pd

from twlab import data
from twlab.datasets import financial_statement

# data type -> (Dataset, twlab Field -> column name in the table)
TABLES: dict[str, tuple[str, dict[str, str]]] = {
    "stock_price": ("price", {
        "開盤價": "open", "最高價": "max", "最低價": "min", "收盤價": "close",
        "成交股數": "Trading_Volume", "成交金額": "Trading_money",
    }),
    "month_revenue": ("monthly_revenue", {"當月營收": "revenue"}),
    "financial_statement": ("financial_statement", {f: f for f in financial_statement.INCOME_FIELDS}),
    "balance_sheet": ("financial_statement", {f: f for f in financial_statement.BALANCE_SHEET_FIELDS}),
    "cash_flow": ("financial_statement", {f: f for f in financial_statement.CASH_FLOW_FIELDS}),
}


def load(stock_id: str, data_type: str) -> pd.DataFrame:
    """One row per date for `stock_id`, oldest first, with a `Timestamp` column.

    Empty when twlab has no data for the security. Monthly and quarterly rows
    are dated by their Statutory Deadline, like every twlab frame.
    """
    dataset, columns = TABLES[data_type]
    series = {}
    for field, column in columns.items():
        frame = data.get(f"{dataset}:{field}")
        if stock_id in frame.columns:
            series[column] = frame[stock_id]
    if not series:
        return pd.DataFrame()
    table = pd.DataFrame(series).dropna(how="all").dropna(axis=1, how="all")
    table.index.name = "Timestamp"
    return table.reset_index()
