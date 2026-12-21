"""The Data Explorer's tables, read from twlab's published frames."""
import pandas as pd
import pytest

from dashboard import market_data
from twlab import registry
from twlab.store.parquet import ParquetStore

from conftest import NOW


@pytest.fixture
def published(store_env):
    store = ParquetStore(store_env)
    days = pd.DatetimeIndex(["2026-12-16", "2026-12-17", "2026-12-18"], name="date")
    store.write_frames("price", {
        field: pd.DataFrame({"2330": [2080.0, None, 2125.0], "6488": [1.0, 2.0, 3.0]}, index=days)
        for field in market_data.TABLES["stock_price"][1]
    }, now=NOW)


def test_one_row_per_date_under_the_names_the_chart_plots(published):
    table = market_data.load("2330", "stock_price")
    assert list(table.columns) == ["Timestamp", "open", "max", "min", "close",
                                   "Trading_Volume", "Trading_money"]
    assert list(table["close"]) == [2080.0, 2125.0]              # the day without a trade is dropped
    assert list(table["Timestamp"]) == [pd.Timestamp("2026-12-16"), pd.Timestamp("2026-12-18")]


def test_unknown_security_is_empty(published):
    assert market_data.load("9999", "stock_price").empty


def test_every_table_names_fields_twlab_publishes():
    for dataset, columns in market_data.TABLES.values():
        assert set(columns) <= set(registry.get_spec(dataset).fields)
