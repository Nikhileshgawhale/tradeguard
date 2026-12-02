from datetime import datetime, timedelta
import pytest
from pyspark.sql import SparkSession
from tradeguard.detect import enrich, wash_trades, spoofing


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[2]").appName("tests").getOrCreate()
    yield s
    s.stop()


def test_wash_trade_detected(spark):
    t = datetime(2026, 1, 1, 9)
    trades = spark.createDataFrame([
        ("1", "A1", "X", "BUY", 100, 10.0, t),
        ("2", "A2", "X", "SELL", 100, 10.0, t + timedelta(seconds=20)),   # same client -> wash
        ("3", "A3", "X", "SELL", 100, 10.0, t + timedelta(seconds=20)),   # other client -> not
    ], "trade_id string, account_id string, symbol string, side string, qty int, price double, ts timestamp")
    accounts = spark.createDataFrame([("A1", "C1", "PROP"), ("A2", "C1", "PROP"), ("A3", "C2", "PROP")],
                                     "account_id string, client_id string, account_type string")
    rows = wash_trades(enrich(trades, accounts)).collect()
    assert [(r.buy_trade, r.sell_trade) for r in rows] == [("1", "2")]


def test_spoofing_needs_three_fast_cancels(spark):
    t = datetime(2026, 1, 1, 9)
    rows = [(f"o{i}", "A1", "X", "BUY", 50_000, t + timedelta(seconds=i), t + timedelta(seconds=i + 1), "CANCELLED")
            for i in range(3)]
    orders = spark.createDataFrame(rows, "order_id string, account_id string, symbol string, side string, "
                                         "qty int, placed_ts timestamp, end_ts timestamp, status string")
    assert spoofing(orders).count() == 1
    assert spoofing(orders.limit(2)).count() == 0
