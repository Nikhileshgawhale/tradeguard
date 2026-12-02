"""Generate synthetic trades and orders, with planted wash trades, spoofing and a skewed hot symbol."""
import random
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import types as T

SYMBOLS = [f"SYM{i:03d}" for i in range(200)]
HOT_SYMBOL = "SYM000"  # ~40% of volume, to create data skew


def _ts(base: datetime, seconds: float) -> datetime:
    return base + timedelta(seconds=seconds)


def generate(spark: SparkSession, n_trades: int = 200_000, n_accounts: int = 2_000, seed: int = 7):
    rnd = random.Random(seed)
    base = datetime(2026, 11, 2, 8, 0, 0)
    accounts = [(f"ACC{i:05d}", f"CLIENT{i // 4:05d}", rnd.choice(["RETAIL", "INSTITUTIONAL", "PROP"]))
                for i in range(n_accounts)]

    trades, orders = [], []
    for i in range(n_trades):
        sym = HOT_SYMBOL if rnd.random() < 0.4 else rnd.choice(SYMBOLS[1:])
        acc = rnd.choice(accounts)[0]
        t = _ts(base, rnd.uniform(0, 8 * 3600))
        trades.append((f"T{i:08d}", acc, sym, rnd.choice(["BUY", "SELL"]),
                       rnd.randint(1, 50) * 100, round(rnd.uniform(10, 500), 2), t))

    # Planted wash trades: same client buys and sells the same symbol within 60s at ~same price.
    for j in range(50):
        acc_id, client, _ = rnd.choice(accounts)
        sibling = f"ACC{(int(acc_id[3:]) // 4) * 4 + (int(acc_id[3:]) + 1) % 4:05d}"
        sym = rnd.choice(SYMBOLS)
        t = _ts(base, rnd.uniform(0, 8 * 3600))
        px = round(rnd.uniform(10, 500), 2)
        qty = rnd.randint(5, 20) * 100
        trades.append((f"W{j:05d}a", acc_id, sym, "BUY", qty, px, t))
        trades.append((f"W{j:05d}b", sibling, sym, "SELL", qty, px, _ts(t, rnd.uniform(1, 50))))

    # Orders: normal ones, plus planted spoofing (large orders cancelled within 2s, then small opposite fill).
    for k in range(n_trades // 4):
        t = _ts(base, rnd.uniform(0, 8 * 3600))
        orders.append((f"O{k:08d}", rnd.choice(accounts)[0], rnd.choice(SYMBOLS),
                       rnd.choice(["BUY", "SELL"]), rnd.randint(1, 20) * 100, t,
                       _ts(t, rnd.uniform(5, 600)), rnd.choice(["FILLED", "FILLED", "CANCELLED"])))
    for s in range(40):
        acc = rnd.choice(accounts)[0]
        sym = rnd.choice(SYMBOLS)
        t = _ts(base, rnd.uniform(0, 8 * 3600))
        for m in range(3):
            orders.append((f"S{s:04d}{m}", acc, sym, "BUY", 50_000, _ts(t, m * 0.3),
                           _ts(t, m * 0.3 + rnd.uniform(0.2, 1.8)), "CANCELLED"))

    trade_schema = T.StructType([
        T.StructField("trade_id", T.StringType()), T.StructField("account_id", T.StringType()),
        T.StructField("symbol", T.StringType()), T.StructField("side", T.StringType()),
        T.StructField("qty", T.IntegerType()), T.StructField("price", T.DoubleType()),
        T.StructField("ts", T.TimestampType())])
    order_schema = T.StructType([
        T.StructField("order_id", T.StringType()), T.StructField("account_id", T.StringType()),
        T.StructField("symbol", T.StringType()), T.StructField("side", T.StringType()),
        T.StructField("qty", T.IntegerType()), T.StructField("placed_ts", T.TimestampType()),
        T.StructField("end_ts", T.TimestampType()), T.StructField("status", T.StringType())])
    acc_schema = T.StructType([
        T.StructField("account_id", T.StringType()), T.StructField("client_id", T.StringType()),
        T.StructField("account_type", T.StringType())])

    return (spark.createDataFrame(trades, trade_schema),
            spark.createDataFrame(orders, order_schema),
            spark.createDataFrame(accounts, acc_schema))
