"""Surveillance rules built with PySpark window functions, broadcast joins and salting."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def enrich(trades: DataFrame, accounts: DataFrame) -> DataFrame:
    """Attach client_id. accounts is small reference data, so broadcast it and avoid a shuffle."""
    return trades.join(F.broadcast(accounts), "account_id", "left")


def wash_trades(enriched: DataFrame, max_seconds: int = 60, price_tol: float = 0.01) -> DataFrame:
    """Same client, same symbol, opposite sides, same qty, within max_seconds and price_tol."""
    b = enriched.filter(F.col("side") == "BUY").alias("b")
    s = enriched.filter(F.col("side") == "SELL").alias("s")
    cond = [
        F.col("b.client_id") == F.col("s.client_id"),
        F.col("b.symbol") == F.col("s.symbol"),
        F.col("b.qty") == F.col("s.qty"),
        F.abs(F.col("b.price") - F.col("s.price")) <= F.col("b.price") * price_tol,
        F.abs(F.unix_timestamp("s.ts") - F.unix_timestamp("b.ts")) <= max_seconds,
    ]
    return (b.join(s, cond)
             .select(F.col("b.client_id").alias("client_id"), F.col("b.symbol").alias("symbol"),
                     F.col("b.trade_id").alias("buy_trade"), F.col("s.trade_id").alias("sell_trade"),
                     F.col("b.qty").alias("qty"), F.lit("WASH_TRADE").alias("alert_type")))


def spoofing(orders: DataFrame, min_qty: int = 10_000, max_life_s: float = 2.0, min_count: int = 3) -> DataFrame:
    """Large orders cancelled within max_life_s; flag accounts with >= min_count in a rolling 10s window."""
    big_fast_cancels = (orders
        .filter((F.col("status") == "CANCELLED") & (F.col("qty") >= min_qty))
        .withColumn("life_s", F.col("end_ts").cast("double") - F.col("placed_ts").cast("double"))
        .filter(F.col("life_s") <= max_life_s)
        .withColumn("t", F.col("placed_ts").cast("long")))
    w = (Window.partitionBy("account_id", "symbol").orderBy("t").rangeBetween(-10, 0))
    return (big_fast_cancels
        .withColumn("cancels_10s", F.count("*").over(w))
        .filter(F.col("cancels_10s") >= min_count)
        .groupBy("account_id", "symbol").agg(F.max("cancels_10s").alias("max_cancels_10s"))
        .withColumn("alert_type", F.lit("SPOOFING")))


def volume_spikes(trades: DataFrame, z: float = 4.0) -> DataFrame:
    """Per symbol, compare each 5-minute bucket's volume with a rolling mean/std of the previous 12 buckets."""
    buckets = (trades.groupBy("symbol", F.window("ts", "5 minutes").alias("w"))
                     .agg(F.sum("qty").alias("vol"))
                     .withColumn("start", F.col("w.start")).drop("w"))
    w = Window.partitionBy("symbol").orderBy("start").rowsBetween(-12, -1)
    return (buckets.withColumn("mu", F.avg("vol").over(w))
                   .withColumn("sd", F.stddev("vol").over(w))
                   .filter(F.col("sd") > 0)
                   .withColumn("zscore", (F.col("vol") - F.col("mu")) / F.col("sd"))
                   .filter(F.col("zscore") >= z)
                   .withColumn("alert_type", F.lit("VOLUME_SPIKE")))


def volume_by_symbol_salted(trades: DataFrame, salt_buckets: int = 16) -> DataFrame:
    """Two-stage aggregation with a random salt, so the hot symbol is spread over many tasks."""
    salted = trades.withColumn("salt", (F.rand(seed=1) * salt_buckets).cast("int"))
    partial = salted.groupBy("symbol", "salt").agg(F.sum("qty").alias("vol"), F.count("*").alias("n"))
    return partial.groupBy("symbol").agg(F.sum("vol").alias("total_qty"), F.sum("n").alias("trades"))
