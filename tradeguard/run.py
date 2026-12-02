"""Run the pipeline end to end and write alerts to Parquet."""
import sys, time
from pyspark.sql import SparkSession
from tradeguard.generate import generate
from tradeguard.detect import enrich, wash_trades, spoofing, volume_spikes, volume_by_symbol_salted


def main(out="output"):
    spark = (SparkSession.builder.appName("TradeGuard").master("local[*]")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.adaptive.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    trades, orders, accounts = generate(spark)
    # Nothing has run yet: transformations are lazy. Actions below trigger execution.
    enriched = enrich(trades, accounts).cache()
    t0 = time.time()
    wash = wash_trades(enriched); spoof = spoofing(orders); spikes = volume_spikes(trades)
    print(f"trades={enriched.count():,}  orders={orders.count():,}")
    print(f"wash trade alerts: {wash.count()}  spoofing alerts: {spoof.count()}  volume spikes: {spikes.count()}")
    volume_by_symbol_salted(trades).orderBy("total_qty", ascending=False).show(5)
    wash.write.mode("overwrite").parquet(f"{out}/wash_trades")
    spoof.write.mode("overwrite").parquet(f"{out}/spoofing")
    spikes.write.mode("overwrite").parquet(f"{out}/volume_spikes")
    print(f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
