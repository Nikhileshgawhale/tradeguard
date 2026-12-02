# TradeGuard: PySpark trade surveillance pipeline

Detects market-abuse patterns in trade and order data with PySpark:

| Rule | Spark technique |
|---|---|
| Wash trades: same client buys and sells the same symbol, same size, at about the same price within 60s | Broadcast join of account reference data, then a conditional self-join |
| Spoofing: 3+ large orders cancelled within 2s, in a rolling 10s window per account and symbol | Window function with `rangeBetween` |
| Volume spikes: 5-minute volume more than 4 standard deviations above the previous hour | Time windows plus rolling mean/stddev window |
| Volume per symbol with one "hot" symbol holding 40% of trades | Salting (two-stage aggregation) to fix data skew |

Also uses: lazy evaluation (nothing runs until `count()`/`write`), `cache()` on the reused enriched data, adaptive query execution, Parquet output, and pytest unit tests.

## Run
```
pip install pyspark pytest
python -m pytest -q tests
python -m tradeguard.run output
```
Synthetic data: 200,000 trades, 50,000 orders, 2,000 accounts, with 50 planted wash-trade pairs and 40 planted spoofing bursts.
Result on a laptop (local mode): 53 wash-trade alerts (all 50 planted pairs found, plus 3 coincidental matches), 40 spoofing alerts (all 40 planted, no false positives), in about 15 seconds.

## Next steps
- LLM agent that converts q/KDB+ surveillance queries into PySpark, checked by running both on the same data and comparing outputs.
