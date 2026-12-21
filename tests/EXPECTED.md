# Expected findings for tests/pyspark (answer key)

Run the review on `tests/pyspark/` and compare. Do not show this file to the AI before the run.

## orders_daily_etl.py (expected gate: FAIL)
Must report: SPK001 (orderBy + collect()[:10]), SPK019 (shuffle.partitions=4), SPK003 (normalize UDF), SPK012 (inferSchema),
SPK005 (withColumn loop; low severity is fine), SPK013 (count()==0), SPK010 (many actions, no cache), SPK029 (row_number latest row),
SPK027 (partitionBy order_id), SPK028 (nullable customer_id join; needs_context is fine).
Should dismiss (traps): SPK007 on `summary.coalesce(1)` (country-level aggregate, tiny); SPK014 duplicate of SPK001.

## customer_features.py (expected gate: FAIL)
Must report: SPK024 (broadcast of billions-row events), SPK025 (many-to-many fact join before aggregation), SPK026 (rand() split on
uncached shuffled data), SPK010 (feats feeds train, test and foreach uncached), SPK002 (toPandas of 5M rows), SPK023 (5M dict in UDF),
SPK003 (lookup UDF), SPK030 (connection per row via rdd.foreach), SPK009 (rdd.foreach), SPK031 (20M-element list), SPK035 (hard-coded password).
May report: SPK032 (applyInPandas group size, needs_context).

## clean_pipeline.py (expected gate: PASS)
Should dismiss: SPK001 on the 10-row groupBy collect; SPK020 on the refunds join (both large).
May note (low, needs_context): SPK038 / write parallelism of `repartition("region")`.
