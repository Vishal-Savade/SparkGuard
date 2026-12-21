"""Well-behaved reference job: explicit schema, early projection, broadcast dimension, bounded driver use."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

spark = SparkSession.builder.appName("clean_pipeline").getOrCreate()

SCHEMA = StructType([
    StructField("order_id", StringType()), StructField("store_id", StringType()),
    StructField("status", StringType()), StructField("amount", DoubleType()),
    StructField("ts", TimestampType()),
])


def run(run_date):
    orders = (spark.read.schema(SCHEMA).parquet(f"gs://curated/orders/dt={run_date}")
              .select("order_id", "store_id", "status", "amount"))
    stores = spark.read.parquet("gs://ref/stores").select("store_id", "region")   # ~2k rows
    refunds = spark.read.parquet(f"gs://curated/refunds/dt={run_date}").select("order_id", "refund")

    enriched = (orders.join(broadcast(stores), "store_id")
                      .join(refunds, "order_id", "left"))
    enriched = enriched.cache()
    try:
        if enriched.isEmpty():
            return
        enriched.repartition("region").write.mode("overwrite").partitionBy("region").parquet("gs://out/enriched")
        status_counts = enriched.groupBy("status").count().collect()      # <10 distinct statuses
        sample = enriched.limit(20).collect()
        print(status_counts, len(sample))
    finally:
        enriched.unpersist()
