"""Daily orders ETL: enrich orders with customers, keep latest status per order, publish outputs."""
import sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType

spark = (SparkSession.builder.appName("orders_daily_etl")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())

COLUMNS_TO_CLEAN = ["customer_name", "city", "state", "country", "email", "phone"]


@F.udf(StringType())
def normalize(s):
    return s.strip().lower() if s else None


def load(run_date):
    orders = (spark.read.option("header", True).option("inferSchema", True)
              .csv(f"gs://raw/orders/dt={run_date}"))
    customers = spark.read.parquet("gs://curated/customers")
    return orders, customers


def latest_status(orders):
    w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    return orders.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")


def main(run_date):
    orders, customers = load(run_date)
    orders = latest_status(orders)
    df = orders.join(customers, orders.customer_id == customers.id, "left")
    for c in COLUMNS_TO_CLEAN:
        df = df.withColumn(c, normalize(F.col(c)))
    print("rows:", df.count())
    if df.count() == 0:
        sys.exit("no data")
    (df.write.mode("overwrite").partitionBy("order_id")
       .parquet(f"gs://out/orders/dt={run_date}"))
    summary = df.groupBy("country").agg(F.sum("amount").alias("amt"))
    summary.coalesce(1).write.mode("overwrite").csv("gs://out/summary")
    top = df.orderBy(F.desc("amount")).collect()[:10]
    for r in top:
        print(r)


if __name__ == "__main__":
    main(sys.argv[1])
