"""Builds per-customer ML features from transactions and events, then splits train/test."""
import pandas as pd
import pymysql
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast

spark = SparkSession.builder.appName("customer_features").getOrCreate()

risk_pdf = spark.read.parquet("gs://ref/merchant_risk").toPandas()   # ~5M merchants
MERCHANT_RISK = dict(zip(risk_pdf.merchant_id, risk_pdf.score))


@F.udf("double")
def risk(merchant_id):
    return MERCHANT_RISK.get(merchant_id, 0.5)


def write_audit(row):
    conn = pymysql.connect(host="audit-db", user="etl", password="s3cret")
    with conn.cursor() as cur:
        cur.execute("insert into audit values (%s, %s)", (row.customer_id, row.p95))
    conn.commit()
    conn.close()


def p95(pdf: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({"customer_id": [pdf.customer_id.iloc[0]],
                         "p95": [pdf.amount.quantile(0.95)]})


txns = spark.read.parquet("gs://curated/transactions")      # fact table, billions of rows
events = spark.read.parquet("gs://curated/events")          # fact table, billions of rows
joined = txns.join(broadcast(events), "customer_id")
joined = joined.withColumn("risk", risk("merchant_id"))

feats = joined.groupBy("customer_id").applyInPandas(p95, "customer_id string, p95 double")
feats = feats.withColumn("sample_key", F.rand())

train = feats.filter("sample_key < 0.8")
test = feats.filter("sample_key >= 0.8")
train.write.mode("overwrite").parquet("gs://ml/train")
test.write.mode("overwrite").parquet("gs://ml/test")

feats.rdd.foreach(write_audit)
ids = spark.createDataFrame([(i,) for i in range(20_000_000)], ["id"])
