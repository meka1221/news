#!/usr/bin/env python3
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check").master("local[*]").getOrCreate()

print("=== MIND behaviors schema ===")
try:
    df = spark.read.parquet("/data_exchange/normalized/MIND/MINDlarge_dev/behaviors.parquet")
    df.printSchema()
    print("Columns:", df.columns)
    print("Row count:", df.count())
    df.show(2, truncate=50)
except Exception as e:
    print("Error:", e)

print("\n=== Globo articles schema ===")
try:
    df = spark.read.parquet("/data_exchange/normalized/globo/articles.parquet")
    df.printSchema()
    print("Columns:", df.columns)
except Exception as e:
    print("Error:", e)

spark.stop()
