"""Run the transforms on one real month: uv run python scripts/try_real_data.py"""

from pyspark.sql import SparkSession

from taxi.transforms import clean_trips, daily_summary

spark = SparkSession.builder.master("local[*]").config("spark.driver.memory", "4g").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

raw = spark.read.parquet("data/yellow_tripdata_2026-01.parquet")
trips = clean_trips(raw, 2026, 1).cache()

print(f"raw trips:   {raw.count():,}")
print(f"clean trips: {trips.count():,}")
daily_summary(trips).orderBy("revenue", ascending=False).show(10)