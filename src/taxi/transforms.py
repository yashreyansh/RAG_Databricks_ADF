"""Pure DataFrame-in, DataFrame-out steps. No file paths and no Databricks-only code here."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COLUMN_NAMES = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_at",
    "tpep_dropoff_datetime": "dropoff_at",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_miles",
    "PULocationID": "pickup_zone_id",
    "DOLocationID": "dropoff_zone_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
}


def clean_trips(raw: DataFrame, year: int, month: int) -> DataFrame:
    """Rename columns, then keep plausible trips that started in the file's month."""
    renamed = raw.select([F.col(old).alias(new) for old, new in COLUMN_NAMES.items()])
    minutes = F.timestamp_diff("SECOND", F.col("pickup_at"), F.col("dropoff_at")) / 60

    return (
        renamed.withColumn("trip_minutes", F.round(minutes, 2))
        .where((F.year("pickup_at") == year) & (F.month("pickup_at") == month))
        .where(F.col("trip_minutes") > 0)
        .where(F.col("trip_miles") > 0)
        .where(F.col("total_amount") > 0)
        .dropDuplicates()
    )


def daily_summary(trips: DataFrame) -> DataFrame:
    """One row per pickup day and zone."""
    return trips.groupBy(F.to_date("pickup_at").alias("pickup_date"), "pickup_zone_id").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
    )
