from datetime import date, datetime

import pytest
from tests.confest import spark

from taxi.transforms import clean_trips, daily_summary

GOOD_TRIP = {
    "VendorID": 1,
    "tpep_pickup_datetime": datetime(2026, 1, 15, 9, 0),
    "tpep_dropoff_datetime": datetime(2026, 1, 15, 9, 30),
    "passenger_count": 1,
    "trip_distance": 5.0,
    "PULocationID": 132,
    "DOLocationID": 161,
    "payment_type": 1,
    "fare_amount": 30.0,
    "tip_amount": 6.0,
    "total_amount": 40.0,
}


def raw_trips(spark, *changes):
    """Build one raw trip per dict, each a good trip with some fields changed."""
    return spark.createDataFrame([GOOD_TRIP | change for change in changes])


def test_good_trip_is_kept_and_renamed(spark):
    row = clean_trips(raw_trips(spark, {}), 2026, 1).collect()[0]

    assert row["pickup_zone_id"] == 132
    assert row["trip_miles"] == 5.0
    assert row["trip_minutes"] == 30.0


@pytest.mark.parametrize(
    "bad_field",
    [
        {"trip_distance": 0.0},
        {"total_amount": -40.0},
        {"tpep_dropoff_datetime": datetime(2026, 1, 15, 8, 0)},
        {"tpep_pickup_datetime": datetime(2025, 12, 31, 23, 59)},
    ],
    ids=["zero distance", "refund", "ends before it starts", "wrong month"],
)
def test_bad_trip_is_dropped(spark, bad_field):
    assert clean_trips(raw_trips(spark, bad_field), 2026, 1).count() == 0


def test_exact_duplicates_are_removed(spark):
    assert clean_trips(raw_trips(spark, {}, {}), 2026, 1).count() == 1


def test_daily_summary_groups_by_day_and_zone(spark):
    raw = raw_trips(
        spark,
        {},
        {"total_amount": 20.0},
        {"PULocationID": 138},
    )

    rows = daily_summary(clean_trips(raw, 2026, 1)).collect()
    jfk = next(row for row in rows if row["pickup_zone_id"] == 132)

    assert len(rows) == 2
    assert jfk["pickup_date"] == date(2026, 1, 15)
    assert jfk["trips"] == 2
    assert jfk["revenue"] == 60.0
