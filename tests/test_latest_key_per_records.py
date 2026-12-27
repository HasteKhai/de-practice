import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.testing.utils import assertDataFrameEqual

from de_practice.problems.latest_per_key import latest_key_per_records

SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType()),
        StructField("email", StringType()),
        StructField("updated_at", StringType()),
    ]
)


def test_latest_per_key_output(spark: SparkSession) -> None:
    data = [
        {"customer_id": 1, "email": "a@old.com", "updated_at": "2026-01-01"},
        {"customer_id": 2, "email": "b@x.com", "updated_at": "2026-01-03"},
        {"customer_id": 1, "email": "a@new.com", "updated_at": "2026-01-05"},
    ]

    expected = [
        {"customer_id": 1, "email": "a@new.com", "updated_at": "2026-01-05"},
        {"customer_id": 2, "email": "b@x.com", "updated_at": "2026-01-03"},
    ]

    df = spark.createDataFrame(data, SCHEMA)
    result = latest_key_per_records(df)

    expected = spark.createDataFrame(expected, SCHEMA)

    assertDataFrameEqual(result, expected)


def test_null_keys_invalid(spark: SparkSession) -> None:

    data = [
        {"customer_id": None, "email": "a@old.com", "updated_at": "2026-01-01"},
    ]

    df = spark.createDataFrame(data, SCHEMA)

    with pytest.raises(ValueError, match="null value for customer_id found."):
        latest_key_per_records(df)


def test_null_dates(spark: SparkSession) -> None:

    data = [
        {"customer_id": 1, "email": "a@old.com", "updated_at": "2026-01-01"},
        {"customer_id": 2, "email": "b@x.com", "updated_at": "2026-01-03"},
        {"customer_id": 1, "email": "a@new.com", "updated_at": None},
    ]

    expected = [
        {"customer_id": 1, "email": "a@old.com", "updated_at": "2026-01-01"},
        {"customer_id": 2, "email": "b@x.com", "updated_at": "2026-01-03"},
    ]

    df = spark.createDataFrame(data, SCHEMA)
    result = latest_key_per_records(df)

    expected = spark.createDataFrame(expected, SCHEMA)

    assertDataFrameEqual(result, expected)
