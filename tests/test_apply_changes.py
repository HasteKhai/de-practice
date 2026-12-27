import pytest
from pyspark.sql.types import StructField, StructType, StringType, DateType, IntegerType
from datetime import date
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from de_practice.problems.apply_changes_to_customer_emails import apply_changes

CURRENT_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType()),
        StructField("email", StringType()),
        StructField("updated_at", DateType()),
    ]
)

CHANGES_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType()),
        StructField("email", StringType()),
        StructField("op", StringType()),
        StructField("updated_at", DateType()),
    ]
)

def test_current_customer_emails(spark: SparkSession) -> None:

    current = [
        (1, "a@old.com", date(2026, 1, 1)),
        (2, "b@x.com", date(2026, 1, 5)),
        (3, "c@x.com", date(2026, 1, 1)),
    ]

    changes = [
        (1, "a@mid.com", "upsert", date(2026, 1 , 2)),
        (1, "a@new.com", "upsert", date(2026, 1 , 3)),
        (2, "b@stale.com", "upsert", date(2026, 1 , 4)),
        (3, None, "delete", date(2026, 1 , 2)),
        (4, "d@x.com", "upsert", date(2026, 1 , 2)),
    ]

    expected = [
        (1, "a@new.com", date(2026, 1 , 3)),
        (2, "b@x.com", date(2026, 1 , 5)),
        (4, "d@x.com", date(2026, 1 , 2)),
    ]

    current_df = spark.createDataFrame(current, CURRENT_SCHEMA)

    changes_df = spark.createDataFrame(changes, CHANGES_SCHEMA)

    expected_df = spark.createDataFrame(expected, CURRENT_SCHEMA)

    result = apply_changes(current_df, changes_df)

    assertDataFrameEqual(result, expected_df)