import pytest
from pyspark.sql.types import StructField, StructType, StringType, DateType, DoubleType, TimestampType
from datetime import datetime, date
from pyspark.sql import DataFrame, SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from src.de_practice.problems.price_changes import detect_price_changes

PRODUCT_SCHEMA = StructType(
    [
        StructField("product_id", StringType()),
        StructField("snapshot_date", DateType()),
        StructField("price",  DoubleType()),
        StructField("loaded_at", TimestampType()),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("product_id", StringType()),
        StructField("changed_on", DateType()),
        StructField("old_price",  DoubleType()),
        StructField("new_price", DoubleType()),
    ]
)

@pytest.mark.parametrize(
    "snapshots, expected",
    [
        pytest.param(
            [   
                ("A", date(2026, 1, 1), 10.0, datetime(2026, 1, 1, 8)),
                ("A", date(2026, 1, 2), 10.0, datetime(2026, 1, 2, 8)),
                ("A", date(2026, 1, 3), 12.0, datetime(2026, 1, 3, 8)),
                ("A", date(2026, 1, 3), 11.0, datetime(2026, 1, 3, 9)),
                ("A", date(2026, 1, 4), None, datetime(2026, 1, 4, 8)),
                ("A", date(2026, 1, 5), 10.0, datetime(2026, 1, 5, 8)),
                ("B", date(2026, 1, 1), 5.0, datetime(2026, 1, 1, 8)),
            ],
            [
                ("A", date(2026, 1, 3), 10.0, 11.0),
                ("A", date(2026, 1, 5), 11.0, 10.0),

            ]
        )
    ]
)

def test_detect_price_changes(spark: SparkSession, snapshots: list[tuple], expected: list[tuple]) -> None:
    snapshots_df = spark.createDataFrame(snapshots, PRODUCT_SCHEMA)
    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = detect_price_changes(snapshots_df)

    assertDataFrameEqual(result, expected_df) 
