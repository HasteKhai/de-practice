from pyspark.sql.types import StructType, StructField, IntegerType, TimestampType, DoubleType, StringType, DateType
import pytest
from datetime import datetime
from pyspark.sql import SparkSession
from src.de_practice.problems.daily_store_revenue import calculate_daily_store_revenue
from pyspark.testing.utils import assertDataFrameEqual

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType()),
        StructField("store_id", StringType()),
        StructField("ordered_at", TimestampType()),
        StructField("amount", DoubleType()),
        StructField("status", StringType()),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("store_id", StringType()),
        StructField("order_date", DateType()),
        StructField("completed_orders", IntegerType()),
        StructField("net_revenue", DoubleType()),
    ]
)

@pytest.mark.parametrize(
        "orders, expected",
        [
            pytest.param(
                [
                    (1, "A", datetime(2026, 1, 1, 9), 50.0, "completed"),
                    (1, "A", datetime(2026, 1, 1, 9), 50.0, "completed"),
                    (2, "A", datetime(2026, 1, 1, 17, 30), 30.0, "refunded"),
                    (3, "A", datetime(2026, 1, 2, 10), 20.0, "completed"),
                    (4, "B", datetime(2026, 1, 1, 12), 40.0, "cancelled"),
                ],
                [
                    ("A", datetime(2026, 1, 2), 1, 20.0),
                    ("A", datetime(2026, 1, 1), 1, 20.0),
                    ("B", datetime(2026, 1, 1), 0, 0.0),
                ],
            )
        ]
)

def test_daily_store_revenue(spark: SparkSession, orders: list[tuple], expected: list[tuple]) -> None:
    orders = spark.createDataFrame(orders, ORDERS_SCHEMA)
    expected = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = calculate_daily_store_revenue(orders)

    assertDataFrameEqual(result, expected)