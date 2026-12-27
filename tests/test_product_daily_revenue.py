import pytest
from pyspark.sql.types import StructField, StructType, StringType, DateType, DoubleType, ArrayType, IntegerType, LongType
from datetime import datetime, date
from pyspark.sql import DataFrame, SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from src.de_practice.problems.product_daily_revenue import product_daily_revenue

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("order_date", DateType()),
        StructField("items", ArrayType(StructType(
            [
                StructField("sku", StringType()),
                StructField("quantity", IntegerType()),
                StructField("unit_price", DoubleType()),
            ]
        ), True)),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("order_date", DateType()),
        StructField("sku", StringType()),
        StructField("units_sold", LongType()),
        StructField("revenue", DoubleType()),
    ]
)

@pytest.mark.parametrize(
    "orders, expected",
    [
        pytest.param(
            [   
                ("A01", date(2026, 1, 1), [("10001", 1, 20.00)]),
                ("A02", date(2026, 1, 2), [("10002", 5, 30.00), ("10003", 5, 30.00)]),
                ("A03", date(2026, 1, 3), None),
                ("A04", date(2026, 1, 3), []),
                ("A05", date(2026, 1, 4), [(None, 5, 30.00)]),
                ("A06", date(2026, 1, 4), [("10005", 0, 30.00)]),
                ("A07", date(2026, 1, 4), [("10006", None, 30.00)]),
                ("A08", date(2026, 1, 5), [("10002", 5, 30.00), ("10003", 5, 30.00), ("10005", 5, 19.99)]),
                ("A08", date(2026, 1, 5), [("10002", 5, 30.00), ("10003", 5, 30.00), ("10005", 5, 19.99)]),
                ("A09", date(2026, 1, 6), [("10002", 5, 30.00), ("10003", 5, 30.00), ("10005", 5, 19.99)]),
                ("A10", date(2026, 1, 6), [("10002", 5, 30.00), ("10003", 5, 30.00), ("10005", 5, 19.99)]),
            ],
            [
                (date(2026, 1, 1), "10001", 1, 20.00),
                (date(2026, 1, 2), "10002", 5, 150.00),
                (date(2026, 1, 2), "10003", 5, 150.00),
                (date(2026, 1, 5), "10002", 5, 150.00),
                (date(2026, 1, 5), "10003", 5, 150.00),
                (date(2026, 1, 5), "10005", 5, 99.95),
                (date(2026, 1, 6), "10002", 10, 300.00),
                (date(2026, 1, 6), "10003", 10, 300.00),
                (date(2026, 1, 6), "10005", 10, 199.90),
            ]
        ),
        pytest.param(
            [
                # Negative quantity is skipped; the valid item in the same order still counts.
                ("B01", date(2026, 2, 1), [("20001", -3, 10.00), ("20002", 2, 10.00)]),
                # Every item invalid: the order contributes nothing.
                ("B02", date(2026, 2, 1), [("20003", -1, 10.00)]),
            ],
            [
                (date(2026, 2, 1), "20002", 2, 20.00),
            ],
            id="negative_quantity",
        ),
        pytest.param(
            [],
            [],
            id="empty_input",
        ),
        pytest.param(
            [
                ("C01", date(2026, 3, 1), [("30001", 2, None), ("30001", 1, 10.00)]),
            ],
            # Placeholder expectation: the null-price line is skipped entirely.
            [
                (date(2026, 3, 1), "30001", 1, 10.00),
            ],
            id="null_unit_price",
            marks=pytest.mark.skip(
                reason="Spec undefined: skip the line, or null the revenue? Decide, then unskip."
            ),
        ),
    ]
)

def test_product_daily_revenue(spark: SparkSession, orders: list[tuple], expected: list[tuple]) -> None:
    orders_df = spark.createDataFrame(orders, ORDERS_SCHEMA)
    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = product_daily_revenue(orders_df)

    assertDataFrameEqual(result, expected_df)