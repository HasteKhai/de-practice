from pyspark.sql.types import StructType, StructField, StringType, DateType, IntegerType
from pyspark.testing.utils import assertDataFrameEqual
from pyspark.sql import SparkSession
from datetime import date
from src.de_practice.problems.inactive_customers import find_inactive_customers

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("signup_date", DateType()),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_date",  DateType()),
        StructField("status", StringType()),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("last_order_date", DateType()),
        StructField("days_inactive",  IntegerType()),
    ]
)

def test_find_inactive_customers(spark: SparkSession) -> None:
    customers = [
        {"customer_id": 101, "signup_date": date(2026, 1, 1)},
        {"customer_id": 102, "signup_date": date(2026, 1, 2)},
        {"customer_id": 103, "signup_date": date(2026, 1, 3)},
        {"customer_id": 300, "signup_date": date(2026, 1, 3)},
        {"customer_id": 400, "signup_date": date(2026, 8, 1)},
    ]

    orders = [
        {"order_id": 1, "customer_id": 101, "order_date": date(2026, 2, 3), "status": "completed"},
        {"order_id": 2, "customer_id": 102, "order_date": date(2026, 5, 6), "status": "completed"},
        {"order_id": 2, "customer_id": 103, "order_date": date(2026, 5, 6), "status": "cancelled"},
        {"order_id": 3, "customer_id": 200, "order_date": date(2026, 4, 7), "status": "refunded"},
        {"order_id": 1, "customer_id": 400, "order_date": date(2026, 7, 1), "status": "completed"},
    ]

    expected = [
        {"customer_id": 101, "last_order_date": date(2026, 2, 3), "days_inactive": 148},
        {"customer_id": 103, "last_order_date": None, "days_inactive": None},
        {"customer_id": 300, "last_order_date": None, "days_inactive": None},
    ]

    customers_df = spark.createDataFrame(customers, CUSTOMER_SCHEMA)
    orders_df = spark.createDataFrame(orders, ORDERS_SCHEMA)

    result = find_inactive_customers(customers_df, orders_df, as_of=date(2026, 7, 1))

    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    assertDataFrameEqual(result, expected_df)