from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import pytest
from src.de_practice.problems.enrich_orders import enrich_orders
from pyspark.testing.utils import assertDataFrameEqual

ORDERS_SCHEMA = StructType(
    [
    StructField("order_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("amount", DoubleType()),
    ]
)

CUSTOMER_SCHEMA = StructType(
    [
    StructField("customer_id", IntegerType()),
    StructField("region", StringType()),
    ]
)

FINAL_SCHEMA = StructType(
    [
    StructField("order_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("region", StringType(), False),
    ]
)

def test_enrich_orders(spark) -> None:

    orders = [
        {"order_id": 101, "customer_id": 1, "amount": 50.0},
        {"order_id": 102, "customer_id": 2, "amount": 20.0},
        {"order_id": 103, "customer_id": 9, "amount": 75.0},
    ]

    customers = [
        {"customer_id": 1, "region": "EU"},
        {"customer_id": 2, "region": "US"},
    ]

    expected = [
        {"order_id": 101, "customer_id": 1, "amount": 50.0, "region": "EU"},
        {"order_id": 102, "customer_id": 2, "amount": 20.0, "region": "US"},
        {"order_id": 103, "customer_id": 9, "amount": 75.0, "region": "UNKNOWN"},
    ]

    orders_df = spark.createDataFrame(orders, ORDERS_SCHEMA)

    customers_df = spark.createDataFrame(customers, CUSTOMER_SCHEMA)

    expected_df = spark.createDataFrame(expected, FINAL_SCHEMA)

    result_df = enrich_orders(orders_df, customers_df)

    assertDataFrameEqual(result_df, expected_df)