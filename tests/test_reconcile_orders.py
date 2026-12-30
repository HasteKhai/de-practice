import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.testing.utils import assertDataFrameEqual

from de_practice.problems.reconcile_orders import reconcile_orders

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("status", StringType()),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("issue", StringType()),
    ]
)


def order(order_id: str, amount: float | None, status: str | None) -> dict:
    return {"order_id": order_id, "amount": amount, "status": status}


def issue(order_id: str, name: str) -> dict:
    return {"order_id": order_id, "issue": name}


@pytest.mark.parametrize(
    "source, target, expected",
    [
        pytest.param(
            [
                order("o1", 10.0, "paid"),  # identical: not reported
                order("o2", 20.0, "paid"),
                order("o3", 30.0, "paid"),
                order("o4", 40.0, "paid"),
            ],
            [
                order("o1", 10.0, "paid"),
                order("o3", 35.0, "paid"),  # different amount
                order("o4", 40.0, "refunded"),  # different status
                order("o5", 50.0, "paid"),
            ],
            [
                issue("o2", "missing_in_target"),
                issue("o3", "mismatch"),
                issue("o4", "mismatch"),
                issue("o5", "missing_in_source"),
            ],
            id="happy_path",
        ),
        pytest.param(
            [
                order("o1", None, "paid"),  # null on both sides: equal
                order("o2", None, "paid"),
                order("o3", 30.0, "paid"),
            ],
            [
                order("o1", None, "paid"),
                order("o2", 20.0, "paid"),
                order("o3", 30.0, None),
            ],
            [
                issue("o2", "mismatch"),
                issue("o3", "mismatch"),
            ],
            id="null_values",
        ),
        pytest.param(
            # The orders exist on both sides, even though every other column is null.
            [order("o1", 10.0, "paid"), order("o2", None, None), order("o3", None, None)],
            [order("o1", None, None), order("o2", 20.0, "paid"), order("o3", None, None)],
            [issue("o1", "mismatch"), issue("o2", "mismatch")],
            id="all_null_row_is_not_missing",
        ),
        pytest.param(
            [order("o1", 10.0, "paid")],
            [order("o1", 10.0, "paid")],
            [],
            id="identical_tables",
        ),
        pytest.param(
            [order("o1", 10.0, "paid")],
            [],
            [issue("o1", "missing_in_target")],
            id="empty_target",
        ),
        pytest.param(
            [],
            [order("o1", 10.0, "paid")],
            [issue("o1", "missing_in_source")],
            id="empty_source",
        ),
    ],
)
def test_reconcile_orders(
    spark: SparkSession, source: list[dict], target: list[dict], expected: list[dict]
) -> None:
    source_df = spark.createDataFrame(source, ORDERS_SCHEMA)
    target_df = spark.createDataFrame(target, ORDERS_SCHEMA)
    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = reconcile_orders(source_df, target_df)

    assertDataFrameEqual(result, expected_df)
