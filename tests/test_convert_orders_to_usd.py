from datetime import date

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType
from pyspark.testing.utils import assertDataFrameEqual

from de_practice.problems.convert_orders_to_usd import convert_orders_to_usd

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("currency", StringType()),
        StructField("amount", DoubleType()),
        StructField("order_date", DateType()),
    ]
)

RATES_SCHEMA = StructType(
    [
        StructField("currency", StringType()),
        StructField("valid_from", DateType()),
        StructField("rate_to_usd", DoubleType()),
    ]
)

EXPECTED_SCHEMA = StructType(ORDERS_SCHEMA.fields + [StructField("amount_usd", DoubleType())])


def order(order_id: str, currency: str | None, amount: float, order_date: date) -> dict:
    return {"order_id": order_id, "currency": currency, "amount": amount, "order_date": order_date}


def rate(currency: str, valid_from: date, rate_to_usd: float | None) -> dict:
    return {"currency": currency, "valid_from": valid_from, "rate_to_usd": rate_to_usd}


def converted(source: dict, amount_usd: float | None) -> dict:
    return {**source, "amount_usd": amount_usd}


JAN_1, JAN_5, JAN_10, JAN_15 = (date(2026, 1, day) for day in (1, 5, 10, 15))

EUR_BETWEEN = order("o1", "EUR", 100.0, JAN_5)
EUR_AFTER = order("o2", "EUR", 100.0, JAN_15)
CAD_AFTER = order("o3", "CAD", 50.0, JAN_15)
EUR_SAME_DAY = order("o4", "EUR", 100.0, JAN_10)
EUR_TOO_EARLY = order("o5", "EUR", 100.0, JAN_1)
UNKNOWN_CURRENCY = order("o6", "XYZ", 100.0, JAN_15)
NULL_CURRENCY = order("o7", None, 100.0, JAN_15)


@pytest.mark.parametrize(
    "orders, rates, expected",
    [
        pytest.param(
            [EUR_BETWEEN, EUR_AFTER, CAD_AFTER],
            [
                rate("EUR", JAN_10, 1.25),
                rate("EUR", JAN_1, 1.10),
                rate("CAD", JAN_1, 0.75),
            ],
            [
                converted(EUR_BETWEEN, 110.0),
                converted(EUR_AFTER, 125.0),
                converted(CAD_AFTER, 37.5),
            ],
            id="happy_path",
        ),
        pytest.param(
            [EUR_SAME_DAY],
            [rate("EUR", JAN_1, 1.10), rate("EUR", JAN_10, 1.25)],
            [converted(EUR_SAME_DAY, 125.0)],
            id="rate_applies_from_its_first_day",
        ),
        pytest.param(
            [EUR_TOO_EARLY, UNKNOWN_CURRENCY, NULL_CURRENCY],
            [rate("EUR", JAN_5, 1.10), rate("EUR", JAN_10, 1.25)],
            [
                converted(EUR_TOO_EARLY, None),
                converted(UNKNOWN_CURRENCY, None),
                converted(NULL_CURRENCY, None),
            ],
            id="orders_without_a_rate_are_kept",
        ),
        pytest.param(
            [EUR_AFTER],
            [rate("EUR", JAN_1, 1.10), rate("EUR", JAN_10, None)],
            [converted(EUR_AFTER, 110.0)],  # falls back to the last known rate
            id="null_rate_is_ignored",
        ),
        pytest.param([EUR_AFTER], [], [converted(EUR_AFTER, None)], id="empty_rates"),
        pytest.param([], [rate("EUR", JAN_1, 1.10)], [], id="empty_orders"),
    ],
)
def test_convert_orders_to_usd(
    spark: SparkSession, orders: list[dict], rates: list[dict], expected: list[dict]
) -> None:
    orders_df = spark.createDataFrame(orders, ORDERS_SCHEMA)
    rates_df = spark.createDataFrame(rates, RATES_SCHEMA)
    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = convert_orders_to_usd(orders_df, rates_df)

    assertDataFrameEqual(result, expected_df)
