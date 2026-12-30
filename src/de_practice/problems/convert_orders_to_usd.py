"""
Rules
1. A rate applies from its valid_from date (included) until the next rate for that currency starts.
2. amount_usd is amount * rate_to_usd, rounded to 2 decimals.
3. Every order appears exactly once. If no rate applies, amount_usd is null.
4. Ignore rates with a null rate_to_usd, so the previous known rate still applies.

Input
- orders: order_id (string, unique), currency (string), amount (double), order_date (date)
- rates: currency (string), valid_from (date), rate_to_usd (double), with at most one row per currency and valid_from

Output: all the orders columns, plus amount_usd (double)
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def convert_orders_to_usd(orders: DataFrame, rates: DataFrame) -> DataFrame:

    w = Window.partitionBy("currency").orderBy("valid_from")

    rates_with_validity_period = (
        rates
        .filter(F.col("rate_to_usd").isNotNull())
        .withColumn("valid_to", F.lead("valid_from").over(w))
    )

    result = (
        orders.alias("o").join(
            rates_with_validity_period.alias("r"),
            on=(
                (F.col("o.currency") == F.col("r.currency"))
                & (F.col("o.order_date") >= F.col("r.valid_from"))
                & (F.col("r.valid_to").isNull() | (F.col("o.order_date") < F.col("r.valid_to")))
            ),
            how="left"
        )
        .withColumn("amount_usd", F.round(F.col("o.amount")*F.col("r.rate_to_usd"), 2))
        .select(
            "o.order_id",
            "o.currency",
            "o.amount",
            "o.order_date",
            "amount_usd",
        )
    )

    return result