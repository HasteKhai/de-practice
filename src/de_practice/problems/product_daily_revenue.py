from pyspark.sql import functions as F
from pyspark.sql import DataFrame
"""
Rules
1. Each order can contain several line items. Revenue for a line item is quantity * unit_price.
2. Orders with a null or empty items array contribute nothing and don't cause errors.
3. Skip line items where sku is null, or where quantity is null or ≤ 0.
4. If the same order appears twice (same order_id), count it only once. Assume the duplicate rows are identical.
5. Round revenue to 2 decimal places.
"""

def product_daily_revenue(orders: DataFrame) -> DataFrame:
    cleaned_orders = (
        orders
        .dropDuplicates(["order_id"])
        .withColumn(
                    "valid_items",
                    F.filter(
                        "items",
                        lambda x: x["sku"].isNotNull() & x["quantity"].isNotNull() & (x["quantity"] > 0))
                    )
        .select(
            "order_id",
            "order_date",
            F.inline("valid_items")
        )
    )

    result = (
        cleaned_orders
        .withColumn("line_revenue", F.col("quantity") * F.col("unit_price"))
        .groupBy("order_date", "sku")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("line_revenue"), 2).alias("revenue")
            )
        .select(
            "order_date",
            "sku",
            "units_sold",
            "revenue"
        )
    )

    return result