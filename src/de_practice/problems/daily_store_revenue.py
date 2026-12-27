from pyspark.sql import functions as F
from pyspark.sql import DataFrame

"""
Rules
1. Output exactly one row per store_id and order_date.
2. completed_orders counts only completed orders.
3. net_revenue adds completed amounts and subtracts refunded amounts. Any other status contributes 0.
4. A store and day with only cancelled orders still appears, with zeros.
5. An order that was sent twice counts once.
"""

def calculate_daily_store_revenue(orders: DataFrame) -> DataFrame:

    
    result = (
        orders
        .dropDuplicates()
        .withColumn("order_date", F.to_date("ordered_at"))
        .withColumn("amount", F.when(F.col("status") == "refunded", -F.col("amount")).when(F.col("status") == "completed", F.col("amount")).otherwise(F.lit(0.0)))
        .groupBy("store_id", "order_date")
        .agg(
            F.coalesce(F.count(F.when(F.col("status") == "completed", 1)), F.lit("0")).cast("int").alias("completed_orders"),
            F.coalesce(F.sum("amount"), F.lit(0.0)).alias("net_revenue")
            )
        .orderBy("store_id", "order_date", "completed_orders", "net_revenue")
    )

    return result