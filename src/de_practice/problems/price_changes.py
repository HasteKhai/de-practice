from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

"""
Rules
1. Output a row only when the price differs from the product's previous known price.
2. A product's first known price is not a change.
3. If a product has several rows for the same date, only the one with the latest loaded_at counts.
4. Ignore rows with a null price completely, before applying the other rules.
"""

def detect_price_changes(snapshots: DataFrame) -> DataFrame:
    dedupe_w = Window.partitionBy("product_id", "snapshot_date").orderBy(F.col("loaded_at").desc_nulls_last())
    lag_w = Window.partitionBy("product_id").orderBy(F.col("snapshot_date"))
    
    result = (
        snapshots
        .filter(F.col("price").isNotNull())
        .withColumn("rn", F.row_number().over(dedupe_w))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("prev_price", F.lag("price").over(lag_w))
        .filter((F.col("prev_price").isNotNull()) & (F.col("price") != F.col("prev_price")))
        .select(
            F.col("product_id"),
            F.col("snapshot_date").alias("changed_on"),
            F.col("prev_price").alias("old_price"),
            F.col("price").alias("new_price")
        )
    )

    return result