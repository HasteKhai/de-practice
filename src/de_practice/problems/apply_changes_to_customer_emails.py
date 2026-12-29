"""
1. If a customer has several changes in the batch, only the one with the latest updated_at counts.
2. A change applies only if its updated_at is later than the customer's current updated_at. Otherwise, ignore it.
3. upsert updates an existing customer or adds a new one. delete removes the customer, and does nothing if they don't exist.
4. Customers with no changes stay as they are.
5. Running the same batch again on the output must give the same output.
"""
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql import functions as F


def apply_changes(current: DataFrame, changes: DataFrame) -> DataFrame:
    current_tagged = (
        current
        .withColumn("_op", F.lit("base"))
        .withColumn("_priority", F.lit(1))
    )

    changes_tagged = (
        changes
        .withColumn("_op", F.col("op"))
        .withColumn("_priority", F.lit(0))
    )

    win = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc_nulls_last(), F.col("_priority").desc())

    result = (
        current_tagged.unionByName(changes_tagged, allowMissingColumns=True)
        .withColumn("_rn", F.row_number().over(win))
        .filter((F.col("_rn") == 1) & (F.col("_op") != "delete"))
        .drop("_event_date", "_op", "_priority", "_rn", "op")
    )

    return result