""""
Input: both tables have order_id (string), amount (double) and status (string). The tests never repeat an order_id within a table, so assume it's unique in each.

Output columns: order_id, issue

Rules
1. An order only in source gets the issue missing_in_target.
2. An order only in target gets the issue missing_in_source.
3. An order in both, with a different amount or status, gets the issue mismatch. It appears once, even if both columns differ.
4. Null compared with null counts as equal. Null compared with a value is a mismatch.
5. Orders that match completely don't appear in the output.
6. An order that exists with null amount and status is still present, not missing.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MISSING_IN_SOURCE = "missing_in_source"
MISSING_IN_TARGET = "missing_in_target"
MISMATCH = "mismatch"

def reconcile_orders(source: DataFrame, target: DataFrame) -> DataFrame:

    missing_target_orders = (
        source.alias("s")
                .join(
                    target.alias("t"),
                    on=F.col("s.order_id") == F.col("t.order_id"),
                    how="left_anti"
                )
                .withColumn("issue", F.lit(MISSING_IN_TARGET))
                .select(
                    F.col("s.order_id").alias("order_id"),
                    "issue"
                )
    )

    missing_source_orders = (
        target.alias("t")
                .join(
                    source.alias("s"),
                    on=F.col("s.order_id") == F.col("t.order_id"),
                    how="left_anti"
                )
                .withColumn("issue", F.lit(MISSING_IN_SOURCE))
                .select(
                    F.col("t.order_id").alias("order_id"),
                    "issue"
                )
    )

    mismatched_orders = (
        source.alias("s")
        .join(
            target.alias("t"),
            on=F.col("s.order_id") == F.col("t.order_id"),
            how="inner"
        )
        .withColumn("issue",
                    F.when(~(F.col("s.amount").eqNullSafe(F.col("t.amount"))) | ~(F.col("s.status").eqNullSafe(F.col("t.status"))), F.lit(MISMATCH))
                    )
        .filter(F.col("issue") == F.lit(MISMATCH))
        .select(
            F.col("s.order_id").alias("order_id"),
            "issue"
        )
    )

    result = (
        missing_source_orders.unionByName(missing_target_orders).unionByName(mismatched_orders)
    )

    return result

# Simpler approach: one full outer join instead of three joins
# 1. Full outer join source and target on order_id. This keeps matched,
#    source-only and target-only orders together in one DataFrame.
# 2. Assign the issue with a single when chain:
#    - target's order_id is null -> missing_in_target
#    - source's order_id is null -> missing_in_source
#    - amount or status differ (null-safe comparison) -> mismatch
#    - anything else gets no issue (null)
# 3. Keep only the rows that have an issue.
# 4. Take order_id from whichever side has it, since one side can be null.
#
# Why it's simpler: the logic lives in one place, and large tables usually need
# fewer scans and shuffles.
# Watch out: detect missing orders from the order_id columns, not from amount or
# status. Otherwise an all-null row looks missing (rule 6).
