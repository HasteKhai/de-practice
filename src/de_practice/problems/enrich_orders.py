"""
Rules
1. Every order must appear in the output exactly once. You can't lose orders or create extra ones.
2. If an order has no matching customer, set region to "UNKNOWN".
3. Output columns are order_id, customer_id, amount, region.

What to watch for
- Decide which join type keeps rule 1 true.
- Rule 1 says "exactly once." Think about what happens if customers has the same customer_id twice. Try to have a test for this by minute 30, or record it under # Known gaps:.
- Think about what should happen to an order whose customer_id is null.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def enrich_orders(orders: DataFrame, customers: DataFrame) -> DataFrame:
    customers = customers.dropDuplicates()


    columns = ["order_id", "customer_id", "amount", "region"]
    df = (orders
          .join(customers, on="customer_id", how="left")
          .withColumn("region", F.coalesce(F.col("region"), F.lit("UNKNOWN")))
          .select(*columns)
     )

    return df