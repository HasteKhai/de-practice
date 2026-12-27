"""
Rules
1. Only orders with status == "completed" count as activity.
2. A customer is inactive if their last completed order is more than 90 days before as_of, or if they have no completed orders at all.
3. If a customer never ordered, last_order_date and days_inactive are both null.
4. Ignore customers whose signup_date is after as_of.
5. Ignore orders whose customer_id isn't in customers.
6. Return one row per inactive customer.
"""

from pyspark.sql import DataFrame
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def find_inactive_customers(customers: DataFrame, orders: DataFrame, as_of: date) -> DataFrame:

    completed_orders = orders.filter(F.col("status") == "completed")
    ignore_late_signup_customers = customers.filter(F.col("signup_date") <= F.lit(as_of))
    customers_with_completed_orders = ignore_late_signup_customers.join(completed_orders, on="customer_id", how="left") \
                                                        .drop(completed_orders["customer_id"])

    w = Window.partitionBy("customer_id").orderBy(F.col("order_date").desc_nulls_last())
    inactive_customers = customers_with_completed_orders.withColumn("rn", F.row_number().over(w)) \
                          .filter(F.col("rn") == 1) \
                          .drop("rn") \
                          .withColumn("days_inactive", F.date_diff(F.lit(as_of), F.col("order_date"))) \
                          .select(
                              F.col("customer_id"),
                              F.col("order_date").alias("last_order_date"),
                              F.col("days_inactive")
                          ) \
                          .filter((F.col("days_inactive") > 90) | F.col("days_inactive").isNull())

    return inactive_customers