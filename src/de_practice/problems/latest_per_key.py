from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def latest_key_per_records(df: DataFrame) -> DataFrame:
    if df.isEmpty():
        raise Warning("Batch is empty.")
    if df.filter(F.col("customer_id").isNull()).count() > 0:
        raise ValueError("null value for customer_id found.")

    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())

    df = df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")

    return df
