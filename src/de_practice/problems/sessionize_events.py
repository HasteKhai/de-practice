"""
Rules
1. A new session starts when more than 30 minutes have passed since the user's previous event. A gap of exactly 30 minutes stays in the same session.
2. session_number starts at 1 for each user and increases over time.
3. An event sent twice (same event_id) counts once. Assume the duplicate rows are identical.
4. Ignore events with a null user_id or null event_at.
5. Input rows can arrive in any order.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def sessionize_events(events: DataFrame) -> DataFrame:
    cleaned_events = (
        events.dropDuplicates()
            .filter(F.col("user_id").isNotNull() & F.col("event_at").isNotNull())
    )

    w = Window.partitionBy("user_id").orderBy(F.col("event_at"), F.col("event_id"))

    session_number_w = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    result = (
        cleaned_events
        .withColumn("prev_event_at", F.lag("event_at").over(w))
        .withColumn("is_new_session", F.when(F.col("event_at") > F.col("prev_event_at") + F.expr("INTERVAL 30 MINUTES"), 1).otherwise(0))
        .withColumn("session_number", F.sum("is_new_session").over(session_number_w) + 1)
        .groupBy("user_id", "session_number")
        .agg(
            F.count("event_id").alias("event_count"),
            F.max("event_at").alias("session_end"),
            F.min("event_at").alias("session_start"),
        )
        .select(
            "user_id",
            "session_number",
            "session_start",
            "session_end",
            "event_count",
        )
    )
    return result