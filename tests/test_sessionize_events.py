from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
from pyspark.testing.utils import assertDataFrameEqual

from de_practice.problems.sessionize_events import sessionize_events

EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("event_at", TimestampType()),
    ]
)

EXPECTED_SCHEMA = StructType(
    [
        StructField("user_id", StringType()),
        StructField("session_number", LongType()),
        StructField("session_start", TimestampType()),
        StructField("session_end", TimestampType()),
        StructField("event_count", LongType()),
    ]
)


@pytest.mark.parametrize(
    "events, expected",
    [
        pytest.param(
            # Rows are deliberately out of time order.
            [
                ("e3", "A", datetime(2026, 1, 1, 11, 0)),
                ("e1", "A", datetime(2026, 1, 1, 9, 0)),
                ("e4", "B", datetime(2026, 1, 1, 9, 5)),
                ("e2", "A", datetime(2026, 1, 1, 9, 10)),
            ],
            [
                ("A", 1, datetime(2026, 1, 1, 9, 0), datetime(2026, 1, 1, 9, 10), 2),
                ("A", 2, datetime(2026, 1, 1, 11, 0), datetime(2026, 1, 1, 11, 0), 1),
                ("B", 1, datetime(2026, 1, 1, 9, 5), datetime(2026, 1, 1, 9, 5), 1),
            ],
            id="happy_path",
        ),
        pytest.param(
            [
                ("e1", "A", datetime(2026, 1, 1, 9, 0, 0)),
                ("e2", "A", datetime(2026, 1, 1, 9, 30, 0)),  # exactly 30 min: same session
                ("e3", "A", datetime(2026, 1, 1, 10, 0, 1)),  # 30 min 1 s: new session
            ],
            [
                ("A", 1, datetime(2026, 1, 1, 9, 0, 0), datetime(2026, 1, 1, 9, 30, 0), 2),
                ("A", 2, datetime(2026, 1, 1, 10, 0, 1), datetime(2026, 1, 1, 10, 0, 1), 1),
            ],
            id="30_minute_boundary",
        ),
        pytest.param(
            # Lasts 60 minutes and crosses midnight, but no single gap exceeds 30 minutes.
            [
                ("e1", "A", datetime(2026, 1, 1, 23, 30)),
                ("e2", "A", datetime(2026, 1, 1, 23, 50)),
                ("e3", "A", datetime(2026, 1, 2, 0, 10)),
                ("e4", "A", datetime(2026, 1, 2, 0, 30)),
            ],
            [
                ("A", 1, datetime(2026, 1, 1, 23, 30), datetime(2026, 1, 2, 0, 30), 4),
            ],
            id="long_session_across_midnight",
        ),
        pytest.param(
            [
                ("e1", "A", datetime(2026, 1, 1, 9, 0)),
                ("e1", "A", datetime(2026, 1, 1, 9, 0)),  # sent twice: counts once
                ("e2", "A", datetime(2026, 1, 1, 9, 0)),  # different event, same time: counts
            ],
            [
                ("A", 1, datetime(2026, 1, 1, 9, 0), datetime(2026, 1, 1, 9, 0), 2),
            ],
            id="duplicates_and_ties",
        ),
        pytest.param(
            [
                ("e1", None, datetime(2026, 1, 1, 9, 0)),
                ("e2", "A", None),
                ("e3", "A", datetime(2026, 1, 1, 9, 0)),
                ("e4", "B", None),
            ],
            [
                ("A", 1, datetime(2026, 1, 1, 9, 0), datetime(2026, 1, 1, 9, 0), 1),
            ],
            id="null_user_or_timestamp",
        ),
        pytest.param([], [], id="empty_input"),
    ],
)
def test_sessionize_events(spark: SparkSession, events: list[tuple], expected: list[tuple]) -> None:
    events_df = spark.createDataFrame(events, EVENTS_SCHEMA)
    expected_df = spark.createDataFrame(expected, EXPECTED_SCHEMA)

    result = sessionize_events(events_df)

    assertDataFrameEqual(result, expected_df)
