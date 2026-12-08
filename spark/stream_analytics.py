"""Publish hourly event counts and care-unit activity to PostgreSQL."""

import os
from contextlib import closing

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F


VALID_TOPICS = "hospital_admissions,hospital_transfers,hospital_icu"
EVENT_SCHEMA = """
    event_source STRING, event_time TIMESTAMP, careunit STRING,
    admission_location STRING, first_careunit STRING
"""
UPSERT_ACTIVITY = """
    INSERT INTO nifi_hourly_activity (
        metric_hour, location, admissions_count, transfers_count, icu_starts_count
    ) VALUES %s
    ON CONFLICT (metric_hour, location) DO UPDATE SET
        admissions_count = EXCLUDED.admissions_count,
        transfers_count = EXCLUDED.transfers_count,
        icu_starts_count = EXCLUDED.icu_starts_count
"""

# Each ICU stay contributes once to every hour it overlaps, attributed to its
# first care unit. An open stay contributes through the latest observed event.
REFRESH_UNIT_METRICS = """
    WITH activity AS (
        SELECT date_trunc('hour', a.admit_time) AS hour,
               a.admission_location AS location, 'admission' AS kind
        FROM admission a
        WHERE a.source_event_id IS NOT NULL AND a.admit_time IS NOT NULL

        UNION ALL
        SELECT date_trunc('hour', e.event_time), t.careunit, 'transfer'
        FROM transfer t
        JOIN processed_event e ON e.event_id = t.source_event_id
        WHERE e.event_time IS NOT NULL

        UNION ALL
        SELECT hours.hour, s.first_careunit, 'icu'
        FROM icu_stay s
        CROSS JOIN LATERAL generate_series(
            date_trunc('hour', s.icu_in_time),
            date_trunc('hour', COALESCE(s.icu_out_time - INTERVAL '1 microsecond',
                                       (SELECT MAX(event_time) FROM processed_event))),
            INTERVAL '1 hour'
        ) AS hours(hour)
        WHERE s.icu_out_time IS NULL OR s.icu_out_time > s.icu_in_time
    ), totals AS (
        SELECT hour, COALESCE(NULLIF(trim(location), ''), 'Unknown') AS careunit,
               COUNT(*) FILTER (WHERE kind = 'admission') AS admissions,
               COUNT(*) FILTER (WHERE kind = 'transfer') AS transfers,
               COUNT(*) FILTER (WHERE kind = 'icu') AS active_stays
        FROM activity
        GROUP BY hour, COALESCE(NULLIF(trim(location), ''), 'Unknown')
    ), saved AS (
        INSERT INTO unit_hourly_metric
            (metric_hour, careunit, admissions_count, transfers_count, icu_active_count,
             stream_calculated)
        SELECT hour, careunit, admissions, transfers, active_stays, TRUE FROM totals
        ON CONFLICT (metric_hour, careunit) DO UPDATE SET
            admissions_count = EXCLUDED.admissions_count,
            transfers_count = EXCLUDED.transfers_count,
            icu_active_count = EXCLUDED.icu_active_count,
            stream_calculated = TRUE
    )
    DELETE FROM unit_hourly_metric m
    WHERE m.stream_calculated AND NOT EXISTS (
        SELECT 1 FROM totals t WHERE t.hour = m.metric_hour AND t.careunit = m.careunit
    )
"""


def refresh_unit_metrics(previous_count):
    # Ingestion commits a processed_event and its related records together.
    # Check even when Kafka is idle so the last committed batch is included.
    with closing(psycopg2.connect("")) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM processed_event")
            event_count = cursor.fetchone()[0]
            if event_count != previous_count:
                cursor.execute(REFRESH_UNIT_METRICS)
            return event_count


def hourly_activity(messages):
    # NiFi writes one compact JSON object per line of a Kafka value.
    lines = messages.select(
        F.explode(F.split(F.col("value").cast("string"), r"\r?\n")).alias("line")
    )
    events = lines.select(
        F.from_json(
            "line", EVENT_SCHEMA, {"timestampFormat": "yyyy-MM-dd HH:mm:ss"}
        ).alias("event")
    ).select("event.*")

    source = F.col("event_source")
    location = F.trim(
        F.when(source == "admissions", F.col("admission_location"))
        .when(source == "transfers", F.col("careunit"))
        .when(source == "icustays", F.col("first_careunit"))
    )
    events = (
        events.where(
            F.col("event_time").isNotNull()
            & source.isin("admissions", "transfers", "icustays")
        )
        .withColumn("location", F.when(F.length(location) > 0, location).otherwise("Unknown"))
        .withWatermark("event_time", "1 hour")
    )
    return (
        events.groupBy(F.window("event_time", "1 hour"), "location")
        .agg(
            F.count(F.when(source == "admissions", 1)).alias("admissions_count"),
            F.count(F.when(source == "transfers", 1)).alias("transfers_count"),
            F.count(F.when(source == "icustays", 1)).alias("icu_starts_count"),
        )
        .select(
            F.col("window.start").alias("metric_hour"), "location",
            "admissions_count", "transfers_count", "icu_starts_count",
        )
    )


def save_activity(batch, _batch_id):
    # Update mode supplies the full count for every changed hour/location.
    # Replaying a committed batch after a driver failure writes the same totals.
    rows = batch.select(
        F.col("metric_hour").cast("long"), "location",
        "admissions_count", "transfers_count", "icu_starts_count",
    ).toLocalIterator()
    with closing(psycopg2.connect("")) as connection:
        with connection, connection.cursor() as cursor:
            execute_values(
                cursor, UPSERT_ACTIVITY, rows,
                template="(to_timestamp(%s), %s, %s, %s, %s)", page_size=500,
            )


def main():
    # unit_hourly_metric comes from the project schema. The stream creates its
    # event-count table and marks which unit metrics it has calculated.
    with closing(psycopg2.connect("")) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS nifi_hourly_activity (
                    metric_hour TIMESTAMPTZ NOT NULL,
                    location TEXT NOT NULL,
                    admissions_count BIGINT NOT NULL,
                    transfers_count BIGINT NOT NULL,
                    icu_starts_count BIGINT NOT NULL,
                    PRIMARY KEY (metric_hour, location)
                );
                ALTER TABLE unit_hourly_metric
                    ADD COLUMN IF NOT EXISTS stream_calculated BOOLEAN NOT NULL DEFAULT FALSE;
            """)
    spark = (
        SparkSession.builder.appName("hospital-stream-analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        messages = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
            .option("subscribe", os.getenv("ANALYTICS_TOPICS", VALID_TOPICS))
            .option("startingOffsets", "earliest")
            .load()
        )
        query = (
            hourly_activity(messages).writeStream.foreachBatch(save_activity)
            .queryName("hospital_hourly_activity")
            .trigger(processingTime="5 seconds")
            .outputMode("update")
            .option(
                "checkpointLocation",
                os.getenv("ANALYTICS_CHECKPOINT_DIR", "/opt/spark-apps/checkpoints/analytics"),
            )
            .start()
        )
        previous_count = None
        while True:
            previous_count = refresh_unit_metrics(previous_count)
            if query.awaitTermination(5):
                break
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
