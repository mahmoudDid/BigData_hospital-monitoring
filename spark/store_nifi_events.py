"""Store NiFi messages and their hospital records in PostgreSQL."""

import json
import os
from collections import defaultdict
from contextlib import closing

import psycopg2
from pyspark.sql import SparkSession, functions as F


DEFAULT_TOPICS = "hospital_admissions,hospital_transfers,hospital_icu,hospital_dlq"


def store_event(cursor, event):
    """Insert one accepted event, then its patient, admission and clinical details."""
    source = event["event_source"]
    if source not in ("admissions", "transfers", "icustays"):
        raise ValueError("Unknown event_source")
    required = ["subject_id", "event_type", "event_time"]
    if source == "admissions":
        required += ["hadm_id", "admittime"]
    elif source == "transfers":
        required += ["transfer_id"]
        if event["event_type"] != "ed":
            required += ["hadm_id"]
    else:
        required += ["hadm_id", "stay_id", "icu_intime"]
    for field in required:
        if event[field] is None:
            raise ValueError(f"Missing {field} for {source}")

    cursor.execute("""
        INSERT INTO processed_event (
            event_source, event_type, event_time, event_end_time, subject_id, hadm_id,
            transfer_id, stay_id, original_time_hours, ingest_time, produce_seq,
            kafka_topic, kafka_partition, kafka_offset, record_index
        ) VALUES (
            %(event_source)s, %(event_type)s, %(event_time)s, %(event_end_time)s,
            %(subject_id)s, %(hadm_id)s, %(transfer_id)s, %(stay_id)s, %(original_event_time)s,
            %(ingest_time)s, %(producer_seq)s, %(kafka_topic)s, %(kafka_partition)s,
            %(kafka_offset)s, %(record_index)s
        ) RETURNING event_id
    """, event)
    event["event_id"] = cursor.fetchone()[0]

    cursor.execute("""
        INSERT INTO patient (subject_id, gender, anchor_age, anchor_year, age_group)
        VALUES (%(subject_id)s, %(gender)s, %(anchor_age)s, %(anchor_year)s, %(age_group)s)
        ON CONFLICT (subject_id) DO UPDATE SET
            gender = COALESCE(EXCLUDED.gender, patient.gender),
            anchor_age = COALESCE(EXCLUDED.anchor_age, patient.anchor_age),
            anchor_year = COALESCE(EXCLUDED.anchor_year, patient.anchor_year),
            age_group = COALESCE(NULLIF(EXCLUDED.age_group, 'unknown'), patient.age_group, 'unknown')
    """, event)

    # A transfer or ICU stay can supply admission details before the admission event.
    # Only an admission event can set its source_event_id or revise a confirmed admission.
    if event["hadm_id"] is not None:
        event["admission_event_id"] = event["event_id"] if source == "admissions" else None
        cursor.execute("""
            INSERT INTO admission (
                hadm_id, subject_id, source_event_id, admit_time, discharge_time, admission_type,
                admission_location, discharge_location, ed_register_time, ed_out_time, los_hours
            ) VALUES (
                %(hadm_id)s, %(subject_id)s, %(admission_event_id)s, %(admittime)s, %(dischtime)s,
                %(admission_type)s, %(admission_location)s, %(discharge_location)s,
                %(edregtime)s, %(edouttime)s, %(los_hours)s
            ) ON CONFLICT (hadm_id) DO UPDATE SET
                subject_id = EXCLUDED.subject_id,
                source_event_id = EXCLUDED.source_event_id,
                admit_time = COALESCE(EXCLUDED.admit_time, admission.admit_time),
                discharge_time = COALESCE(EXCLUDED.discharge_time, admission.discharge_time),
                admission_type = COALESCE(EXCLUDED.admission_type, admission.admission_type),
                admission_location = COALESCE(EXCLUDED.admission_location, admission.admission_location),
                discharge_location = COALESCE(EXCLUDED.discharge_location, admission.discharge_location),
                ed_register_time = COALESCE(EXCLUDED.ed_register_time, admission.ed_register_time),
                ed_out_time = COALESCE(EXCLUDED.ed_out_time, admission.ed_out_time),
                los_hours = COALESCE(EXCLUDED.los_hours, admission.los_hours)
            WHERE admission.source_event_id IS NULL OR EXCLUDED.source_event_id IS NOT NULL
        """, event)

    if source == "transfers":
        cursor.execute("""
            INSERT INTO transfer (
                transfer_id, subject_id, hadm_id, source_event_id, careunit,
                transfer_event_type, transfer_in_time, transfer_out_time
            ) VALUES (
                %(transfer_id)s, %(subject_id)s, %(hadm_id)s, %(event_id)s, %(careunit)s,
                COALESCE(%(transfer_eventtype)s, %(event_type)s), %(transfer_intime)s, %(transfer_outtime)s
            ) ON CONFLICT (transfer_id) DO UPDATE SET
                (subject_id, hadm_id, source_event_id, careunit, transfer_event_type, transfer_in_time, transfer_out_time) =
                (EXCLUDED.subject_id, EXCLUDED.hadm_id, EXCLUDED.source_event_id, EXCLUDED.careunit,
                 EXCLUDED.transfer_event_type, EXCLUDED.transfer_in_time, EXCLUDED.transfer_out_time)
        """, event)
    elif source == "icustays":
        cursor.execute("""
            INSERT INTO icu_stay (
                stay_id, subject_id, hadm_id, source_event_id, first_careunit,
                last_careunit, icu_in_time, icu_out_time, icu_los_days
            ) VALUES (
                %(stay_id)s, %(subject_id)s, %(hadm_id)s, %(event_id)s, %(first_careunit)s,
                %(last_careunit)s, %(icu_intime)s, %(icu_outtime)s, %(icu_los_days)s
            ) ON CONFLICT (stay_id) DO UPDATE SET
                (subject_id, hadm_id, source_event_id, first_careunit, last_careunit, icu_in_time, icu_out_time, icu_los_days) =
                (EXCLUDED.subject_id, EXCLUDED.hadm_id, EXCLUDED.source_event_id, EXCLUDED.first_careunit,
                 EXCLUDED.last_careunit, EXCLUDED.icu_in_time, EXCLUDED.icu_out_time, EXCLUDED.icu_los_days)
        """, event)


def normalize_message(cursor, topic, partition, offset, payload):
    # NiFi can publish several JSON objects in one Kafka message.
    lines = bytes(payload or b"").splitlines()
    records = [(i, line) for i, line in enumerate(lines) if line.strip()]
    for index, line in records or [(0, b"")]:
        cursor.execute("SAVEPOINT event_line")
        try:
            data = json.loads(line)
            if not isinstance(data, dict):
                raise ValueError("Expected a JSON object")
            if topic == "hospital_dlq":
                raise ValueError(data.get("dlq_reason") or "Routed to hospital_dlq by NiFi")

            # Optional NiFi fields become SQL NULL if absent.
            event = defaultdict(lambda: None, data)
            event.update(kafka_topic=topic, kafka_partition=partition, kafka_offset=offset, record_index=index)
            store_event(cursor, event)
        except (ValueError, psycopg2.DataError, psycopg2.IntegrityError) as error:
            cursor.execute("ROLLBACK TO SAVEPOINT event_line")
            # JSONB can hold the parsed record or a readable string for invalid input.
            # nifi_raw_event always holds the original bytes, including binary DLQ values.
            readable = line.decode("utf-8", errors="backslashreplace").replace("\x00", r"\x00")
            cursor.execute("SELECT pg_input_is_valid(%s, 'jsonb')", (readable,))
            original_payload = readable if cursor.fetchone()[0] else json.dumps(readable)
            reason = str(error).replace("\x00", r"\x00")
            cursor.execute("""
                INSERT INTO failed_event (
                    original_payload, error_reason, status, kafka_topic, kafka_partition, kafka_offset, record_index
                ) VALUES (%s::jsonb, %s, 'failed', %s, %s, %s, %s)
            """, (original_payload, reason, topic, partition, offset, index))
        cursor.execute("RELEASE SAVEPOINT event_line")

    cursor.execute("""
        UPDATE nifi_raw_event SET normalized_at = CURRENT_TIMESTAMP
        WHERE kafka_topic = %s AND kafka_partition = %s AND kafka_offset = %s
    """, (topic, partition, offset))


def backfill_archive():
    """Load messages saved by the earlier archive-only job, including expired Kafka data."""
    with closing(psycopg2.connect("")) as connection:
        while True:
            with connection, connection.cursor() as cursor:
                cursor.execute("""
                    SELECT kafka_topic, kafka_partition, kafka_offset, payload FROM nifi_raw_event
                    WHERE normalized_at IS NULL ORDER BY kafka_topic, kafka_partition, kafka_offset
                    LIMIT 100 FOR UPDATE
                """)
                messages = cursor.fetchall()
                if not messages:
                    return
                for message in messages:
                    normalize_message(cursor, *message)


def store_batch(batch, _batch_id):
    with closing(psycopg2.connect("")) as connection:
        with connection, connection.cursor() as cursor:
            for row in batch.toLocalIterator():
                cursor.execute("""
                    INSERT INTO nifi_raw_event
                        (kafka_topic, kafka_partition, kafka_offset, kafka_timestamp, kafka_key, payload)
                    VALUES (%s, %s, %s, to_timestamp(%s / 1000.0), %s, %s)
                    ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
                    RETURNING kafka_offset
                """, tuple(row))
                # The archive and all relational writes commit together. A retried offset is already complete.
                if cursor.fetchone() is not None:
                    normalize_message(cursor, row.topic, row.partition, row.offset, row.value)


def main():
    backfill_archive()
    spark = SparkSession.builder.appName("StoreNiFiEvents").getOrCreate()
    try:
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
            .option("subscribe", os.getenv("RAW_TOPICS", DEFAULT_TOPICS))
            .option("startingOffsets", "earliest")
            .load()
        )
        records = kafka.select("topic", "partition", "offset", F.unix_millis("timestamp"), "key", "value")
        query = (
            records.writeStream.queryName("archive_nifi_events")
            .trigger(processingTime="5 seconds")
            .option("checkpointLocation", os.getenv("RAW_CHECKPOINT_DIR", "/opt/spark-apps/checkpoints/raw"))
            .foreachBatch(store_batch)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
