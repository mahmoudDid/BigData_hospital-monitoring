# BigData_hospital-monitoring

## Run the stream

Start the stack from the repository root.

```shell
docker compose up -d --build
```

On first use, import `nifi/NiFi_Flow_v2.json` into [NiFi](https://localhost:8443/nifi), enable its controller services and start the process group. The flow consumes `hospital_raw` and publishes to `hospital_admissions`, `hospital_transfers`, `hospital_icu` and `hospital_dlq`. Compose creates the topics and the streaming tables automatically, including on an existing PostgreSQL volume.

To replay a sample from the host, run the producer with Python. On Windows the Python launcher also accepts these commands with `py` in place of `python`.

```shell
python -m pip install -r producer/requirements.txt
python producer/producer.py --limit 100 --rate 10
```

## Spark jobs

**Storage** (`spark/store_nifi_events.py`) saves each Kafka message in `nifi_raw_event` with its original bytes. It then reads each JSON line and writes the project tables in the same transaction.

| Table | Contents |
| --- | --- |
| `processed_event` | One row per accepted event, including event times and the Kafka message and line it came from. |
| `patient` | One row per patient, with demographics from NiFi. |
| `admission` | Admission and discharge details, emergency department times and NiFi’s length of stay in `los_hours`. A transfer or ICU stay can create the admission before its admission event arrives. |
| `transfer`, `icu_stay` | One row per transfer or ICU stay, linked to its patient, admission (when available) and source event. An ED transfer can have a null admission ID. |
| `failed_event` | Dead-letter records and unreadable or invalid lines, with a reason and coordinates linking back to the archived bytes. |

On startup, storage also loads messages saved by the earlier archive-only version into these tables. The load marker commits with the relational writes so replaying the same Kafka offset does not duplicate them.

**Analytics** (`spark/stream_analytics.py`) creates its event-count table at startup and also fills the project's `unit_hourly_metric` table. Both reports group by hour and location, using the admission location, transfer care unit or first ICU care unit as appropriate.

| Table | What it measures |
| --- | --- |
| `nifi_hourly_activity` | Counts arrivals on NiFi's accepted topics by UTC event hour. An event with a readable source and time contributes even if a different field later fails relational storage. The stream uses a one-hour watermark. |
| `unit_hourly_metric` | Counts confirmed admissions, transfers and ICU stays active at any point in each hour. It refreshes from committed hospital records, including late arrivals. |

An ICU stay counts once in each hour it overlaps. A discharge at exactly 11:00 ends its contribution at the 10:00 hour. Open stays count through the latest event time in the dataset. The report attributes each stay to its first ICU unit because the feed does not include a within-stay timeline of ICU unit changes.

Both jobs check for new messages every five seconds and resume from separate checkpoints. To view their logs, run `docker compose logs -f spark-archive spark-analytics`.

## Inspect the results

Open PostgreSQL with the database and user configured in `.env` (the repository defaults are shown below).

```shell
docker compose exec postgres psql -U postgres -d hospital_db
```

```sql
SELECT a.hadm_id, p.subject_id, p.age_group, a.admit_time, a.discharge_time, a.los_hours
FROM admission a JOIN patient p ON p.subject_id = a.subject_id
ORDER BY a.admit_time DESC NULLS LAST LIMIT 10;

SELECT metric_hour, careunit, admissions_count, transfers_count, icu_active_count
FROM unit_hourly_metric
ORDER BY icu_active_count DESC, metric_hour DESC LIMIT 10;

SELECT metric_hour, location, admissions_count, transfers_count, icu_starts_count
FROM nifi_hourly_activity
ORDER BY metric_hour DESC, location LIMIT 10;
```
