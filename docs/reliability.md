# End-to-end workflow and reliability

## Version 3 (27 December 2026)

On a separate installation with generated data, so that no generated record reached the live one:

| Failure | Result |
|---|---|
| PostgreSQL stopped | pages answered 503 and worked again 0.5 s after the restart, predictions after 2.4 s, Spark's progress records after 30.6 s |
| Kafka stopped while producing | 2,973 records sent during the outage, all delivered; Spark caught up in 76.7 s |
| Model files removed | scoring answered 503, the other pages kept working; scoring recovered in 6.6 s |
| Bad-data surge | 1,804 bad records quarantined within 62 s; the check failed at 19 % bad records and raised an alert. Over the whole day the rate was 2.2 % |
| Spark killed mid-batch | no record lost or stored twice; the whole test took 122 s |
| Bad model in service | rolled back and restored through the API |

The 11-step workflow below (`scripts/e2e.py`) also passed again: 11 of 11.

On the live installation `scripts/verify_live.py` cut the connection to the source and restarted Spark: 52 missed edits
were fetched, none lost, none stored twice. The live database also crashed once unplanned, when a test command that
ran too long was killed. PostgreSQL recovered from its log, all 1,236,970 events were there once, and
ingestion, Spark and the API reconnected without help.

Two real gaps followed the same day: 48 minutes in which the live system was shut down, and 76 minutes in which the laptop
slept. Both times the missed edits were fetched after the restart, the second time within three minutes. Checked in Silver from 10:00 to 13:13 UTC:
29,453 edits, every one of the 193 minutes has at least 117 of them, none is stored twice.

Faults these runs found, all fixed and tested:

| Fault | Fix |
|---|---|
| One new installation in 64 failed: the random Kafka cluster id began with "-" and was read as an option | such ids are not used |
| The synthetic quickstart stopped at the purchase model, which since version 3 needs more history | 30 generated days and a separate training setup |
| A bad-data surge during a large import raised no alert: the hourly rate was diluted from 40 % to 2 % | the hour is judged by its worst 10 minutes per origin |

# Version 2

All results below were measured on 2026-12-26 on the development machine (Ryzen 5 PRO 2500U, 7 GB
RAM, Windows 10, everything native) with the platform running. Raw reports:
`benchmarks/results/e2e.json` and `benchmarks/results/reliability.json`.

## 1. The 11-step workflow (`scripts/e2e.py`)

One command drives the whole platform with fresh data and checks every step against real results:

| # | Step | Check | Time |
|---|---|---|---|
| 1 | Services running, bootstrap | PostgreSQL, Kafka, Spark up; databases and topics exist | 3.4 s |
| 2 | Generate 6,000 events with injected faults, publish to Kafka | every record delivered | 2.9 s |
| 3 | Spark streams Bronze, Silver, Quarantine | all three queries reach Kafka's end offsets | 150.9 s |
| 4 | Incremental warehouse load | no duplicate `event_id` | 4.8 s |
| 5 | Data-quality checks | results recorded | 0.5 s |
| 6 | dbt build | 21 models, 59 tests pass | 28.5 s |
| 7 | Feast apply and materialize | online store refreshed | 17.2 s |
| 8 | Train, evaluate, register both models | new versions registered; promoted only if better (they were not: the v2 champions held) | 111.3 s |
| 9 | Serve predictions through the API | a takeover-style payment is sent to review with reasons | 6.5 s |
| 10 | Monitoring | drift reports, live scoring connected (342 payments scored), alerts listed | 2.5 s |
| 11 | Dashboard | pages served; predictions logged since publishing | 2.8 s |

**Result: 11/11 steps passed in 331 s.** Step 3 dominates: Spark in local mode on a laptop CPU, with
Python validation in every Silver and Quarantine micro-batch.

## 2. Failure scenarios (`scripts/reliability.py`)

| Scenario | What happens | Measured |
|---|---|---|
| **PostgreSQL down** | `/health` reports `degraded`; analytics endpoints return `503 warehouse database unavailable; retry shortly`; the warehouse load raises the error the Prefect task retries; after restart the API serves again without a restart of its own, and Spark's progress recorder reconnects | analytics recovered 0.4 s and predictions 8.1 s after PostgreSQL was back; Spark progress recorded again after 25.4 s |
| **Kafka down while producing** | the live feed marks itself disconnected; records produced during the outage are buffered by the idempotent producer and delivered when the broker returns; the Spark job is restarted by its supervisor and catches up from its checkpoint | disconnect seen in 0.3 s; 2,960 records sent during the outage, 0 undelivered; reconnected 0.3 s after restart; Spark caught up in 61 s |
| **Champion model unloadable** (its artifact removed, API restarted) | `/predict/fraud` returns `503 model unavailable: …` while analytics keep working; once the artifact is back the next request loads it | recovered 4.8 s after the artifact returned |
| **Bad-data surge** (40 % missing fields, 10 % invalid timestamps) | records quarantined with reasons; the 1-hour invalid-rate check fails and raises an alert, so the warehouse pipeline stops before dbt | 1,878 records quarantined within 94 s; invalid rate 31.3 % in the last hour (fail) vs 3.0 % over 24 h (warn) |
| **Spark hard kill mid-batch** (`tests/integration/test_streaming_recovery.py`) | supervisor restarts the job from its checkpoints | no record lost or duplicated in the committed Bronze, Silver and Quarantine output (read through Spark's commit log); recovered in 143 s |

## 3. Defects these tests found (all fixed)

| Found by | Defect | Fix |
|---|---|---|
| PostgreSQL scenario | Spark's progress recorder kept one connection; after a database restart it silently stopped recording, freezing the pipeline-health page | reconnect on failure |
| PostgreSQL scenario (after a benchmark exposed it) | Feast's online store keeps a single connection: after a database restart every prediction failed until the API was restarted | rebuild the Feast client once on a lost connection; the scenario now also requires predictions to recover |
| PostgreSQL scenario | `/health` waited on MLflow's retries against the same downed database and timed out | skip registry checks when PostgreSQL is down |
| Kafka scenario | the live feed kept reporting "connected" while the broker was gone (the client retries silently) | error callback plus a metadata probe every 10 s |
| Bad-data scenario | a surge was diluted by a day of good data, so the 24-hour invalid-rate check never failed | additional 1-hour window |
| Hard-kill test | the test killed the supervisor too (a venv's `python.exe` is a launcher that starts the real interpreter as a child) | kill only the job's own process tree |
| Hard-kill test | quarantine directories were keyed by batch id only; a checkpoint reset would have overwritten older data | directories keyed by streaming query id |

## 4. Not covered

- Disk-full and memory-exhaustion behaviour was observed informally during development (Docker
  phase) but is not part of the scripted scenarios.
- Network partitions between services cannot occur on a single machine.
- Kafka on Windows cannot delete topics or retention-expired segments while running (upstream
  limitation); this is documented in the runbook rather than tested, because it takes the broker down.
