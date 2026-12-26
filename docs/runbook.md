# Runbook: running NexusFlow natively

Everything runs as ordinary user processes on one machine. No Docker, WSL or administrator rights.
`python -m nexusflow.stack` replaces `docker compose`.

## 1. One-time setup

| Prerequisite | Tested version | Notes |
|---|---|---|
| Python | 3.12 | one virtual environment for every component |
| Java | 21 (17+ works) | Kafka and Spark; found via `JAVA_HOME`, else `C:\Program Files\Java\jdk-21` |
| PostgreSQL server binaries | 13.23 | only `initdb`, `pg_ctl`, `postgres` are used; set `PG_BIN` to their folder if needed. A machine-wide PostgreSQL service is left alone: NexusFlow runs its own cluster on port 15432 |
| Node | 20+ (24 tested) | building the dashboard |

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements/platform.lock.txt
python scripts/init_env.py

# Kafka 3.9.1 (verify against Apache's published SHA-512 before extracting)
mkdir -p tools && cd tools
curl -fLO https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
curl -fLO https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz.sha512
sha512sum kafka_2.13-3.9.1.tgz        # must equal the value in the .sha512 file
tar -xzf kafka_2.13-3.9.1.tgz && mv kafka_2.13-3.9.1 kafka && cd ..

.venv/Scripts/python -m nexusflow.stack init
```

`stack init` is idempotent. It:

1. creates `data/` (lake, checkpoints, MLflow artifacts, temp, logs);
2. runs `initdb` for a PostgreSQL cluster in `data/postgres` (password from `.env`, scram-sha-256,
   listening on 127.0.0.1:15432 only);
3. formats Kafka's KRaft storage in `data/kafka/logs`;
4. compiles `infra/hadoop-windows` into a jar (Windows only; see design decision D14);
5. downloads the Spark Kafka connector jars from Maven Central into `tools/spark-jars`, checking
   each against Maven's SHA-1.

## 2. Daily operation

```bash
python -m nexusflow.stack up                  # core: postgres, kafka
python -m nexusflow.stack up streaming        # Spark Structured Streaming (needs core)
python -m nexusflow.stack up orchestration    # Prefect server + scheduled flows
python -m nexusflow.stack up app              # FastAPI backend + dashboard
python -m nexusflow.stack up all
python -m nexusflow.stack status              # state, port, memory per service
python -m nexusflow.stack logs spark-streaming -n 100
python -m nexusflow.stack down                # everything (or name a group/service)
python -m nexusflow.bootstrap                 # databases + Kafka topics (idempotent)
```

| Group | Services | Memory (measured) |
|---|---|---|
| core | postgres (127.0.0.1:15432), kafka (127.0.0.1:19092) | ~60 MB + ~230–320 MB |
| streaming | spark-streaming (Spark UI 127.0.0.1:14040) | ~0.9–1.0 GB |
| orchestration | prefect (127.0.0.1:14200), flows | see docs/orchestration.md |
| app | api (127.0.0.1:18000) | see docs/api.md |

Logs: `data/run/<service>.log` (Kafka's own logs in `data/run/kafka-logs/`). Supervised services
(`spark-streaming`, `flows`, `api`) restart automatically after a crash, with a back-off of 5–60 s; the
supervisor's lines start with `[supervisor]`.

## 3. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `stack up` hangs in a terminal | A child inherited the terminal's pipe. Fixed for `pg_ctl`; if it recurs, check that new services redirect stdin/stdout/stderr |
| `HADOOP_HOME and hadoop.home.dir are unset` in a Spark log | Usually a warning only. If a job fails with it, the shim jar is missing or not on the class path: rerun `stack init` |
| Kafka stops with `AccessDeniedException` on a `.log`/`.index` file | Windows cannot delete memory-mapped segments (upstream issue). `stack down kafka && stack up kafka`; data is kept |
| `CERTIFICATE_VERIFY_FAILED` from pip or Python downloads | An antivirus or proxy inspects HTTPS. Python and pip use the Windows certificate store, so trust its root there |
| Out of disk on C: | All state, temp files and caches go to the repository's drive (`TEMP`/`TMP` point to `data/tmp` for every service) |
| Port already in use | Ports are configurable in `.env` (`POSTGRES_PORT`, `API_PORT`, `PREFECT_PORT`, `SPARK_UI_PORT`); Kafka's are in `nexusflow/stack.py` |

## 4. Resetting

`python -m nexusflow.stack down`, then delete `data/` (all databases, topics, lake data and models)
and run `stack init` again. Deleting only `data/checkpoints/<query>` makes that Spark query
reprocess Kafka from the earliest retained offset.
