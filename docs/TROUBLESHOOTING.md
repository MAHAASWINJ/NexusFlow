# Troubleshooting

Start with `python -m nexusflow.stack status` (each service's state, port and memory) and
`python -m nexusflow.stack logs <service> -n 100`. The logs are in `data/run/<service>.log`. Every
entry below was hit and fixed during development.

## Setup

| Symptom | Cause | Fix |
|---|---|---|
| `prerequisites: Java 17+ not found` | No JDK where NexusFlow looks: `JAVA_HOME`, `java` on PATH, standard JDK folders | Install a JDK (see [LOCAL_SETUP.md](LOCAL_SETUP.md)) or set `JAVA_HOME`. On Windows, Oracle's `javapath` launcher is skipped because it is not a JDK |
| `PostgreSQL tool initdb not found` | The server binaries are not in a standard location | Set `PG_BIN` to the folder that holds `initdb` and `pg_ctl` |
| `Kafka not found in tools/kafka` | `stack init` ran before the download | `python -m nexusflow.stack fetch` |
| `checksum mismatch` during `stack fetch` | A truncated download, or a proxy altering it | Rerun. The bad file is deleted. If it repeats, download through another network |
| `certificate has expired` although the site opens in a browser (Windows) | Windows kept an old intermediate certificate that Python prefers | Fixed on 28 December 2026: only root certificates are read from the Windows store |
| `CERTIFICATE_VERIFY_FAILED` (pip, downloads) | An antivirus or proxy inspects HTTPS and re-signs it | Trust its root certificate: the OS store for pip (`pip --use-feature=truststore`), `NODE_OPTIONS=--use-system-ca` for npm. Never disable verification |
| `secret is unset or still the CHANGE_ME placeholder` at start | `.env` was copied by hand from `.env.example` | `python scripts/init_env.py --force` *before* `stack init` (an existing cluster keeps its old password) |
| Port already in use | Another program uses 15432, 18000, 14200 or 14040 | Change `POSTGRES_PORT`, `API_PORT`, `PREFECT_PORT` or `SPARK_UI_PORT` in `.env`. Kafka's ports are in `nexusflow/stack.py` |
| Out of disk on the system drive | Temp files default to the OS temp folder | Every service already puts temp files, Spark spill, Kafka logs and the lake under `data/`. Keep the repository on a drive with about 10 GB free |

## Running

| Symptom | Cause | Fix |
|---|---|---|
| `quickstart` waits long at "waiting for Spark" | First micro-batches on a slow machine; 30 s trigger | It prints progress every 20 s. More than 10 minutes without progress: check `stack logs spark-streaming` |
| Spark: `Python worker exited unexpectedly` or very slow batches on Windows | Each Python task starts a worker (~3 s) | Keep `VALIDATION_PARTITIONS=0`, which coalesces to one partition per core ([ADR 0008](adr/0008-coalesce-before-python-validation.md)) |
| `HADOOP_HOME and hadoop.home.dir are unset` | Spark on Windows without winutils | Only a warning. If a job fails with it, rerun `stack init`, which rebuilds the file-system shim |
| Kafka stops with `AccessDeniedException` (Windows) | Windows cannot rename memory-mapped segments | `stack down kafka && stack up kafka`; data is kept. Never delete topics while Kafka runs |
| A distributed-profile broker shuts its log directory after a hard kill (Windows) | Partitions without a topic id are treated as stray, and the rename fails | Start it with `stack up kafka-N`, which first moves such partitions aside ([distributed.md](distributed.md)) |
| `train_purchase`: `labelled snapshots … are too few to train and test on` | Not enough history: a week is left out before validation and again before the test | With generated data, 30 days (`scripts/quickstart.py --synthetic`). With real data, the replayed retail dataset is long enough |
| Nothing moves for a while, then a burst | The computer slept: all services pause with it | None needed: missed edits are fetched on waking. For continuous running, switch off sleep in the power settings |
| Dashboard says DISCONNECTED | The live source is unreachable, or the `ingest` service is down. The page shows the error and the last successful time | `python -m nexusflow.connectors.run check`, `stack logs ingest`. It reconnects by itself and fetches what it missed |
| `refused the client (403)` from Wikimedia | No contact in the User-Agent | Set `WIKIMEDIA_CONTACT` in `.env` |
| Edit history: `HTTP 429` in the log | Wikimedia's rate limit | None needed: it waits as long as Wikimedia asks. After an interruption: `history --resume` |
| `/edits`: no model in service | The edit model needs downloaded history | See [LOCAL_SETUP.md](LOCAL_SETUP.md#3-one-command-quickstart) |
| A model is registered but not used | It did not pass its promotion gates | The Model registry page shows which. This is deliberate |
| Records seem to be missing between Kafka and the warehouse | | `python -m nexusflow.kafka.reconcile` counts them, `--repair` recovers them |
| `/predict/fraud` returns 503 `train the models first` | No champion model registered | `python -m nexusflow.ml.train_fraud` (generated data), `train_cards` or `train_edits` |
| Dashboard shows "does not exist yet; run the warehouse pipeline" | The marts are not built | `python -m orchestration.flows warehouse_pipeline` |
| Sign-in fails | No user, or the wrong password | `python -m nexusflow.api.security create-user admin --role admin`. The quickstart's password is in `data/quickstart-admin.txt` |
| `ConnectionResetError: [WinError 10054]` from `asyncio` after a flow finished (Windows) | Python's Windows event loop logs this when Prefect's temporary server closes its socket | Harmless; the flow already completed. It does not appear when orchestration runs as a service (`stack up orchestration`) |
| A service keeps restarting | It crashes on start | `stack logs <service>`. The supervisor backs off up to 60 s and logs lines starting with `[supervisor]` |

## Object storage, logs and OpenBao

| Symptom | Fix |
|---|---|
| `... is not installed; run: ... fetch --storage` | Run the command it prints |
| `S3_ACCESS_KEY and S3_SECRET_KEY are not set` | `python scripts/init_env.py --add-missing`, then restart |
| `bucket ... does not exist` | `python -m nexusflow.objectstore init` |
| `AWS Error ACCESS_DENIED` or `AWS Error NETWORK_CONNECTION` | The client library's wording for any S3 server. The keys differ from the server's (restart `seaweedfs` after changing `.env`), or it is not running |
| `missing hadoop-aws-...jar` | `python -m nexusflow.stack fetch --storage` |
| `OpenBao at ... cannot be reached` when anything starts | `SECRETS_BACKEND=openbao` is set and the server is down. Remove the setting, or start it as in [SECRETS.md](SECRETS.md) |
| Grafana shows no logs | `python -m nexusflow.stack status`: `loki` and `log-shipper` must run; then `stack logs log-shipper` |

## Starting over

`python -m nexusflow.stack down`, delete `data/` (every database, topic, lake file and model), and run
`python scripts/quickstart.py` again. To reprocess Kafka without losing the warehouse, delete only
`data/checkpoints/<query>`.
