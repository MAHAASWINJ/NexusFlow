# Architecture

Seven views of the same system: components, the path of one event, deployments, the data model, the ML
lifecycle, security, and failure and recovery. Every element shown exists in the repository. What has been verified, and how, is in [STATUS.md](STATUS.md). Where a
view covers something designed but never run (AWS), it says so. Decisions behind the views are in
[adr/](adr/README.md); the generated table-level lineage is in [lineage.md](lineage.md).

## 1. Components

```mermaid
flowchart LR
  subgraph Sources
    LIVE["Wikimedia EventStreams<br/>LIVE, default"]
    BATCH["Edit history, public datasets,<br/>files: BATCH"]
    HOOK["Shopify, WooCommerce, Stripe,<br/>generic webhooks: optional"]
    GEN["Generator<br/>SYNTHETIC, tests only"]
  end
  CON["Connectors<br/>cursor, retry, provenance"]
  REC["Webhook receiver<br/>own process, signature check"]
  subgraph Kafka["Kafka (KRaft)"]
    T0[wiki.edits]
    T4[shopify.raw]
    T1[ecommerce.activity]
    T2[ecommerce.transactions]
    T3[ecommerce.labels]
    DLQ[ecommerce.dlq]
  end
  subgraph Spark["Spark Structured Streaming (one application, 6 queries)"]
    BR[Bronze]
    SI[Silver<br/>validate, de-duplicate]
    QU[Quarantine]
    GO[Gold<br/>1-min metrics, 5-min customer,<br/>product windows]
  end
  LAKE[("Parquet lakehouse, local or S3<br/>bronze / silver / quarantine / gold")]
  subgraph PG["PostgreSQL"]
    RAW[(raw)]
    DBT[(staging, intermediate,<br/>marts, features)]
    MON[(monitoring, auth)]
    MLDB[(mlflow)]
  end
  FEAST["Feast<br/>offline: features schema<br/>online: feast_online schema"]
  TRAIN["Training<br/>configs/ml/*.toml"]
  REG["MLflow registry<br/>champion / challenger"]
  API["FastAPI<br/>analytics, scoring,<br/>monitoring, auth"]
  UI["React dashboard"]
  PREF["Prefect flows<br/>load, quality gate, dbt,<br/>Gold batch, train, materialize,<br/>drift, monitoring"]
  OBS["Prometheus + Grafana<br/>14 alert rules"]

  LIVE & BATCH --> CON
  HOOK --> REC
  GEN -.-> CON
  CON & REC -->|idempotent producer, acks=all| T0 & T1 & T2 & T3
  REC --> T4
  T0 & T1 & T2 --> BR & SI & QU
  T4 --> BR
  SI --> GO
  QU -. invalid records .-> DLQ
  BR & SI & QU & GO --> LAKE
  LAKE -->|incremental load + manifest| RAW
  T3 --> RAW
  RAW -->|dbt| DBT
  DBT --> FEAST
  FEAST -->|point-in-time join| TRAIN
  TRAIN --> REG
  MLDB --- REG
  REG --> API
  FEAST -->|online features| API
  T2 -->|live consumer: scores every payment| API
  DBT & MON & LAKE --> API
  API --> UI
  API -->|predictions, drift, alerts| MON
  PREF -. schedules .-> RAW & DBT & TRAIN & FEAST
  API -->|/metrics| OBS
```

| Component | Code | Doc |
|---|---|---|
| Source connectors, webhook receiver | `nexusflow/connectors`, `nexusflow/api/receiver.py` | [DATA_PIPELINES.md](DATA_PIPELINES.md), [shopify.md](shopify.md) |
| Events, producer, consumer, DLQ, replay, reconciliation | `nexusflow/events`, `nexusflow/kafka` | [data-engineering.md](data-engineering.md) |
| Event contracts (JSON Schema, compatibility gate) | `nexusflow/events/contracts.py`, `contracts/events/` | [data-engineering.md](data-engineering.md) |
| Streaming job | `streaming/` | [data-engineering.md](data-engineering.md) |
| Warehouse load and dbt | `nexusflow/warehouse`, `warehouse/dbt` | [warehouse-and-orchestration.md](warehouse-and-orchestration.md) |
| Feast, training, registry | `nexusflow/features`, `nexusflow/ml`, `configs/ml` | [ML_PIPELINE.md](ML_PIPELINE.md) |
| API, dashboard | `nexusflow/api`, `frontend` | [api.md](api.md) |
| Monitoring, observability | `nexusflow/monitoring`, `infra/observability` | [monitoring.md](monitoring.md), [observability.md](observability.md) |
| Orchestration | `orchestration/` | [warehouse-and-orchestration.md](warehouse-and-orchestration.md) |
| Runtime | `nexusflow/stack.py`, `deploy/compose`, `infra/aws` | [runbook.md](runbook.md), [distributed.md](distributed.md), [aws.md](aws.md) |

## 2. One live edit, end to end

```mermaid
sequenceDiagram
  autonumber
  participant W as Wikimedia
  participant C as Connector
  participant K as Kafka
  participant S as Spark (30 s trigger)
  participant L as Lake (Parquet)
  participant P as PostgreSQL + dbt (hourly)
  participant F as Feast
  participant A as API and dashboard
  W->>C: edit saved (server-sent event)
  C->>K: page_edited, source and data_mode, acks=all
  C->>P: cursor, only after Kafka acknowledged
  K-->>A: live consumer
  A->>F: what the author and page did before
  A->>P: revert risk, model version, latency
  S->>K: micro-batch: read new offsets
  alt valid
    S->>L: Silver, one row per event_id
  else invalid
    S->>L: Quarantine, every reason
    S->>K: DLQ copy
  end
  P->>L: load new files (manifest: each file once)
  P->>P: quality gate, dbt build
  F->>P: materialize the newest features
  W->>C: somebody reverted the edit (hours or days later)
  C->>K: confirmed outcome
  A->>P: compare the prediction with the outcome
```

A failed connection shows as DISCONNECTED on every page, with the error and the time of the last successful
ingestion. Measured delays: [benchmarks.md](benchmarks.md).

## 3. Deployments

```mermaid
flowchart TB
  subgraph Native["Native, one Windows machine (default) — python -m nexusflow.stack up all"]
    direction LR
    N1["PostgreSQL :15432"]
    N2["Kafka 1 broker :19092"]
    N3["Spark local[1]<br/>(supervised)"]
    N4["Prefect :14200 + flows"]
    N5["API :18000 (+ dashboard)"]
    N7["Live connector<br/>Webhook receiver :18010"]
    N6["Prometheus :19090<br/>Grafana :13000"]
  end
  subgraph Dist["Distributed profile — stack up distributed, or deploy/compose/distributed.yml"]
    direction LR
    D1["kafka-1 :19192"] --- D2["kafka-2 :19292"] --- D3["kafka-3 :19392"]
    D4["spark-master :17077"] --> D5["worker-1"] & D6["worker-2"]
  end
  subgraph AWS["AWS (Terraform, validated, never deployed)"]
    direction LR
    A1["ALB + WAF"] --> A2["ECS Fargate: api"]
    A3["ECS: streaming"] --> A4["S3 lake + Glue"]
    A5["ECS: flows"]
    A2 & A3 & A5 --> A6["MSK"] & A7["RDS PostgreSQL"] & A9["EFS<br/>checkpoints, artifacts"]
    A8["Secrets Manager, KMS,<br/>CloudWatch alarms"]
  end
```

Every native service listens on 127.0.0.1 only. The distributed profile runs on one machine as
processes or containers: it tests replication and failover, not capacity ([distributed.md](distributed.md)).
The AWS design and the code changes it would still need are in [aws.md](aws.md).

## 4. Data model (PostgreSQL)

```mermaid
erDiagram
  RAW_EVENTS ||--o{ FCT_EVENTS : "dbt"
  RAW_EVENTS {
    text event_id PK
    text event_type
    timestamptz event_ts
    text customer_id
    text session_id
    text order_id
    numeric amount_usd
    int schema_version
  }
  RAW_FRAUD_LABELS {
    text order_id PK
    bool is_fraud
    timestamptz label_ts
  }
  RAW_QUARANTINE {
    text source_topic PK
    int source_partition PK
    bigint source_offset PK
    text errors
    text raw_value
  }
  RAW_LOAD_MANIFEST {
    text source PK
    text file_path PK
    bigint rows_inserted
  }
  FCT_ORDERS ||--o{ FCT_PAYMENTS : "order_id"
  RAW_FRAUD_LABELS ||--o| FCT_ORDERS : "label"
  DIM_CUSTOMERS ||--o{ FCT_ORDERS : "customer_id"
  DIM_CUSTOMERS ||--o{ FEAT_CUSTOMER_DAILY : "customer_id"
  DIM_CUSTOMERS ||--o{ FEAT_CUSTOMER_PROFILE : "customer_id"
  FCT_PAYMENTS ||--o| FEAT_TRANSACTIONS : "payment_event_id"
  FCT_ORDERS {
    text order_id PK
    text customer_id FK
    timestamptz created_ts
    text status
    bool is_fraud
  }
  FCT_PAYMENTS {
    text payment_event_id PK
    text order_id FK
    bool succeeded
    numeric amount_usd
  }
  DIM_CUSTOMERS {
    text customer_id PK
    text home_country
    text usual_device
  }
  FEAT_CUSTOMER_DAILY {
    text customer_id PK
    date snapshot_date PK
    timestamptz feature_ts
    int label_purchase_next_7d
  }
  FEAT_CUSTOMER_PROFILE {
    text customer_id PK
    date snapshot_date PK
    timestamptz feature_ts
  }
  FEAT_TRANSACTIONS {
    text payment_event_id PK
    timestamptz transaction_ts
    bool label_is_fraud
  }
  PREDICTIONS {
    bigint id PK
    text model_name
    text model_version
    text entity_id
    float score
  }
  FCT_ORDERS ||--o{ PREDICTIONS : "entity_id = order_id"
```

Marts that aggregate these (`mart_daily_kpis`, `mart_conversion_funnel`, `mart_fraud_daily`,
`mart_payment_methods`, `mart_product_performance`, `mart_data_quality_daily`) are omitted. `monitoring`
also holds `stream_progress`, `stream_status`, `dq_results`, `drift_reports`, `alerts` and `audit_log`;
`auth.users` holds the dashboard users. Feature tables are point-in-time: `feature_ts` is when a snapshot
becomes valid, and dbt tests a leakage rule on it. Relationships are enforced by dbt tests, not by
foreign keys (the tables are rebuilt by dbt).

## 5. ML lifecycle

```mermaid
flowchart LR
  FT["dbt feature tables<br/>(point in time)"] --> PIT["Feast historical join<br/>as of each label time"]
  CFG["configs/ml/*.toml<br/>seed, split, candidates, gates"] --> FIT
  PIT --> DS["dataset version<br/>content hash, rows, time range"] --> FIT["fit candidates<br/>train window"]
  FIT --> SEL["select on validation<br/>(threshold: max F1)"]
  SEL --> TEST["evaluate once on test window<br/>PR-AUC, Brier, ECE, scenarios"]
  TEST --> GATE{"gates: floor, Brier, ECE,<br/>beats re-scored champion"}
  GATE -- pass --> CH["champion<br/>(history recorded)"]
  GATE -- fail --> CL["challenger only"]
  CH --> SERVE["API: Feast online features<br/>+ shared feature functions"]
  SERVE --> LOG["monitoring.predictions"]
  LOG --> DRIFT["drift: PSI / KS vs training reference"]
  LOG --> PERF["live precision/recall<br/>when labels arrive"]
  DRIFT & PERF --> ALERT["alerts"] --> RETRAIN["scheduled retrain"] --> FIT
  CH -. rollback (CLI, API, dashboard) .-> CH
```

Training and serving use the same `fraud_frame` and `purchase_frame` functions. An integration test
checks that online features through the API's own code path equal Feast's offline point-in-time
features at the same moment. Results and gates are in [ML_PIPELINE.md](ML_PIPELINE.md).

## 6. Security

```mermaid
flowchart LR
  U["Browser"] -->|POST /auth/login<br/>rate-limited 10/min| AUTH["scrypt hash check<br/>auth.users"]
  AUTH -->|JWT HS256, 30 min,<br/>revocable session| U
  U -->|Bearer token| MW["API middleware<br/>rate limit, security headers, CSP"]
  SVC["Scripts, tests, flows"] -->|service token<br/>(never admin)| MW
  MW --> RBAC{"role → permission<br/>viewer: read<br/>analyst, service:<br/>+ predict, operate<br/>admin: + admin"}
  RBAC --> EP["endpoints"]
  MW --> AUD["monitoring.audit_log<br/>every mutating request"]
  ENV[".env (git-ignored)<br/>JWT_SECRET, passwords"] -.-> AUTH
```

Locally, services bind to 127.0.0.1 and secrets live in a git-ignored `.env`. CI runs dependency
audits (pip-audit, npm audit). On AWS, the design adds WAF, private subnets, Secrets Manager, a KMS
key for all data at rest, and TLS everywhere ([aws.md](aws.md)). Details and the threat model:
[security.md](security.md).

## 7. Failure and recovery

```mermaid
flowchart TB
  subgraph Detect
    P1["Prometheus rules<br/>(14, unit-tested)"]
    P2["/health: degraded"]
    P3["data-quality checks<br/>(1 h and 24 h)"]
    P4["timeline: failed runs,<br/>Spark restarts"]
  end
  subgraph Recover
    R1["supervisor restarts<br/>Python services"]
    R2["Spark resumes from<br/>per-query checkpoints"]
    R3["producer buffers and<br/>retries (idempotent)"]
    R4["Prefect task retries"]
    R5["Kafka leader election<br/>(distributed profile)"]
    R6["model rollback"]
  end
  Detect --> Recover
```

| Failure | Recovery | Verified by | Result |
|---|---|---|---|
| Spark killed mid-batch | supervisor restart from checkpoints | `tests/integration/test_streaming_recovery.py` | no record lost or duplicated; 122 s for the whole test |
| Kafka down while producing | producer buffers; Spark catches up | `scripts/reliability.py` | 2,973 records sent during the outage, 0 undelivered |
| PostgreSQL down | 503s, then automatic reconnect (API, Feast, Spark recorder) | `scripts/reliability.py` | analytics 0.5 s, predictions 2.4 s after restart |
| Champion model unloadable | 503 on scoring only; reload on next request | `scripts/reliability.py` | 6.6 s after the artifact returned |
| Bad-data surge | quarantine with reasons; quality gate stops dbt; alert | `scripts/reliability.py` | 1,804 records quarantined in 62 s |
| Kafka partition leader killed (3 brokers) | leader election; idempotent retries | `tests/distributed` | 30,000 records, 0 lost, 0 duplicated |
| Two of three brokers down | writes refused (min.insync 2), never silently accepted | `tests/distributed` | 0 of 20 acknowledged |
| Spark worker killed mid-job | tasks re-run on the other worker | `tests/distributed` | correct result |
| Bad model promoted | rollback to the previous champion | `tests/integration/test_mlops.py` | serving follows; restored |

The failure/recovery timeline on the dashboard's Pipeline page shows the same kinds of events as they
happen: alerts, failed flow runs and the next success, and Spark query restarts.
