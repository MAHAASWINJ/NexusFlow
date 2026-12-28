# Architecture decision records

One file per decision, each with its context, the decision and its consequences.
`docs/design-decisions.md` is the original running log (D1-D16) and is kept as history; this index
maps it to the records that hold today.

| ADR | Decision | From |
|---|---|---|
| [0001](0001-native-runtime-instead-of-docker.md) | Native runtime instead of Docker | D14 (supersedes the container parts of D1, D3, D5, D7, D12, D13) |
| [0002](0002-prefect-for-orchestration.md) | Prefect for orchestration | D15 |
| [0003](0003-kafka-delivery-semantics.md) | At-least-once ingestion, de-duplication downstream | D6 |
| [0004](0004-spark-job-layout.md) | One Spark application, a checkpoint per query, Gold reads Silver | D10 |
| [0005](0005-parquet-without-table-format.md) | Parquet without a table format | D11 |
| [0006](0006-api-security-standard-library.md) | API security with PyJWT and the standard library | D16 |
| [0007](0007-event-contracts-in-repository.md) | Event contracts as generated JSON Schema, checked in CI | U4 |
| [0008](0008-coalesce-before-python-validation.md) | Coalesce before Python validation | U4 |
| [0009](0009-gated-model-promotion.md) | Gated promotion, validation-based selection, no class weights | U5 |
| [0010](0010-distributed-profile-on-one-machine.md) | Distributed profile on one machine | U6 |
| [0011](0011-aws-managed-services.md) | AWS on managed services, validated not deployed (superseded by 0013) | U9 |
| [0012](0012-tls-inspection-trust.md) | Trust TLS inspection explicitly, never disable verification | D4 |
| [0013](0013-local-open-source-infrastructure.md) | Local open-source services instead of AWS | |

Not carried over: D2 (versions, now in the lock files), D8 (IPv4 `127.0.0.1` defaults, still in
`config.py`) and D9 (dashboard colours).
