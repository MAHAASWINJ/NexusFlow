# Object storage

By default the lake is a folder, `data/lake`, and you need nothing on this page. Optionally, NexusFlow runs an
S3-compatible object store on your own machine, for one of two uses:

| Use | Setting | What happens |
|---|---|---|
| **Copies** of the lake and the models | none | `objectstore push` copies new files, `pull` brings lost ones back |
| **The lake itself** in the store | `STORAGE_BACKEND=s3` | Spark writes Bronze, Silver and Gold to the bucket, and every reader uses it |

"S3" here is the name of a protocol. No Amazon account, key or service is involved.

## Why SeaweedFS and not MinIO

The MinIO community edition was archived in April 2026. Its last release has known security holes that will not be
fixed, and its Windows downloads were removed. NexusFlow therefore installs
[SeaweedFS](https://github.com/seaweedfs/seaweedfs): Apache-2.0, actively maintained, and one Windows program. Any
other S3-compatible server, an existing MinIO included, should work by setting `S3_ENDPOINT_URL`; only SeaweedFS
has been tested.

## Start

```powershell
python scripts\init_env.py --add-missing      # adds random S3_ACCESS_KEY and S3_SECRET_KEY to an older .env
python -m nexusflow.stack fetch --storage     # once: SeaweedFS (55 MB), and Spark's S3 library (about 690 MB)
python -m nexusflow.stack up storage          # 127.0.0.1:18333, data in data\seaweedfs
python -m nexusflow.objectstore init          # creates the bucket
python -m nexusflow.objectstore status        # writes, reads and deletes a probe; shows sizes
```

## Copies

```powershell
python -m nexusflow.objectstore push                    # bronze, silver, quarantine, gold and models
python -m nexusflow.objectstore push models --dry-run
python -m nexusflow.objectstore pull models             # only files that are missing or differ in size
python -m nexusflow.objectstore cleanup --days 30       # lists old copies; add --yes to delete them
```

Copies are kept until you clean up. `cleanup` deletes only copies that are older than the limit **and** whose local
file is gone, and never touches a lake that lives in the store. A copy on the same drive does not protect against
losing the drive: point `S3_ENDPOINT_URL` at another machine for that.

MLflow keeps its models in `data/mlartifacts`; the store holds copies of them. Existing models stay where they are.

## The lake in the store

Set `STORAGE_BACKEND=s3` in `.env` and restart. The bucket starts empty: a lake that is already in `data/lake` is not
moved. Spark's checkpoints stay on the disk, because they need atomic renames. Two things to know:

- Checkpoints remember what was already read. Use a new `NEXUSFLOW_DATA_DIR`, or the new lake only gets new records.
- Replacing a day of batch Gold is not atomic there. If it is interrupted, run it again; it is computed from Silver.

## Settings

| Variable | Default | |
|---|---|---|
| `STORAGE_BACKEND` | `local` | `s3` puts the lake in the bucket |
| `S3_ENDPOINT_URL` | `http://127.0.0.1:18333` | any S3-compatible server |
| `S3_BUCKET` | `nexusflow` | |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | generated | also become the login of the local server |
| `S3_REGION` | `us-east-1` | part of the signature; self-hosted servers accept any value |
| `S3_RETENTION_DAYS` | `0` | default for `cleanup`; 0 keeps everything |

If the store fails, the command or service fails with the reason. Nothing is written elsewhere instead.

## Checks

`python scripts/verify_infrastructure.py --work <empty folder>` tests upload, download, a hard stop and a wrong key
against a real server. `python scripts/verify_s3_lake.py --work <empty folder>` runs the real Spark jobs on it.
Results: [STATUS.md](STATUS.md).
