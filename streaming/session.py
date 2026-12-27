"""SparkSession construction and lakehouse paths for local (single-machine) Spark on the host."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from nexusflow.config import ROOT, get_settings

WINDOWS_FS_JAR = ROOT / "infra" / "hadoop-windows" / "build" / "nexusflow-hadoop-windows.jar"
SPARK_JARS_DIR = ROOT / "tools" / "spark-jars"
# Kafka connector for Spark 4.2.1 / Scala 2.13 and its dependencies that pyspark does not bundle.
# Downloaded and checksum-verified by `python -m nexusflow.stack init`. They are put on the driver class
# path directly instead of via spark.jars.packages, which on Windows needs winutils.exe (D14).
SPARK_JARS = (
    "org/apache/spark/spark-sql-kafka-0-10_2.13/4.2.1/spark-sql-kafka-0-10_2.13-4.2.1.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.2.1/spark-token-provider-kafka-0-10_2.13-4.2.1.jar",
    "org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar",
    "org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar",
)


# AWS's IAM login module for Amazon MSK (KAFKA_AUTH=aws-msk-iam only): python -m nexusflow.stack fetch --aws
MSK_IAM_JAR = "software/amazon/msk/aws-msk-iam-auth/2.4.1/aws-msk-iam-auth-2.4.1-all.jar"
# Hadoop's S3 file system, for a lake written directly to S3 (NEXUSFLOW_LAKE_URI only). It must match the Hadoop
# version in pyspark; the AWS SDK bundle is about 600 MB.
S3A_JARS = (
    "org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar",
    "software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar",
    "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar",
)


def driver_class_path() -> str:
    jars = [SPARK_JARS_DIR / Path(j).name for j in SPARK_JARS]
    if get_settings().kafka_auth == "aws-msk-iam":
        jars.append(SPARK_JARS_DIR / Path(MSK_IAM_JAR).name)
    if get_settings().lake_uri:
        jars += [SPARK_JARS_DIR / Path(j).name for j in S3A_JARS]
    missing = [j.name for j in jars if not j.exists()]
    if os.name == "nt":
        jars.append(WINDOWS_FS_JAR)
        if not WINDOWS_FS_JAR.exists():
            missing.append(WINDOWS_FS_JAR.name)
    if missing:
        raise RuntimeError(
            f"missing {', '.join(missing)}; run `python -m nexusflow.stack fetch` (--aws for MSK IAM or a lake on S3)"
        )
    return os.pathsep.join(j.as_posix() for j in jars)


def _uri(path: Path) -> str:
    return path.resolve().as_uri()  # file:///E:/... on Windows, file:///... elsewhere


def lake_path(*parts: str) -> str:
    s = get_settings()
    if s.lake_uri:
        return "/".join((s.lake_uri.replace("s3://", "s3a://", 1), *parts))
    return _uri(s.lake_root.joinpath(*parts))


def s3a_options() -> dict[str, str]:
    s = get_settings()
    if not s.lake_uri:
        return {}
    options = {
        "fs.s3a.aws.credentials.provider": "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider",
        "fs.s3a.connection.maximum": "32",
        # Uploads are buffered on the data drive, not in the small driver's memory. On Windows that needs
        # winutils.exe, so there blocks of 8 MB are held outside the heap instead, a few at a time.
        "fs.s3a.buffer.dir": (s.data_dir / "tmp" / "s3a").as_posix(),
        "fs.s3a.fast.upload.buffer": "bytebuffer" if os.name == "nt" else "disk",
        "fs.s3a.multipart.size": "8M",
        "fs.s3a.fast.upload.active.blocks": "2",
    }
    if s.aws_region:
        options["fs.s3a.endpoint.region"] = s.aws_region
    if s.s3_endpoint_url:
        options |= {"fs.s3a.endpoint": s.s3_endpoint_url, "fs.s3a.path.style.access": "true",
                    "fs.s3a.connection.ssl.enabled": str(s.s3_endpoint_url.startswith("https")).lower()}  # fmt: skip
    return {f"spark.hadoop.{k}": v for k, v in options.items()}


def checkpoint_path(query: str) -> str:
    # Checkpoints rely on atomic renames, which the local file system provides.
    return str(get_settings().checkpoint_root / query)


def build_spark(app_name: str, *, master: str | None = None, driver_memory: str | None = None) -> SparkSession:
    s = get_settings()
    # Python workers must use this interpreter (the project venv, with pandas/pyarrow), not whatever
    # "python" happens to be first on PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    if os.environ.get("SPARK_EXECUTOR_PYTHON"):
        # Executors elsewhere (containers, other machines) have Python at another path. PySpark sends the
        # workers' interpreter from PYSPARK_PYTHON with every Python function, so this is where it goes.
        os.environ["PYSPARK_PYTHON"] = os.environ["SPARK_EXECUTOR_PYTHON"]
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    tmp = s.data_dir / "tmp" / "spark"
    tmp.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master or os.environ.get("SPARK_MASTER", "local[1]"))
        .config("spark.driver.memory", driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "768m"))
        .config("spark.local.dir", str(tmp))
        # local mode: executors run inside the driver JVM, so the driver class path covers them too.
        .config("spark.driver.extraClassPath", driver_class_path())
        .config("spark.driver.extraJavaOptions", f"-Djava.io.tmpdir={tmp.as_posix()}")
        .config("spark.ui.port", str(s.spark_ui_port))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "5000")
        .config("spark.python.worker.reuse", "true")
    )
    for key, value in s3a_options().items():
        builder = builder.config(key, value)
    master_url = master or os.environ.get("SPARK_MASTER", "local[1]")
    if master_url.startswith("spark://"):
        # Standalone cluster: executors are separate JVMs on the workers and need the same jars, Python
        # and a bounded footprint (one 1-core, 512 MB executor per worker on this machine).
        builder = (
            builder.config("spark.executor.extraClassPath", driver_class_path())
            .config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "512m"))
            .config("spark.executor.cores", "1")
            .config("spark.cores.max", os.environ.get("SPARK_CORES_MAX", "2"))
            .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1"))
            # Executors that report the same host read each other's shuffle files straight from disk. True
            # for native workers on one machine; containers sharing a host name but not a disk need false.
            .config("spark.shuffle.readHostLocalDisk", os.environ.get("SPARK_READ_HOST_LOCAL_DISK", "true"))
        )
        if os.name == "nt":  # native profile: workers share this machine's data drive (C: is full)
            builder = builder.config("spark.executor.extraJavaOptions", f"-Djava.io.tmpdir={tmp.as_posix()}")
    if os.name == "nt":
        # Hadoop's local file system needs winutils.exe on Windows; this shim removes that need (D14).
        builder = builder.config("spark.hadoop.fs.file.impl", "nexusflow.hadoop.WindowsLocalFileSystem").config(
            "spark.sql.streaming.checkpointFileManagerClass",
            "org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager",
        )
    return builder.getOrCreate()
