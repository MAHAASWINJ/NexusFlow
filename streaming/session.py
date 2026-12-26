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


def driver_class_path() -> str:
    jars = [SPARK_JARS_DIR / Path(j).name for j in SPARK_JARS]
    missing = [j.name for j in jars if not j.exists()]
    if os.name == "nt":
        jars.append(WINDOWS_FS_JAR)
        if not WINDOWS_FS_JAR.exists():
            missing.append(WINDOWS_FS_JAR.name)
    if missing:
        raise RuntimeError(f"missing {', '.join(missing)}; run `python -m nexusflow.stack init`")
    return os.pathsep.join(j.as_posix() for j in jars)


def _uri(path: Path) -> str:
    return path.resolve().as_uri()  # file:///E:/... on Windows, file:///... elsewhere


def lake_path(*parts: str) -> str:
    return _uri(get_settings().lake_root.joinpath(*parts))


def checkpoint_path(query: str) -> str:
    # Checkpoints rely on atomic renames, which the local file system provides.
    return str(get_settings().checkpoint_root / query)


def build_spark(app_name: str, *, master: str | None = None, driver_memory: str | None = None) -> SparkSession:
    s = get_settings()
    # Python workers must use this interpreter (the project venv, with pandas/pyarrow), not whatever
    # "python" happens to be first on PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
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
    if os.name == "nt":
        # Hadoop's local file system needs winutils.exe on Windows; this shim removes that need (D14).
        builder = builder.config("spark.hadoop.fs.file.impl", "nexusflow.hadoop.WindowsLocalFileSystem").config(
            "spark.sql.streaming.checkpointFileManagerClass",
            "org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager",
        )
    return builder.getOrCreate()
