# The Spark streaming job and the Prefect flows worker (which runs the load, dbt, Gold batch and training) for
# container and cloud deployments; the native mode does not use it. Build from the repository root:
#   docker build -f docker/platform.Dockerfile -t nexusflow-platform .
#   docker run ... nexusflow-platform python -m streaming.jobs.stream_events   # or: python -m orchestration.serve
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONUTF8=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements/platform.lock.txt /tmp/platform.lock.txt
RUN grep -v '^pywin32' /tmp/platform.lock.txt > /tmp/linux.txt && pip install -r /tmp/linux.txt && rm /tmp/*.txt
COPY nexusflow/ ./nexusflow/
COPY streaming/ ./streaming/
COPY orchestration/ ./orchestration/
COPY warehouse/ ./warehouse/
COPY configs/ ./configs/
COPY contracts/ ./contracts/
# Kafka connector, MSK IAM login and S3A jars, checked against Maven's SHA-1 (about 700 MB, mostly the AWS SDK).
RUN python -c "from nexusflow.stack import fetch_spark_jars; fetch_spark_jars(aws=True)"
RUN useradd --create-home --uid 10001 nexusflow \
 && mkdir -p /data /app/features /app/warehouse/dbt/target /app/warehouse/dbt/logs \
 && chown -R nexusflow /data /app/features /app/warehouse/dbt
USER nexusflow
# dbt writes outside the code, so the container can run with a read-only root file system.
ENV NEXUSFLOW_DATA_DIR=/data DBT_TARGET_PATH=/tmp/dbt/target DBT_LOG_PATH=/tmp/dbt/logs
CMD ["python", "-m", "streaming.jobs.stream_events"]
