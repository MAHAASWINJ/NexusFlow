FROM apache/spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root

# Optional local CA certificates (TLS-inspecting antivirus or proxy), trusted by the OS, pip and the JVM.
COPY --from=certs . /usr/local/share/ca-certificates/extra/
RUN update-ca-certificates >/dev/null 2>&1 || true; \
    for f in /usr/local/share/ca-certificates/extra/*.crt; do \
      [ -f "$f" ] && keytool -importcert -noprompt -cacerts -storepass changeit -alias "extra-$(basename "$f")" -file "$f"; \
    done; true
ENV PIP_CERT=/etc/ssl/certs/ca-certificates.crt

# Python libraries for mapInPandas (shared validation rules) and the progress listener (PostgreSQL).
COPY requirements.txt /tmp/requirements.txt
RUN (command -v pip3 >/dev/null || (apt-get update && apt-get install -y --no-install-recommends python3-pip \
      && rm -rf /var/lib/apt/lists/*)) \
    && pip3 install --no-cache-dir -r /tmp/requirements.txt

# Resolve the Kafka connector and S3A (MinIO) jars at build time so the container never downloads at runtime.
# Versions must match the image: Spark 4.2.1 / Scala 2.13, Hadoop client 3.5.0.
ARG SPARK_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-aws:3.5.0"
RUN echo "pass" > /tmp/noop.py \
    && /opt/spark/bin/spark-submit --master "local[1]" --conf spark.jars.ivy=/tmp/ivy \
         --packages "$SPARK_PACKAGES" /tmp/noop.py >/tmp/resolve.log 2>&1 || (tail -40 /tmp/resolve.log; exit 1); \
    cd /tmp/ivy/jars && for j in *.jar; do \
      base=$(echo "$j" | sed -E 's/^[^_]+_//; s/-[0-9][0-9A-Za-z.\-]*\.jar$//'); \
      if ls /opt/spark/jars/ | grep -q "^${base}-[0-9]"; then echo "skip (already in image): $j"; \
      else cp "$j" /opt/spark/jars/; fi; \
    done \
    && rm -rf /tmp/ivy /tmp/noop.py /tmp/resolve.log

# /checkpoints is a volume mount point; creating it here gives the volume the spark user's ownership.
RUN mkdir -p /opt/nexusflow /opt/spark/work-dir /checkpoints     && chown -R spark:spark /opt/nexusflow /opt/spark/work-dir /checkpoints
ENV PYTHONPATH=/opt/nexusflow \
    PYSPARK_PYTHON=python3
WORKDIR /opt/nexusflow
USER spark
