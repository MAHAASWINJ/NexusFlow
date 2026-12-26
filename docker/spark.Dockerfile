# Spark standalone master/worker for the distributed profile on Linux (deploy/compose/distributed.yml).
# Same layout as the native profile: Java 21 plus pyspark's bundled jars, and Python 3.12 with pandas and
# pyarrow, so executors run the platform's pandas UDFs with the same Python version as the driver.
FROM eclipse-temurin:21-jre-noble
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir pyspark==4.2.1 py4j==0.10.9.9 pandas==2.3.3 pyarrow==26.0.1 numpy==2.5.5 \
 && useradd --create-home --uid 10001 spark
ENV SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark \
    SPARK_SCALA_VERSION=2.13 \
    SPARK_LOCAL_DIRS=/tmp \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PATH=/opt/venv/bin:$PATH
USER spark
WORKDIR /home/spark
