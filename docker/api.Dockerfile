# NexusFlow API + built dashboard. Linux image for container and cloud deployments
# (the native Windows mode does not use it). Build from the repository root:
#   docker build -f docker/api.Dockerfile -t nexusflow-api .

FROM node:24-slim AS frontend
WORKDIR /src/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY frontend/ ./
RUN npm run build

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
# The API does not need Spark, dbt or Prefect; everything else comes from the same lock file as development.
COPY requirements/platform.lock.txt /tmp/platform.lock.txt
RUN grep -vE '^(pyspark|dbt-|prefect|pywin32)' /tmp/platform.lock.txt > /tmp/api.txt \
    && pip install -r /tmp/api.txt && rm /tmp/*.txt
COPY nexusflow/ ./nexusflow/
COPY --from=frontend /src/frontend/dist ./frontend/dist
# Feast keeps its repo path in /app/features; data/ holds runtime state.
RUN useradd --create-home --uid 10001 nexusflow && mkdir -p /app/data /app/features \
    && chown -R nexusflow /app/data /app/features
USER nexusflow
ENV NEXUSFLOW_DATA_DIR=/app/data LIVE_FEED_ENABLED=true
EXPOSE 18000
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18000/health', timeout=4)"
CMD ["python", "-m", "uvicorn", "nexusflow.api.main:app", "--host", "0.0.0.0", "--port", "18000"]
