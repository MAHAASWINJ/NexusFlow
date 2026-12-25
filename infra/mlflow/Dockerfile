FROM ghcr.io/mlflow/mlflow:v3.18.0
# Trust optional local CA certificates (TLS-inspecting antivirus or proxy); see infra/certs/README.md.
COPY --from=certs . /usr/local/share/ca-certificates/extra/
RUN (update-ca-certificates >/dev/null 2>&1 || true)
ENV PIP_CERT=/etc/ssl/certs/ca-certificates.crt \
    REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
# PostgreSQL backend store and S3 (MinIO) artifact store drivers are not in the base image.
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 boto3==1.40.61
