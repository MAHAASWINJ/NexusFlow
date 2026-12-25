#!/bin/sh
# Runs once, on first start of an empty data volume. One local role owns every database; the
# warehouse schemas are created by the bootstrap step and dbt.
set -eu
for db in mlflow airflow; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "CREATE DATABASE $db OWNER \"$POSTGRES_USER\";"
done
