FROM apache/airflow:2.10.5-python3.12

USER airflow
WORKDIR /opt/airflow/project

COPY --chown=airflow:root pyproject.toml uv.lock ./
ENV UV_PROJECT_ENVIRONMENT=/home/airflow/.local
RUN uv export --locked --no-dev --no-emit-project \
    --output-file .airflow-requirements.txt \
    && uv pip sync --require-hashes .airflow-requirements.txt \
    && rm .airflow-requirements.txt

COPY --from=apache/airflow:2.10.5-python3.12 /home/airflow/.local/bin/uv /usr/local/bin/uv

# Для чтения S3 во время показа стенда DuckDB не должен скачивать расширение.
RUN python -c "import duckdb; duckdb.sql(\"INSTALL httpfs FROM 'https://extensions.duckdb.org'\")"
