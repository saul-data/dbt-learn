FROM apache/airflow:3.4.0-python3.12

USER root
# libpq5: needed by dbt v2's Postgres driver. postgresql-client: psql for poking at results.
# gzip/tar/git/procps/curl/which: the base Airflow image strips these, but the VS Code
# dev container needs them to install its server and work in this container.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      libpq5 postgresql-client \
      gzip tar git procps curl ca-certificates debianutils less \
 && rm -rf /var/lib/apt/lists/*

# dbt v2 lives in its own virtualenv so it can never clash with Airflow's dependencies.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-oss==2.0.11 \
 && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt

USER airflow
# Test tooling in Airflow's environment (psycopg2 already ships with the image).
RUN pip install --no-cache-dir pytest==8.*
