FROM apache/airflow:3.1.4

USER root
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

USER airflow

COPY --chown=airflow:0 requirements.txt /tmp/requirements.txt

RUN uv pip install --no-cache -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

