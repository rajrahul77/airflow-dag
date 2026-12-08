ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}

ARG AIRFLOW_VERSION
# Pinning apache-airflow in the same install stops providers from silently upgrading Airflow.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# Bake the factory, callables and pipelines into the image (for CI / non-Docker-Desktop deploys).
# docker-compose.yaml also bind-mounts these folders so local edits apply without a rebuild.
COPY --chown=airflow:root include/   /opt/airflow/include/
COPY --chown=airflow:root pipelines/ /opt/airflow/pipelines/
COPY --chown=airflow:root dags/      /opt/airflow/dags/
COPY --chown=airflow:root tests/     /opt/airflow/tests/

ENV PYTHONPATH=/opt/airflow/include \
    DAG_FACTORY_CONFIG_DIR=/opt/airflow/pipelines
