ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}

ARG AIRFLOW_VERSION
# Airflow's official constraints pin every dependency to versions tested with this Airflow release,
# so the image builds the same today and next year. Set to "" to skip (for example when
# raw.githubusercontent.com is blocked):  docker compose build --build-arg AIRFLOW_CONSTRAINTS=
ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-PY_MINOR.txt

# Pinning apache-airflow in the same install stops providers from silently upgrading Airflow.
COPY requirements.txt /tmp/requirements.txt
RUN PY_MINOR="$(python -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')" \
 && CONSTRAINT_ARG="" \
 && if [ -n "${AIRFLOW_CONSTRAINTS}" ]; then \
      CONSTRAINT_ARG="--constraint $(echo "${AIRFLOW_CONSTRAINTS}" | sed "s/PY_MINOR/${PY_MINOR}/")"; \
    fi \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt ${CONSTRAINT_ARG}

# Bake the factory, callables and pipelines into the image (for CI / non-Docker-Desktop deploys).
# docker-compose.yaml also bind-mounts these folders so local edits apply without a rebuild.
COPY --chown=airflow:root include/   /opt/airflow/include/
COPY --chown=airflow:root pipelines/ /opt/airflow/pipelines/
COPY --chown=airflow:root dags/      /opt/airflow/dags/
COPY --chown=airflow:root tests/     /opt/airflow/tests/

ENV PYTHONPATH=/opt/airflow/include \
    DAG_FACTORY_CONFIG_DIR=/opt/airflow/pipelines
