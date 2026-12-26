# Build context: repository root.
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

FROM apache/airflow:slim-${AIRFLOW_VERSION}-python${PYTHON_VERSION} AS runtime
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY --chown=airflow:root airflow/requirements.txt /opt/railyard/requirements.txt
RUN uv pip install --no-cache \
      --requirement /opt/railyard/requirements.txt "apache-airflow==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Installed as editable so that development can mount the source over it.
COPY --chown=airflow:root airflow/pyproject.toml /opt/railyard/
COPY --chown=airflow:root airflow/src /opt/railyard/src
RUN uv pip install --no-cache --no-deps --editable /opt/railyard

COPY --chown=airflow:root docs/dags /opt/railyard/docs/dags
COPY --chown=airflow:root infra/airflow/pools.json /opt/railyard/pools.json
COPY --chown=airflow:root airflow/plugins /opt/airflow/plugins
COPY --chown=airflow:root airflow/dags /opt/airflow/dags

# Airflow does not run on Windows, so tests, mypy and coverage always run in this image.
FROM runtime AS test
COPY --chown=airflow:root airflow/requirements-dev.txt /opt/railyard/
RUN uv pip install --no-cache --requirement /opt/railyard/requirements-dev.txt
WORKDIR /repo/airflow
