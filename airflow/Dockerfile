# Build context: repository root.
FROM apache/airflow:slim-3.4.1-python3.12@sha256:905da62be50f8121ff4ee61efd567bf196ac575dd86f5fce487fdb53ef06f4f8 AS runtime
# The same versions once more, for the constraints
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

COPY --chown=airflow:root airflow/requirements.txt /opt/railyard/requirements.txt
RUN uv pip install --no-cache \
      --requirement /opt/railyard/requirements.txt "apache-airflow==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Installed as editable so that development can mount the source over it.
COPY --chown=airflow:root airflow/pyproject.toml /opt/railyard/
COPY --chown=airflow:root airflow/src /opt/railyard/src
RUN uv pip install --no-cache --no-deps --editable /opt/railyard

COPY docs/dags /opt/railyard/docs/dags
COPY infra/airflow/pools.json /opt/railyard/pools.json
COPY airflow/plugins /opt/airflow/plugins
COPY airflow/dags /opt/airflow/dags
# What Airflow reads and runs belongs to root, folders included, so that nothing that runs in here can change it.
USER root
# Nobody in here needs the rights of root, so the program that hands them out goes. It had a new hole every few weeks.
RUN SUDO_FORCE_REMOVE=yes apt-get purge --yes sudo
RUN chown -R root:root /opt/railyard /opt/airflow/dags /opt/airflow/plugins \
 && chmod -R u=rwX,go=rX /opt/railyard /opt/airflow/dags /opt/airflow/plugins
# The user `airflow`, as in the base image. Written down, so that a change there cannot make us root.
USER 50000

# Airflow does not run on Windows, so tests, mypy and coverage always run in this image.
FROM runtime AS test
COPY --chown=airflow:root airflow/requirements-dev.txt /opt/railyard/
RUN uv pip install --no-cache --requirement /opt/railyard/requirements-dev.txt
USER 50000
WORKDIR /repo/airflow
