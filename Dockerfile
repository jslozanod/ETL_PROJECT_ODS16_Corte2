FROM apache/airflow:2.10.5-python3.12

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_MAJOR_MINOR=3.12
ARG CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_MAJOR_MINOR}.txt"

COPY requirements-docker.txt /requirements-docker.txt

RUN pip install --no-cache-dir -r /requirements-docker.txt --constraint "${CONSTRAINT_URL}"

WORKDIR /opt/airflow/project