# Apache Airflow 3.1 image + the Python libraries of the bikeability pipelines.
FROM apache/airflow:3.1.0

# Keep in sync with the FROM tag (the 3.1.0 image ships Python 3.12).
ARG AIRFLOW_VERSION=3.1.0
ARG PYTHON_VERSION=3.12

COPY requirements.txt /tmp/requirements.txt

# The official constraints keep Airflow's own dependencies at known-good versions;
# requirements.txt is pinned to the same versions, so nothing gets upgraded.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
