FROM apache/airflow:2.9.3

# USER root
# RUN apt-get update && apt-get install -y gcc build-essential curl && apt-get clean
USER airflow

RUN pip install --no-cache-dir \
    boto3 \
    apache-airflow-providers-snowflake \
    snowflake-connector-python