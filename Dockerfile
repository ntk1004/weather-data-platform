FROM apache/airflow:2.7.1-python3.10

USER root
RUN apt-get update && \
    apt-get install -y git && \
    apt-get install -y libgomp1

RUN apt-get update && apt-get install -y openjdk-11-jre-headless

USER airflow
# This is to fix a bug in Airflow with PostgreSQL connection
RUN pip install git+https://github.com/mpgreg/airflow-provider-great-expectations.git@87a42e275705d413cd4482134fc0d94fa1a68e6f

# Requirement for running Docker Operator
RUN pip install apache-airflow-providers-docker==3.7.5

RUN pip install --no-cache-dir \
    openmeteo-requests requests-cache retry-requests numpy psycopg2-binary

RUN pip install apache-flink==1.17.1


WORKDIR /app

COPY requirements.txt /app/requirements.txt

RUN pip install -r requirements.txt

