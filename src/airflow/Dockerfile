FROM apache/airflow:2.10.3-python3.11

COPY src/airflow/requirements.txt /tmp/airflow-requirements.txt

USER airflow
RUN pip install --no-cache-dir -r /tmp/airflow-requirements.txt

USER root
COPY src/etl/clean_and_transform.py /opt/airflow/etl/clean_and_transform.py
COPY src/airflow/init.sh /opt/airflow/init.sh
RUN chown -R airflow:root /opt/airflow/etl /opt/airflow/init.sh

USER airflow
