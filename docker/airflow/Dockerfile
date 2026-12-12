FROM apache/airflow:2.10.5-python3.11

# pandas, pyarrow e requests já vêm na imagem oficial.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" pytest==8.3.4

# Criado na imagem para o volume nomeado herdar o dono (usuário airflow).
RUN mkdir -p /opt/airflow/bronze

ENV PYTHONPATH=/opt/airflow/src
COPY dags /opt/airflow/dags
COPY src /opt/airflow/src
COPY tests /opt/airflow/tests
