# Dockerfile-airflow
FROM apache/airflow:2.9.3

# Switch to airflow user first
USER airflow

# Install dbt in its own virtualenv so it can't change Airflow's packages,
# then put the dbt command on Airflow's PATH
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.12.6 dbt-snowflake==1.12.5 \
 && ln -s /home/airflow/dbt_venv/bin/dbt /home/airflow/.local/bin/dbt
