# Dashboard

A Streamlit dashboard on the dbt marts (`dim_customers`, `dim_accounts`, `fact_transactions`).

| Tab | Shows |
|---|---|
| Overview | KPIs, value by transaction type and account type, top 10 customers, amount distribution |
| Customer history (SCD2) | customers with more than one version in the dbt snapshot, with valid-from / valid-to |
| Data quality | orphan transactions, accounts without a customer, duplicate IDs, freshness |

## Two data sources

- **Live** – reads `BANKING.ANALYTICS` in Snowflake with the credentials in `docker/dags/.env`
  (results cached for 10 minutes).
- **Snapshot** – reads the CSV files in `dashboard/data/`, so the dashboard keeps working without
  a Snowflake account (e.g. on Streamlit Community Cloud).

## Run it

From the project root, with the venv active:

```bash
uv pip install -r dashboard/requirements.txt
python dashboard/export_snapshot.py   # refresh the CSV snapshot from Snowflake
streamlit run dashboard/app.py
```

## Related scripts

- `ops/verify_pipeline.py` – read-only end-to-end check of the whole pipeline.
- `ops/switch_snowflake_account.py` – moves the pipeline to a new Snowflake account.
