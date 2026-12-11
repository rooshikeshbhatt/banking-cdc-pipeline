# Banking CDC Pipeline

[![CI](https://github.com/rooshikeshbhatt/banking-cdc-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/rooshikeshbhatt/banking-cdc-pipeline/actions/workflows/ci.yml)
[![CD](https://github.com/rooshikeshbhatt/banking-cdc-pipeline/actions/workflows/cd.yml/badge.svg)](https://github.com/rooshikeshbhatt/banking-cdc-pipeline/actions/workflows/cd.yml)

An end-to-end banking data pipeline that I built and run on my MacBook Air (Apple silicon).

A Python script plays the part of a bank's application and writes customers, accounts and transactions into **PostgreSQL**. **Debezium** reads Postgres's write-ahead log and turns every insert and update into an event on **Kafka**. A consumer batches those events into **Parquet** files in **MinIO** (an S3-compatible object store). **Airflow** loads the files into **Snowflake**, and **dbt** turns the raw JSON into a star schema with full **SCD Type 2** history for customers and accounts. **GitHub Actions** lints and validates every push and deploys the dbt models from `main`. I connected **Power BI** to the final tables and also built my own **Streamlit** dashboard on top of them.

Everything except Snowflake runs on my laptop: the services in Docker, and the producer and consumer scripts in a Python virtual environment.

**What's in here**

- Change data capture with Debezium (Postgres logical replication, `pgoutput`), so nothing polls the source database
- A medallion layout in Snowflake: raw JSON (bronze) → typed staging views (silver) → dimensions and facts (gold)
- SCD Type 2 with dbt snapshots, tested end to end with a real `UPDATE` in Postgres
- An incremental fact table
- Two Airflow DAGs: one loads MinIO → Snowflake, one runs `dbt snapshot` then the marts
- CI (ruff + `dbt compile`) and CD (`dbt run` + `dbt test`) with GitHub Actions
- Every container runs natively on arm64 (Apple silicon)
- Two scripts of my own: a one-command health check of the whole pipeline (17 checks), and a one-command move to a new Snowflake account for when a free trial runs out
- A Streamlit dashboard that reads Snowflake live, or a CSV snapshot when no Snowflake account is available

---

## Table of contents

1. [Architecture](#architecture)
2. [How the data moves](#how-the-data-moves)
3. [Tech stack](#tech-stack)
4. [The machine I built it on](#the-machine-i-built-it-on)
5. [Repository structure](#repository-structure)
6. [What every file does](#what-every-file-does)
7. [Set it up yourself](#set-it-up-yourself)
8. [Snowflake is paid: running on free trials](#snowflake-is-paid-running-on-free-trials)
9. [Checking the whole pipeline in one command](#checking-the-whole-pipeline-in-one-command)
10. [Day-to-day: starting, stopping and starting over](#day-to-day-starting-stopping-and-starting-over)
11. [Running it on Windows, Linux or Intel](#running-it-on-windows-linux-or-intel)
12. [Troubleshooting](#troubleshooting)
13. [What I ended up with](#what-i-ended-up-with)
14. [Known limitations and what I'd improve](#known-limitations-and-what-id-improve)

---

## Architecture

![Architecture of the banking CDC pipeline](docs/images/architecture.png)

A note on the diagram: the landing zone is drawn as Amazon S3, but locally it's **MinIO** (the community "Silo" build). MinIO speaks the same S3 API, so the code talks to it with `boto3` exactly as it would talk to S3. Only the endpoint URL is different.

| Layer | Tool | Runs where |
|---|---|---|
| Source database (OLTP) | PostgreSQL 15 | Docker |
| Change data capture | Debezium on Kafka Connect | Docker |
| Event streaming | Kafka + ZooKeeper | Docker |
| Data producer | `faker_generator.py` | My laptop (Python venv) |
| Kafka → lake consumer | `kafka_to_minio.py` | My laptop (Python venv) |
| Landing zone / data lake | MinIO (S3-compatible) | Docker |
| Orchestration | Apache Airflow 2.9.3 | Docker |
| Warehouse | Snowflake | Cloud (free trial) |
| Transformations | dbt (inside Airflow and on my laptop) | Docker + laptop |
| CI/CD | GitHub Actions | GitHub runners |
| Visualization | Power BI (web) and Streamlit | Cloud / laptop |

---

## How the data moves

1. **Source.** `postgres/schema.sql` creates three tables in a database called `banking`: `customers`, `accounts` and `transactions`. Postgres is started with `wal_level=logical`, which is what lets Debezium read changes from the write-ahead log.
2. **Producer.** `data-generator/faker_generator.py` inserts fake data in a loop. Each iteration adds 10 customers, 2 accounts per customer (20 accounts) and 50 transactions (deposits, withdrawals and transfers between accounts), then sleeps for 2 seconds.
3. **Change data capture.** `kafka-debezium/generate_and_post_connector.py` registers a Debezium Postgres connector through the Kafka Connect REST API. Debezium first snapshots the rows that already exist, then streams every new insert and update into three Kafka topics:
   - `banking_server.public.customers`
   - `banking_server.public.accounts`
   - `banking_server.public.transactions`
4. **Landing.** `consumer/kafka_to_minio.py` reads those topics, takes the row from each event (`payload.after`, the row as it looks after the change), and buffers it per table. Every 50 rows it writes a Parquet file to the MinIO bucket `raw`:
   ```
   raw/customers/date=2026-12-02/customers_143015123456.parquet
   raw/accounts/date=2026-12-02/accounts_143015234567.parquet
   raw/transactions/date=2026-12-02/transactions_143015345678.parquet
   ```
5. **Load (bronze).** The Airflow DAG `minio_to_snowflake_banking` downloads the Parquet files, `PUT`s them into each table's Snowflake stage and runs `COPY INTO`. Each raw table has a single `VARIANT` column called `v`, and every CDC event becomes one row of JSON. Snowflake remembers which files it has already loaded, so running the DAG again doesn't create duplicates.
6. **Staging (silver).** dbt views pull typed columns out of the JSON (`v:id::string`, `v:email::string`, ...). For customers and accounts, staging keeps only the newest version of each ID.
7. **History.** dbt snapshots (`check` strategy) compare the staging rows with what they stored last time. When a tracked column changes, the old row gets a `dbt_valid_to` date and a new current row is added. That's SCD Type 2.
8. **Marts (gold).** `dim_customers` and `dim_accounts` are built from the snapshots and get `effective_from`, `effective_to` and `is_current`. `fact_transactions` is an incremental table keyed on `transaction_id`, with `customer_id` joined in from accounts.
9. **Orchestration.** The `SCD2_snapshots` DAG runs `dbt snapshot` and then `dbt run --select marts` once a day.
10. **CI/CD.** On every push and pull request, CI lints the Python with ruff and compiles the dbt project against Snowflake. On every push to `main`, CD runs `dbt run` and `dbt test`.
11. **Reporting.** Power BI (DirectQuery) and the Streamlit dashboard read `BANKING.ANALYTICS`.

### What ends up in Snowflake

| Schema | Object | Type | What it holds |
|---|---|---|---|
| `BANKING.RAW` | `CUSTOMERS`, `ACCOUNTS`, `TRANSACTIONS` | table, one `VARIANT` column `v` | Every CDC event as JSON (bronze) |
| `BANKING.ANALYTICS` | `STG_CUSTOMERS`, `STG_ACCOUNTS`, `STG_TRANSACTIONS` | view | Typed columns, latest version per ID (silver) |
| `BANKING.ANALYTICS` | `CUSTOMERS_SNAPSHOT`, `ACCOUNTS_SNAPSHOT` | table (dbt snapshot) | Full history with `dbt_valid_from` / `dbt_valid_to` |
| `BANKING.ANALYTICS` | `DIM_CUSTOMERS`, `DIM_ACCOUNTS` | table | SCD2 dimensions with `is_current` (gold) |
| `BANKING.ANALYTICS` | `FACT_TRANSACTIONS` | incremental table | One row per transaction (gold) |

---

## Tech stack

| Tool | Version I used | Role |
|---|---|---|
| PostgreSQL | 15 | Source OLTP database (a second instance holds Airflow's metadata) |
| Debezium Connect | 2.7.3.Final | CDC connector |
| Apache Kafka / ZooKeeper | Confluent 7.4.1 / 7.4.0 | Event streaming |
| MinIO (Silo build) | `pgsty/silo:latest` | S3-compatible landing zone |
| Apache Airflow | 2.9.3 | Orchestration |
| dbt-core / dbt-snowflake | 1.12.6 / 1.12.5 | Transformations, snapshots, tests |
| Snowflake | Free trial, X-Small warehouse | Cloud data warehouse |
| Python | 3.12 locally (managed with uv), 3.11 in CI | Producer, consumer, DAGs, scripts |
| Libraries | psycopg2, Faker, kafka-python, boto3, pandas, fastparquet, python-dotenv, requests, PyYAML | See `requirements.txt` |
| Streamlit + Altair | Streamlit ≥ 1.50, Altair ≥ 5 | Dashboard |
| Power BI | Web service (app.powerbi.com) | Reporting |
| Docker Desktop + Docker Compose | Compose v2 | Runs all local services |
| GitHub Actions | `ubuntu-latest` runners | CI/CD |
| ruff | 0.17 locally (CI installs the latest) | Python linting, import order included |

---

## The machine I built it on

| | |
|---|---|
| Computer | MacBook Air, Apple M5 chip |
| CPU / GPU | 10-core CPU, 10-core GPU |
| Memory | 32 GB |
| Storage | 512 GB SSD |
| Architecture | arm64 (Apple silicon) |
| Operating system | macOS Tahoe |
| Shell | zsh |
| Docker | Docker Desktop (installed with Homebrew), about 7.5 GB of memory given to Docker |
| Python | uv (from Homebrew) managing Python 3.12, one `.venv` inside the project |
| Git | Apple's Git, GitHub over SSH, GitHub CLI (`gh`) |
| Other tools | VS Code, DBeaver Community (to look inside Postgres), Snowsight (Snowflake's web UI) |

You don't need a machine this big. The Docker stack (8 long-running containers) ran comfortably with about 7.5 GB of memory given to Docker. Leave several GB of free disk for the images.

Every image in `docker-compose.yml` has an arm64 build, so nothing runs through emulation on Apple silicon. The same file works on Intel and AMD machines too.

---

## Repository structure

```
banking-cdc-pipeline/
├── .github/
│   └── workflows/
│       ├── ci.yml                      # lint + dbt compile on every push / PR
│       └── cd.yml                      # dbt run + dbt test on every push to main
├── .streamlit/
│   └── config.toml                     # dashboard theme colours
├── banking_dbt/                        # the dbt project
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── sources.yml                 # points dbt at BANKING.RAW
│   │   ├── staging/                    # stg_customers, stg_accounts, stg_transactions (views)
│   │   └── marts/
│   │       ├── dimesnsions/            # dim_customers, dim_accounts (folder name has a typo; harmless)
│   │       └── facts/                  # fact_transactions (incremental)
│   └── snapshots/                      # customers_snapshot, accounts_snapshot (SCD2)
├── consumer/
│   └── kafka_to_minio.py               # Kafka topics → Parquet files in MinIO
├── dashboard/
│   ├── app.py                          # the Streamlit app
│   ├── data_source.py                  # loads the marts from Snowflake or from CSV
│   ├── export_snapshot.py              # saves the marts to CSV
│   ├── requirements.txt                # streamlit, altair, pandas
│   ├── README.md
│   └── data/                           # CSV snapshot of the marts + snapshot_meta.json
├── data-generator/
│   └── faker_generator.py              # writes fake banking data into Postgres
├── docker/
│   └── dags/
│       ├── minio_to_snowflake_dag.py   # DAG: MinIO → Snowflake RAW (every minute when ON)
│       └── scd_snapshots.py            # DAG: dbt snapshot → dbt run marts (daily)
├── docs/
│   └── images/                         # architecture diagram and screenshots
├── kafka-debezium/
│   └── generate_and_post_connector.py  # registers the Debezium connector
├── ops/
│   ├── pipeline_config.py              # shared paths, names and helpers for the two scripts below
│   ├── switch_snowflake_account.py     # moves everything to a new Snowflake account
│   └── verify_pipeline.py              # read-only end-to-end health check
├── postgres/
│   └── schema.sql                      # source tables
├── docker-compose.yml                  # all local services
├── dockerfile-airflow.dockerfile       # Airflow image with dbt in its own venv
├── requirements.txt                    # Python packages for the scripts and local dbt
└── .gitignore
```

### Files you create yourself (they're in `.gitignore`)

| File | Used by |
|---|---|
| `.env` (project root) | Docker Compose (Postgres, MinIO and Airflow database settings) |
| `data-generator/.env` | `faker_generator.py` |
| `kafka-debezium/.env` | `generate_and_post_connector.py` |
| `consumer/.env` | `kafka_to_minio.py` |
| `docker/dags/.env` | The load DAG, the dashboard and both ops scripts (MinIO + Snowflake settings) |
| `~/.dbt/profiles.yml` | dbt when I run it on my laptop |
| `banking_dbt/.dbt/profiles.yml` | dbt inside Airflow (mounted into the containers) |
| `.venv/` | The Python virtual environment |
| `docker/postgres/`, `docker/minio/`, `docker/logs/`, `docker/plugins/` | Data and logs that Docker writes |

---

## What every file does

### Infrastructure

**`docker-compose.yml`** starts nine services on one network called `banking-mds-net`:

| Service | Image | What it's for |
|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.4.0` | Coordinates Kafka |
| `kafka` | `confluentinc/cp-kafka:7.4.1` | Message broker. Containers reach it at `kafka:9092`; my laptop reaches it at `localhost:29092` |
| `connect` | `debezium/connect:2.7.3.Final` | Kafka Connect with the Debezium connectors (REST API on port 8083) |
| `postgres` | `postgres:15` | The `banking` source database, started with `wal_level=logical`. Data is kept in `docker/postgres/data` |
| `minio` | `pgsty/silo:latest` | S3-compatible storage (API on 9000, web console on 9001). Data is kept in `docker/minio/data` |
| `airflow-init` | built from `dockerfile-airflow.dockerfile` | Runs once: creates Airflow's tables and the `admin` / `admin` login, then exits with code 0 |
| `airflow-webserver` | same image | Airflow UI on port 8080. Waits for `airflow-init` to finish |
| `airflow-scheduler` | same image | Runs the DAGs. Waits for `airflow-init` to finish |
| `airflow-postgres` | `postgres:15` | Airflow's own metadata database (port 5433 on my laptop so it doesn't clash with the banking one) |

Both Airflow containers mount `docker/dags` (the DAGs and their `.env`), `docker/logs`, `docker/plugins`, the whole `banking_dbt` project at `/opt/airflow/banking_dbt`, and `banking_dbt/.dbt` at `/home/airflow/.dbt` (where dbt looks for `profiles.yml`).

**`dockerfile-airflow.dockerfile`** extends `apache/airflow:2.9.3`. It installs `dbt-core==1.12.6` and `dbt-snowflake==1.12.5` into their own virtual environment (`/home/airflow/dbt_venv`) and links the `dbt` command onto Airflow's `PATH`. I put dbt in a separate venv because installing it straight into Airflow's Python upgrades about a dozen of Airflow's own dependencies (the Snowflake connector, protobuf, cryptography and others), which can break Airflow in quiet ways.

**`postgres/schema.sql`** creates the source tables:

| Table | Columns |
|---|---|
| `customers` | `id` (serial PK), `first_name`, `last_name`, `email` (unique), `created_at` |
| `accounts` | `id` (serial PK), `customer_id` (FK → customers), `account_type`, `balance` (≥ 0), `currency` (default `USD`), `created_at` |
| `transactions` | `id` (bigserial PK), `account_id` (FK → accounts), `txn_type` (`DEPOSIT` / `WITHDRAWAL` / `TRANSFER`), `amount` (> 0), `related_account_id` (for transfers), `status` (default `COMPLETED`), `created_at` |

It also adds an index on `transactions(account_id, created_at)`.

**`requirements.txt`** has everything the laptop-side scripts need: `psycopg2-binary`, `faker`, `pyyaml`, `python-dotenv`, `requests`, `kafka-python`, `boto3`, `fastparquet`, `pandas` and `dbt-snowflake` (which also brings in `snowflake-connector-python`).

**`.gitignore`** keeps every `.env` file, the dbt profile folder, Docker's data and log folders, dbt's `target/` and `logs/`, caches and `.venv/` out of Git.

### Ingestion scripts (run on the laptop)

**`data-generator/faker_generator.py`**
- Connects to Postgres with the settings in `data-generator/.env` (`localhost:5432`).
- Each iteration inserts 10 customers (Faker names and unique emails), 2 accounts each (`SAVINGS` or `CHECKING`, opening balance between $10 and $1,000, USD) and 50 transactions on random accounts from that iteration. Amounts are $1 to $1,000. Transfers get a `related_account_id`. Every transaction is `COMPLETED`.
- Loops every 2 seconds until Control+C. `--once` runs a single iteration and exits.
- Uses autocommit, so every row is committed (and seen by Debezium) straight away.

**`kafka-debezium/generate_and_post_connector.py`**
- Builds the connector config in memory and `POST`s it to `http://localhost:8083/connectors`.
- Settings: connector `postgres-connector`, plugin `pgoutput`, replication slot `banking_slot`, topic prefix `banking_server`, only the three `public` tables, a publication created automatically for just those tables (`publication.autocreate.mode=filtered`), no tombstone events, and decimals sent as plain numbers (`decimal.handling.mode=double`).
- Prints `✅ Connector created successfully!` (HTTP 201), `⚠️ Connector already exists.` (409) or the error.
- Its `.env` says `POSTGRES_HOST=postgres`, not `localhost`. The script itself only talks to `localhost:8083`, but it passes these settings to Debezium, and Debezium runs inside Docker, where the database is called `postgres`.

**`consumer/kafka_to_minio.py`**
- Subscribes to the three CDC topics as consumer group `minio-landing-group`, starting from the earliest offset.
- For each message it keeps `payload.after` (the new row). Delete events have no `after`, so they're skipped.
- Buffers rows per table. At 50 rows it writes a Parquet file (fastparquet) to a temporary local file, uploads it to `s3://raw/<table>/date=<YYYY-MM-DD>/<table>_<HHMMSSffffff>.parquet`, then deletes the local file.
- Creates the `raw` bucket if it doesn't exist.
- Runs until Control+C. Offsets are committed automatically as messages are read, so rows still in a half-full buffer when you stop it are not read again next time (see [Known limitations](#known-limitations-and-what-id-improve)).

### Airflow DAGs (run inside Docker)

**`docker/dags/minio_to_snowflake_dag.py`**, DAG id `minio_to_snowflake_banking`
- Schedule: every minute (`*/1 * * * *`), no catch-up, 1 retry after 1 minute.
- Task `download_minio`: lists every object under `customers/`, `accounts/` and `transactions/` in the bucket and downloads them to `/tmp/minio_downloads` inside the container. The file lists go to the next task through XCom.
- Task `load_snowflake`: for each table, `PUT file://... @%<table>` (the table's own stage), then `COPY INTO <table> FROM @%<table> FILE_FORMAT=(TYPE=PARQUET) ON_ERROR='CONTINUE'`.
- Reads its settings from `docker/dags/.env`, which sits next to it.
- **I keep this DAG paused.** Every run wakes the Snowflake warehouse, so leaving it on means the warehouse never sleeps. I run it once when new files have landed (see [step 9](#9-load-the-files-into-snowflake)).

**`docker/dags/scd_snapshots.py`**, DAG id `SCD2_snapshots`
- Schedule: daily, no catch-up, tags `dbt` and `snapshots`.
- `dbt_snapshot` → `dbt_run_marts`, both `BashOperator`s that run dbt in `/opt/airflow/banking_dbt` with `--profiles-dir /home/airflow/.dbt`.
- The order matters: the marts read from the snapshots, so the snapshot has to run first.

### dbt project (`banking_dbt/`)

| File | Materialized as | What it does |
|---|---|---|
| `models/sources.yml` | n/a | Declares the source `raw` = `BANKING.RAW.{customers, accounts, transactions}` |
| `models/staging/stg_customers.sql` | view | Extracts `customer_id`, `first_name`, `last_name`, `email`, `created_at` from `v`. Keeps the newest row per customer (`row_number()` over `created_at desc`) |
| `models/staging/stg_accounts.sql` | view | Same for accounts: `account_id`, `customer_id`, `account_type`, `balance`, `currency`, `created_at` |
| `models/staging/stg_transactions.sql` | view | `transaction_id`, `account_id`, `amount`, `transaction_type`, `related_account_id`, `status`, `transaction_time`. No de-duplication, because transactions are only ever inserted |
| `snapshots/customers_snapshot.sql` | snapshot | SCD2 on `customer_id`, watching `first_name`, `last_name` and `email` |
| `snapshots/accounts_snapshot.sql` | snapshot | SCD2 on `account_id`, watching `customer_id`, `account_type` and `balance` |
| `models/marts/dimesnsions/dim_customers.sql` | table | Snapshot rows + `effective_from`, `effective_to`, `is_current` |
| `models/marts/dimesnsions/dim_accounts.sql` | table | Same for accounts |
| `models/marts/facts/fact_transactions.sql` | incremental (`unique_key = transaction_id`) | Transactions joined to accounts to add `customer_id` |
| `dbt_project.yml` | n/a | Project `banking_dbt`, profile `banking_dbt`. The `example:` block is left over from `dbt init` and does nothing |

dbt connects with a profile called `banking_dbt` (target `dev`, database `banking`, schema `analytics`, role `accountadmin`, 4 threads). The run order is always **staging → snapshot → marts**.

### CI/CD (`.github/workflows/`)

**`ci.yml`** runs on pushes to `main` and `dev`, and on pull requests into `main`:
1. Checks out the code and sets up Python 3.11
2. Installs `requirements.txt` and `dbt-snowflake`
3. `ruff check .` (this lints the dashboard and ops scripts too)
4. `pytest tests/` (there are no tests yet, so this step is allowed to pass)
5. Writes a dbt profile from the repository secrets and runs `dbt deps` + `dbt compile` against Snowflake, which checks that every model compiles and that the credentials work

It also starts a throwaway Postgres 15 service using the `POSTGRES_USER` / `POSTGRES_PASSWORD` secrets.

**`cd.yml`** runs on pushes to `main` only. It writes a `prod` profile from the same secrets and runs `dbt deps`, `dbt run` and `dbt test`, which rebuilds the models in Snowflake. The `prod` target points at the same `BANKING.ANALYTICS` schema as my local `dev` target.

How I use Git: I work on `dev`, open a pull request into `main` (CI runs on both), and merging into `main` triggers CD.

### Dashboard (`dashboard/` and `.streamlit/`)

**`dashboard/app.py`** is a Streamlit app with three tabs:
- **Overview:** 8 KPI tiles (transactions, total value, average transaction, net flow, active customers, accounts, average opening balance, orphan transactions), value by transaction type, value by account type, top 10 customers by value and a histogram of amounts. Every chart has a "Data behind this chart" table under it. Sidebar filters for transaction type and account type.
- **Customer history (SCD2):** every customer with more than one version, with valid-from / valid-to dates and the current flag.
- **Data quality:** orphan transactions, accounts without a customer, duplicate transaction IDs, customers with more than one current row, and freshness (latest transaction time and latest dbt load).

**`dashboard/data_source.py`** loads the three marts from one of two sources and gives back the same column types either way:
- **Live (Snowflake):** reads `BANKING.ANALYTICS` with the credentials in `docker/dags/.env`. Environment variables override the file. Results are cached for 10 minutes.
- **Snapshot (CSV):** reads `dashboard/data/*.csv`. This keeps the dashboard working when there's no Snowflake account, for example after a trial ends.

If Snowflake can't be reached, the app falls back to the snapshot on its own. Setting `DASHBOARD_MODE=snapshot` makes it start in snapshot mode.

**`dashboard/export_snapshot.py`** reads the marts from Snowflake and writes `dim_customers.csv`, `dim_accounts.csv`, `fact_transactions.csv` and `snapshot_meta.json` (export time, account, row counts) into `dashboard/data/`.

**`.streamlit/config.toml`** sets the theme (blue `#257de0` as the main colour) and turns off Streamlit's usage statistics.

### Ops scripts (`ops/`)

**`ops/verify_pipeline.py`** is a read-only health check of the whole pipeline. It's covered in [its own section](#checking-the-whole-pipeline-in-one-command).

**`ops/switch_snowflake_account.py`** moves the whole pipeline to a new Snowflake account in one go. It's covered in [the Snowflake section](#snowflake-is-paid-running-on-free-trials).

**`ops/pipeline_config.py`** holds what those two scripts share: file paths, table and DAG names, the setup SQL, `.env` and `profiles.yml` readers and writers, the Snowflake login helper, a helper that turns anything copied from Snowsight (even a full URL) into a plain account identifier, wrappers for `docker compose` / `airflow` / `dbt`, GitHub CLI helpers and the backup function.

---

## Set it up yourself

These are the steps I follow. Commands are for macOS (they work the same on Linux). Windows differences are in [their own section](#running-it-on-windows-linux-or-intel).

Run every command from the project folder. Every terminal tab that runs Python needs the venv active (`source .venv/bin/activate`).

### Ports and logins

| What | Where | Login |
|---|---|---|
| Airflow UI | http://localhost:8080 | `admin` / `admin` |
| MinIO (Silo) console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| MinIO S3 API | http://localhost:9000 | same |
| Kafka Connect / Debezium REST API | http://localhost:8083 | none |
| Kafka from the laptop | `localhost:29092` | none |
| Kafka inside Docker | `kafka:9092` | none |
| Postgres (banking) | `localhost:5432`, database `banking` | `postgres` / `postgres` |
| Postgres (Airflow metadata) | `localhost:5433`, database `airflow` | `airflow` / `airflow` |
| Streamlit dashboard | http://localhost:8501 | none |

These are local development passwords. Change them if you ever expose any of this beyond your own machine.

### 0. What you need

- Docker Desktop (or Docker Engine with Compose v2)
- Python 3.11 or 3.12. I use [uv](https://docs.astral.sh/uv/), but plain `venv` + `pip` works too
- Git
- A Snowflake account. A free trial is enough, but read [the Snowflake section](#snowflake-is-paid-running-on-free-trials) first
- Optional: DBeaver or any SQL client for Postgres, the GitHub CLI (`gh`) if you want the ops scripts to manage your GitHub secrets, and a Power BI account

### 1. Clone the repo and create the Python environment

```bash
git clone https://github.com/rooshikeshbhatt/banking-cdc-pipeline.git
cd banking-cdc-pipeline

uv venv --python 3.12
source .venv/bin/activate
uv pip install -r requirements.txt
uv pip install -r dashboard/requirements.txt
```

Without uv:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r dashboard/requirements.txt
```

### 2. Create the `.env` files

There are five. The scripts that run on the laptop use `localhost`. Anything that runs inside Docker uses the service name (`postgres`, `minio`, `kafka`).

**`.env`** (project root, read by Docker Compose)

```ini
# Postgres (banking source DB)
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=banking

# MinIO
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin

# Airflow metadata DB
AIRFLOW_DB_USER=airflow
AIRFLOW_DB_PASSWORD=airflow
AIRFLOW_DB_NAME=airflow
```

**`data-generator/.env`**

```ini
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=banking
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
```

**`kafka-debezium/.env`** (`postgres`, not `localhost`: Debezium connects from inside Docker)

```ini
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=banking
```

**`consumer/.env`**

```ini
# Kafka
KAFKA_BOOTSTRAP=localhost:29092
KAFKA_GROUP=minio-landing-group

# MinIO
MINIO_ENDPOINT=http://localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=raw
```

**`docker/dags/.env`** (read by the load DAG inside Airflow, and by the dashboard and ops scripts on the laptop)

```ini
# MinIO (as seen from inside Docker)
MINIO_ENDPOINT=http://minio:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=raw
MINIO_LOCAL_DIR=/tmp/minio_downloads

# Snowflake
SNOWFLAKE_ACCOUNT=ORGNAME-ACCOUNTNAME
SNOWFLAKE_USER=YOUR_LOGIN_NAME
SNOWFLAKE_PASSWORD=YOUR_PASSWORD
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DB=banking
SNOWFLAKE_SCHEMA=raw
```

Two Snowflake details that tripped me up:
- **Account:** in Snowsight, click your name (bottom left) → **Session details**. Both the organization-account form (`ABCDEFG-XY12345`) and the locator form (`ab12345.us-east-2.aws`) work for the Python connector and dbt. Power BI only accepted the locator form (see [step 16](#16-power-bi-optional)).
- **User:** use your **login name**, the one you type on the sign-in page. On my trial account that was my email address, not the short username shown in the UI.

### 3. Start the Docker stack

Open Docker Desktop first, then:

```bash
docker compose up -d
docker compose ps
```

The first run builds the Airflow image (with dbt) and pulls the rest, so it takes a few minutes. When it's done, 8 services should be `running` and `airflow-init` should show `Exited (0)`. That's expected: it only sets up Airflow's database and the `admin` login, then stops.

Give Airflow a minute, then open http://localhost:8080 and log in with `admin` / `admin`.

![Docker Desktop with every service running](docs/images/docker-containers.png)

### 4. Create the source tables

```bash
docker compose exec -T postgres psql -U postgres -d banking < postgres/schema.sql
```

You should see `CREATE TABLE` three times and `CREATE INDEX` once. You only do this once.

### 5. Prepare Snowflake and the dbt profiles

You can do this by hand (option A), or let my switch script do it (option B).

**Option A: by hand**

In a Snowsight worksheet:

```sql
alter warehouse COMPUTE_WH set auto_suspend = 60;   -- sleep after 60 s idle, saves credits

create database if not exists banking;
create schema if not exists banking.raw;
create schema if not exists banking.analytics;

create table if not exists banking.raw.customers    (v variant);
create table if not exists banking.raw.accounts     (v variant);
create table if not exists banking.raw.transactions (v variant);
```

Use full names (`banking.raw.customers`). A worksheet's current schema changes when you run `create schema`, so short names can end up in the wrong place.

Then create `~/.dbt/profiles.yml`:

```yaml
banking_dbt:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: ORGNAME-ACCOUNTNAME
      user: YOUR_LOGIN_NAME
      password: YOUR_PASSWORD
      role: accountadmin
      warehouse: COMPUTE_WH
      database: banking
      schema: analytics
      threads: 4
```

Copy it to where Airflow looks for it, and recreate the Airflow containers so they see the file:

```bash
mkdir -p banking_dbt/.dbt
cp ~/.dbt/profiles.yml banking_dbt/.dbt/profiles.yml
docker compose up -d --force-recreate --no-deps airflow-webserver airflow-scheduler
```

**Option B: let the script do it**

With `docker/dags/.env` in place (the Snowflake lines can still be placeholders) and Docker running:

```bash
python ops/switch_snowflake_account.py --skip-reload --skip-github
```

It asks for the account, login name, password and warehouse, tests the login, creates the warehouse settings, database, schemas and raw tables, writes the Snowflake lines in `docker/dags/.env`, writes both `profiles.yml` files and restarts Airflow. `--skip-reload` stops it before loading data (there's nothing in MinIO yet). Leave out `--skip-github` if you've forked the repo and want it to set your GitHub secrets as well.

**Either way, check dbt can connect:**

```bash
cd banking_dbt && dbt debug && cd ..
```

Look for `All checks passed!`.

### 6. Generate some data

```bash
python data-generator/faker_generator.py
```

Let it run for 5 iterations, then press Control+C. That gives 50 customers, 100 accounts and 250 transactions. You can check them in DBeaver, or with:

```bash
docker compose exec postgres psql -U postgres -d banking -c "select (select count(*) from customers) customers, (select count(*) from accounts) accounts, (select count(*) from transactions) transactions;"
```

Tip: stop the generator after a multiple of 5 iterations. Then every table holds a multiple of 50 rows, which is exactly the consumer's batch size, so no rows get stuck in a half-full batch. `--once` runs a single iteration.

### 7. Register the Debezium connector

```bash
python kafka-debezium/generate_and_post_connector.py
curl -s http://localhost:8083/connectors/postgres-connector/status | python -m json.tool
```

The first command should print `✅ Connector created successfully!`. In the status output, `"state": "RUNNING"` should appear twice, once for the connector and once for its task.

Debezium now sends every existing row to Kafka, then keeps streaming new changes. To see how many messages each topic has:

```bash
docker compose exec kafka kafka-get-offsets --bootstrap-server kafka:9092 --topic 'banking_server\.public\..*'
```

### 8. Land the events in MinIO

```bash
python consumer/kafka_to_minio.py
```

You'll see every row printed, then lines like `✅ Uploaded 50 records to s3://raw/customers/date=.../customers_....parquet`. When the uploads stop, press Control+C.

Open http://localhost:9001 (`minioadmin` / `minioadmin`). The bucket `raw` should contain `customers/`, `accounts/` and `transactions/` folders. The console calls itself "Silo"; that's the MinIO build this project uses.

![The raw bucket in MinIO with one folder per table](docs/images/minio-raw-bucket.png)

### 9. Load the files into Snowflake

The easiest way runs the DAG once without switching it on:

```bash
docker compose exec airflow-scheduler airflow dags test minio_to_snowflake_banking
```

Or in the Airflow UI: switch `minio_to_snowflake_banking` on, wait for a run where both tasks are dark green, then switch it off again. It may squeeze in a second run before you switch it off; that's harmless, because Snowflake skips files it has already loaded.

Check the counts in Snowsight:

```sql
select 'customers' as tbl, count(*) from banking.raw.customers
union all select 'accounts', count(*) from banking.raw.accounts
union all select 'transactions', count(*) from banking.raw.transactions;
```

The load uses `ON_ERROR='CONTINUE'`, so it doesn't fail on a bad row. Comparing these counts with Postgres is how you notice if something was skipped.

![Airflow with both DAGs](docs/images/airflow-dags.png)

### 10. Build the models with dbt

```bash
cd banking_dbt
dbt run --select staging    # staging views
dbt snapshot                # SCD2 snapshots
dbt run --select marts      # dimensions and the fact table
cd ..
```

![The RAW and ANALYTICS schemas in Snowflake](docs/images/snowflake-tables.png)

### 11. Watch SCD Type 2 work

This changes one customer's email in Postgres and follows the change all the way to `dim_customers`. It assumes you've done steps 6 to 10 once, with the generator stopped after 5 iterations.

The iteration counts below matter because of the consumer's batches of 50: 4 iterations add 40 new customers, the update becomes the 41st customer event, and 2 more iterations add 20 more. That takes the customer buffer past 50, so the batch containing the update gets written to MinIO.

1. Run the generator for **4 iterations**.
2. In Postgres, find the newest `created_at`:
   ```sql
   select max(created_at) from customers;
   ```
3. Change customer 3, and give the row that newest `created_at` (use single quotes):
   ```sql
   UPDATE customers
   SET email = 'new3@example.com', created_at = '<value from step 2>'
   WHERE id = 3;
   ```
   Why touch `created_at`? An `UPDATE` doesn't change it, and staging picks the newest version of a customer by `created_at`. Without this, staging has two rows for customer 3 with the same timestamp and can't tell which is newer.
4. Run the generator for **2 more iterations**.
5. Run the consumer ([step 8](#8-land-the-events-in-minio)), then the load ([step 9](#9-load-the-files-into-snowflake)).
6. Raw now has two rows for customer 3:
   ```sql
   select v:id, v:email, v:created_at from banking.raw.customers where v:id = 3;
   ```
7. Rebuild:
   ```bash
   cd banking_dbt && dbt run --select staging && dbt snapshot && dbt run --select marts && cd ..
   ```
8. Check the dimension:
   ```sql
   select customer_id, email, effective_from, effective_to, is_current
   from banking.analytics.dim_customers
   where customer_id = '3'
   order by effective_from;
   ```
   Two rows: the old email with an `effective_to` date and `is_current = FALSE`, and `new3@example.com` with `is_current = TRUE`.

This only works because the snapshot had already run once before the update arrived ([step 10](#10-build-the-models-with-dbt)). A snapshot compares what staging shows now with what it saved last time, so history builds up between snapshot runs. That's why the snapshot runs on a schedule.

![Customer 3 before and after the change in dim_customers](docs/images/scd2-customer-3.png)

### 12. Let Airflow run dbt

In the Airflow UI, switch on `SCD2_snapshots`. It runs `dbt snapshot` and then `dbt run --select marts` once a day. Press ▶ to run it straight away and check both tasks turn green. One run a day keeps the warehouse awake for about a minute.

To check the task order:

```bash
docker compose exec airflow-scheduler airflow dags show SCD2_snapshots
```

### 13. Open the dashboard

```bash
streamlit run dashboard/app.py
```

It opens at http://localhost:8501. The sidebar lets you pick **Live (Snowflake)** or **Snapshot (CSV)**. Stop it with Control+C. While it's open in live mode, it queries Snowflake at most once every 10 minutes.

To refresh the CSV snapshot from Snowflake (do this before a trial ends):

```bash
python dashboard/export_snapshot.py
```

![Dashboard overview](docs/images/dashboard-overview.png)

![Dashboard customer history (SCD2) tab](docs/images/dashboard-scd2.png)

![Dashboard data quality tab](docs/images/dashboard-data-quality.png)

### 14. Check everything end to end

```bash
python ops/verify_pipeline.py
```

See [Checking the whole pipeline in one command](#checking-the-whole-pipeline-in-one-command).

### 15. CI/CD on your own fork

Fork the repo, then add six secrets under **Settings → Secrets and variables → Actions**:

| Secret | Value |
|---|---|
| `SNOWFLAKE_ACCOUNT` | Your account identifier |
| `SNOWFLAKE_USER` | Your login name |
| `SNOWFLAKE_PASSWORD` | Your password |
| `SNOWFLAKE_WAREHOUSE` | `COMPUTE_WH` |
| `POSTGRES_USER` | `postgres` (for CI's throwaway Postgres) |
| `POSTGRES_PASSWORD` | `postgres` |

With the GitHub CLI it's one line each, for example:

```bash
gh secret set SNOWFLAKE_ACCOUNT --repo <you>/banking-cdc-pipeline
```

Push to `dev` or open a pull request to run CI. Push or merge to `main` to run CD. Each CD run wakes the warehouse for about a minute.

![GitHub Actions runs](docs/images/github-actions.png)

### 16. Power BI (optional)

Power BI Desktop only runs on Windows, so on my Mac I used the Power BI web service (app.powerbi.com):

1. **Get data → Snowflake.**
2. **Server:** the locator URL from Snowsight's Session details, for example `ab12345.us-east-2.aws.snowflakecomputing.com`. The organization-account form gave me "Invalid credentials" without Snowflake ever recording a login attempt.
3. **Warehouse:** `COMPUTE_WH`. **Mode:** DirectQuery.
4. The web version has no Load button. Use **Transform data → Create** to make the semantic model.
5. I added these measures to `FACT_TRANSACTIONS`: Total Transactions, Total Value, Avg Transaction, Deposits, Withdrawals, Net Flow, Active Customers, Accounts, Orphan Transactions and Avg Opening Balance. The customer and account measures filter on `IS_CURRENT` inside the measure. I didn't use a page filter, because that would hide the orphan rows.

Clicking a report together in the browser was slow, so I built the Streamlit dashboard for the actual visuals. Power BI stays connected to the same marts.

---

## Snowflake is paid: running on free trials

Everything in this project is free and local **except Snowflake**. Snowflake is a paid cloud service. The free trial gives you about $400 of credit, and it ends after 30 days or when the credit runs out, whichever comes first. After that the account is suspended, and the pipeline's Snowflake side stops working until you move to another account.

### What actually costs credits here

Only a running warehouse uses compute credits. `COMPUTE_WH` is X-Small and suspends itself after 60 seconds idle, so what matters is how often something wakes it:

| What | How often it wakes the warehouse |
|---|---|
| `minio_to_snowflake_banking` left **on** | Every minute, all day, all night. **This is what drained my first trial.** Keep it paused and run it once when needed |
| `SCD2_snapshots` | Once a day, about a minute |
| CD workflow | About a minute per push to `main` |
| CI workflow | Briefly per push / pull request (`dbt compile`) |
| Dashboard in live mode | At most once every 10 minutes while it's open |
| `verify_pipeline.py` | About a minute per run |

### What has to change when you move to a new account

When a trial ends, nothing local is lost: Postgres, Kafka, the Parquet files in MinIO and the dbt code are all still there. Only the Snowflake side is gone. But the account details live in several places, and moving by hand means:

1. Creating the warehouse settings, database, schemas and raw tables again
2. Editing `docker/dags/.env`
3. Editing `~/.dbt/profiles.yml`
4. Editing `banking_dbt/.dbt/profiles.yml`
5. Updating four GitHub secrets (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`)
6. Restarting Airflow, and recreating its containers if the `banking_dbt/.dbt` folder was replaced (otherwise they keep reading the old file)
7. Reloading every raw file from MinIO into the new account
8. Rebuilding dbt in the right order: staging, snapshot, marts
9. Pointing Power BI at the new server

I did all of this by hand the first time my trial ran out. Miss one place and something quietly keeps using the old account. For example, Airflow can keep reading an old `profiles.yml` while dbt on your laptop works fine.

### The script that does it for you

So I wrote `ops/switch_snowflake_account.py`. With Docker running and the venv active:

```bash
python ops/switch_snowflake_account.py
```

It goes through eight steps and stops at the first problem:

1. **Asks** for the new account (paste anything from Snowsight, even the full URL), login name, password (hidden; Enter keeps the current one) and warehouse.
2. **Tests the login.** If it fails, nothing has been changed.
3. **Creates** the warehouse (X-Small, auto-suspend 60 s, auto-resume), `BANKING`, `BANKING.RAW`, `BANKING.ANALYTICS` and the three raw tables. Everything uses `if not exists`, so it's safe to run again.
4. **Backs up** `docker/dags/.env` and both `profiles.yml` files to `~/banking-cdc-backups/<timestamp>/` (outside the repo, never committed), then updates all three. The files are rewritten in place, so Docker's bind mounts keep working.
5. **Updates the GitHub secrets** with `gh secret set`. If `gh` isn't installed or logged in, it prints exactly what to change on github.com instead.
6. **Restarts Airflow** (or recreates its containers if the `banking_dbt/.dbt` folder had to be created).
7. **Reloads every raw file from MinIO** with one `airflow dags test minio_to_snowflake_banking`. That runs the load once without switching the DAG on, so it can't start running every minute. Then it checks the raw tables aren't empty.
8. **Rebuilds dbt:** staging views, snapshots, then marts.

Options:

| Flag | Effect |
|---|---|
| `--skip-github` | Don't touch GitHub secrets |
| `--skip-reload` | Stop after step 6 (no data reload, no dbt). Useful for first-time setup |
| `--yes` | Don't ask for confirmation |

Afterwards:

```bash
python ops/verify_pipeline.py
```

On a fresh account, expect 16 ✅ and one ⚠️: **"SCD2 history: 0 customer(s) with more than one version (normal for a fresh account)"**. Staging only keeps the newest version of each customer, so the first snapshot on a new account sees just the current email of customer 3. History starts building again the next time a customer changes.

Two things the script leaves alone on purpose:
- **Power BI.** Update the semantic model's server and credentials yourself. The script prints a reminder.
- **The dashboard's CSV snapshot.** It still holds the old account's SCD2 history, which a fresh account can't rebuild. Only re-export it if you want the new account's data.

### How I switch to a new trial

1. Export the dashboard snapshot while the old account still works: `python dashboard/export_snapshot.py`
2. Sign up for a new trial (reusing my email address worked for me).
3. `python ops/switch_snowflake_account.py`
4. `python ops/verify_pipeline.py`
5. Update Power BI if I'm using it.

---

## Checking the whole pipeline in one command

```bash
python ops/verify_pipeline.py
```

It only reads; nothing is changed. Each check prints ✅, ⚠️, ❌ or ➖ (skipped), and the script exits with code 1 if anything fails, so it can be used in scripts too.

| Area | Check |
|---|---|
| Config files | `docker/dags/.env`, `~/.dbt/profiles.yml` and `banking_dbt/.dbt/profiles.yml` all point to the same account, user, password and warehouse |
| Docker services | All 8 long-running services are up and `airflow-init` exited cleanly |
| Postgres (source) | Row counts of the three tables |
| Debezium connector | Connector and task are `RUNNING` |
| Kafka topics | All three CDC topics exist, with their message counts |
| MinIO landing zone | Number of Parquet files per table in the bucket |
| Airflow DAGs | No import errors, both DAGs present, and a warning if the every-minute load DAG is on |
| Airflow sees settings | The `.env` and dbt profile *inside* the container match the files on the laptop (this catches stale bind mounts) |
| dbt debug | Profile valid and connection OK |
| Snowflake login | User, account and region |
| Snowflake raw | Row counts of the three raw tables |
| dbt marts | The marts exist, the fact table has as many rows as distinct raw transactions, plus current customers and accounts |
| SCD2 history | How many customers have more than one version |
| Dashboard live mode | The dashboard can read all three marts from Snowflake |
| Dashboard snapshot | The CSV snapshot exists, with its export date and account |
| GitHub secrets | All six secrets exist (needs `gh`) |
| GitHub Actions | Result of the latest CI and CD runs (needs `gh`) |

My last run: **17 ✅, 0 ⚠️, 0 ❌**.

![verify_pipeline.py with every check passing](docs/images/verify-pipeline.png)

---

## Day-to-day: starting, stopping and starting over

### Start

```bash
open -a Docker          # or open Docker Desktop yourself
docker compose start
source .venv/bin/activate
```

### Stop

```bash
docker compose stop
```

Use `stop`, not `down`. Kafka has no named volume in this compose file, so `down` (which removes the containers) loses the topics, and with them Debezium's saved connector config and offsets. Postgres and MinIO keep their data in `docker/` either way.

Before stopping, make sure `minio_to_snowflake_banking` is paused.

### Start over from a clean slate

I used this to re-run the whole pipeline from zero and compare row counts at every stage. The order matters.

1. **Debezium:** stop the connector, reset its offsets (important, or it carries on from where it was), then delete it:
   ```bash
   curl -s -X PUT http://localhost:8083/connectors/postgres-connector/stop
   sleep 3
   curl -s -X DELETE http://localhost:8083/connectors/postgres-connector/offsets
   curl -s -X DELETE http://localhost:8083/connectors/postgres-connector
   ```
2. **Postgres** (close DBeaver first so nothing holds a lock):
   ```sql
   select pg_drop_replication_slot(slot_name) from pg_replication_slots where database = 'banking';
   drop publication if exists dbz_publication;
   truncate transactions, accounts, customers restart identity cascade;
   ```
3. **Kafka:** delete the CDC topics and the consumer group:
   ```bash
   docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --delete --topic 'banking_server\.public\..*'
   docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:9092 --delete --group minio-landing-group
   ```
4. **MinIO:** delete everything in `raw` and the bucket itself in the console (the consumer creates it again).
5. **Airflow:** use the trash icon on the DAG's row. This deletes its run history only; the DAG comes back paused.
6. **Snowflake:** empty the raw tables and drop the dbt objects, or just use a fresh account:
   ```sql
   truncate table banking.raw.customers;
   truncate table banking.raw.accounts;
   truncate table banking.raw.transactions;
   drop schema if exists banking.analytics;
   create schema banking.analytics;
   ```

Then start again from [step 6](#6-generate-some-data).

---

## Running it on Windows, Linux or Intel

I only tested the final version on my Mac, but nothing in it is Mac-only. Every image has amd64 and arm64 builds, and Kafka advertises `localhost:29092` to the host, which works with Docker Desktop on Windows and with Docker on Linux.

What changes on Windows (PowerShell):

| macOS / Linux | Windows |
|---|---|
| `source .venv/bin/activate` | `.venv\Scripts\activate` |
| `uv venv --python 3.12` or `python3 -m venv .venv` | `python -m venv .venv` |
| `docker compose exec -T postgres psql -U postgres -d banking < postgres/schema.sql` | `Get-Content postgres/schema.sql \| docker compose exec -T postgres psql -U postgres -d banking` |
| `~/.dbt/profiles.yml` | `C:\Users\<you>\.dbt\profiles.yml` |
| `curl -s URL \| python -m json.tool` | `Invoke-RestMethod URL` |
| `open -a Docker` | Start Docker Desktop from the Start menu |
| Control+C | Ctrl+C |

`docker`, `docker compose`, `dbt`, `airflow` and `git` commands are the same everywhere.

The ops scripts back up to `~/banking-cdc-backups` and call `docker`, `dbt` and `gh`. They're plain Python, but I've only run them on macOS.

---

## Troubleshooting

These are the problems I actually ran into, and what fixed them.

| Problem | Cause | Fix |
|---|---|---|
| `pull access denied for minio/minio` | MinIO's official images were taken off Docker Hub | The compose file uses `pgsty/silo`, a community build with the same commands, settings, ports and console. The console says "Silo"; that's normal |
| `no matching manifest for linux/arm64` for Debezium | Debezium 2.2 only has an amd64 image | The compose file uses `debezium/connect:2.7.3.Final`, which has arm64 |
| The consumer can't connect to Kafka at `host.docker.internal` | On macOS that name only resolves inside containers, not on the Mac itself | Kafka advertises `PLAINTEXT_HOST://localhost:29092` and `consumer/.env` uses `KAFKA_BOOTSTRAP=localhost:29092` |
| Airflow webserver and scheduler keep restarting on a fresh machine, or the `admin` login doesn't exist | Nothing initialized Airflow's metadata database | The `airflow-init` service runs `db migrate` and creates the user before the others start |
| Installing dbt in the Airflow image changed Airflow's own packages | An unpinned `pip install dbt-core dbt-snowflake` upgrades about a dozen of Airflow's dependencies | dbt lives in its own venv inside the image (`dockerfile-airflow.dockerfile`) |
| Inside Airflow, `ls /home/airflow/.dbt` says `Operation not permitted`, or the `SCD2_snapshots` DAG still uses old credentials | The `banking_dbt/.dbt` folder was replaced, and the containers still point at the old one | `docker compose up -d --force-recreate --no-deps airflow-webserver airflow-scheduler` |
| A new DAG doesn't show up | Airflow only rescans the DAG folder every few minutes, or the file has an import error | Wait a few minutes, then `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| Snowflake credits disappear fast | `minio_to_snowflake_banking` was left on and runs every minute | Pause it and use `airflow dags test` for one-off loads |
| Snowflake login fails from dbt or Airflow with the right password | The short username was used instead of the login name | Put the login name in `SNOWFLAKE_USER` and in both profiles |
| Power BI says "Invalid credentials" and Snowflake has no record of a login | The organization-account server format | Use the locator URL from Session details: `<locator>.<region>.<cloud>.snowflakecomputing.com` |
| Snowflake has fewer rows than Postgres | The consumer only writes full batches of 50, and anything left in the buffer is lost on Control+C | Stop the generator after a multiple of 5 iterations. See [Known limitations](#known-limitations-and-what-id-improve) |
| The load DAG ran twice | It was switched on for slightly too long | Harmless: `COPY INTO` skips files that were already loaded |
| GitHub Actions doesn't start after a push ("Get started" / "No workflows found") | A GitHub incident affecting Actions | Check githubstatus.com. Runs appeared on their own once it was fixed |

Warnings you can ignore:
- Docker Compose: `` the attribute `version` is obsolete ``
- Airflow UI banner about the SequentialExecutor (fine for a local setup)
- kafka-python's `DeprecationWarning` about `value_deserializer`, and pandas' deprecation warning for the `fastparquet` engine
- snowflake-connector's `FutureWarning` about `enable_server_session_keep_alive_auto_detection`

---

## What I ended up with

After a clean re-run of the whole pipeline on a fresh Snowflake account, including the SCD2 test:

| Stage | Customers | Accounts | Transactions |
|---|---|---|---|
| Postgres | 110 | 220 | 550 |
| Kafka messages | 111 (110 inserts + 1 update) | 220 | 550 |
| Snowflake raw | 100 | 200 | 550 |
| `dim_customers` / `dim_accounts` / `fact_transactions` | 100 rows (99 customers + 1 old version of customer 3) | 200 | 550 |

The gap between Kafka and Snowflake is the consumer's last half-full batch (see below).

Dashboard numbers: 550 transactions worth $271,608.09 in total (average $493.83), net flow $4,025.09 (deposits $98.3K, withdrawals $94.2K, transfers $79.1K), 99 active customers, 200 accounts, average opening balance $502.62 and 50 orphan transactions. `verify_pipeline.py`: 17 of 17 checks passing.

---

## Known limitations and what I'd improve

- **The consumer loses its last partial batch.** It writes a file only every 50 rows per table and doesn't flush on shutdown. Offsets are already committed by then, so those rows aren't read again. In my data that left customers 100–110 missing (so accounts 199–200 have no customer) and accounts 201–220 missing (so 50 transactions have no account). I've left them in rather than hiding them; the dashboard's Data quality tab flags them. The fix is to flush on shutdown and on a timer, and commit offsets only after the upload succeeds.
- **The load DAG downloads every file, every run.** It relies on Snowflake's load history to skip old files. Tracking what was already loaded, or using an external stage or Snowpipe, would be cheaper. It also reads at most 1,000 objects per table, because the listing isn't paginated.
- **No `updated_at` column in the source.** Staging picks the newest version by `created_at`, which is why the SCD2 test has to bump `created_at` by hand. A proper `updated_at`, or Debezium's own event timestamp, would fix that.
- **`fact_transactions` has no incremental filter.** It's incremental with a `unique_key`, so it merges, but every run still reads all of staging.
- **No dbt tests or unit tests yet.** CD runs `dbt test` and CI runs `pytest`, but there's nothing to test yet. `unique` / `not_null` / `relationships` tests on the marts are the obvious next step. Note that `dim_customers` has two rows for customer 3 on purpose, so uniqueness belongs on `(customer_id, effective_from)`.
- **CI needs a live Snowflake account.** `dbt compile` logs in, so once a trial ends the CI badge turns red until the secrets point at a new account. Switching CI to `dbt parse` would remove that dependency.
- **`dev` and `prod` share a schema.** CD's `prod` target writes to the same `BANKING.ANALYTICS` as my local runs.
- **Credentials are plain text in `.env` and `profiles.yml`, with password login.** That's fine for a local trial. Key-pair authentication and a secrets manager are what I'd use for anything real.
- **Airflow runs the SequentialExecutor**, one task at a time. Fine for this project, not for real workloads.
