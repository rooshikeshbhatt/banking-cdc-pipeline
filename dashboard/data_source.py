"""Load the dbt marts for the dashboard.

Two sources, same tables:
- live:     straight from Snowflake (BANKING.ANALYTICS), using the credentials in
            docker/dags/.env - the same file the Airflow DAG uses.
- snapshot: CSV copies in dashboard/data/, written by export_snapshot.py. This is
            what keeps the dashboard working when no Snowflake account is available
            (for example on Streamlit Community Cloud, or after a trial ends).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd

DASHBOARD_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = DASHBOARD_DIR.parent
SNAPSHOT_DIR = DASHBOARD_DIR / "data"
SNAPSHOT_META = SNAPSHOT_DIR / "snapshot_meta.json"
ENV_FILE = PROJECT_ROOT / "docker" / "dags" / ".env"

TABLES = ("DIM_CUSTOMERS", "DIM_ACCOUNTS", "FACT_TRANSACTIONS")
ID_COLUMNS = ("CUSTOMER_ID", "ACCOUNT_ID", "TRANSACTION_ID", "RELATED_ACCOUNT_ID")
TIME_COLUMNS = (
    "CREATED_AT",
    "EFFECTIVE_FROM",
    "EFFECTIVE_TO",
    "TRANSACTION_TIME",
    "LOAD_TIMESTAMP",
)
NUMBER_COLUMNS = ("AMOUNT", "BALANCE")


class LiveDataError(RuntimeError):
    """Snowflake couldn't be read (not configured, login failed, trial ended, ...)."""


def read_env_file(path: Path = ENV_FILE) -> dict[str, str]:
    """Parse a simple KEY=VALUE .env file. Missing file -> empty dict."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def snowflake_settings() -> dict[str, str] | None:
    """Snowflake connection settings, or None if they aren't configured.

    Environment variables win over docker/dags/.env, so the same code also works
    wherever the variables are set directly.
    """
    env = read_env_file()
    for key in list(env) + [k for k in os.environ if k.startswith("SNOWFLAKE_")]:
        if key in os.environ:
            env[key] = os.environ[key]

    required = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD")
    if not all(env.get(key) for key in required):
        return None
    return {
        "account": env["SNOWFLAKE_ACCOUNT"],
        "user": env["SNOWFLAKE_USER"],
        "password": env["SNOWFLAKE_PASSWORD"],
        "warehouse": env.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "database": env.get("SNOWFLAKE_DB", "BANKING").upper(),
        "schema": "ANALYTICS",
        "role": env.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    }


def live_available() -> bool:
    return snowflake_settings() is not None


def snapshot_available() -> bool:
    return all((SNAPSHOT_DIR / f"{table.lower()}.csv").exists() for table in TABLES)


def connect(settings: dict[str, str]):
    """Open a Snowflake connection (imported lazily: snapshot mode doesn't need it)."""
    import snowflake.connector

    return snowflake.connector.connect(
        account=settings["account"],
        user=settings["user"],
        password=settings["password"],
        warehouse=settings["warehouse"],
        database=settings["database"],
        schema=settings["schema"],
        role=settings["role"],
        login_timeout=30,
        network_timeout=60,
        client_session_keep_alive=False,
    )


def query_df(cursor, sql: str) -> pd.DataFrame:
    cursor.execute(sql)
    columns = [col[0].upper() for col in cursor.description]
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Same types whether the data came from Snowflake or from CSV."""
    df = df.copy()
    df.columns = [str(col).upper() for col in df.columns]
    for col in ID_COLUMNS:
        if col in df.columns:
            ids = df[col].astype("string").str.strip()
            ids = ids.str.replace(r"\.0$", "", regex=True)
            df[col] = ids.mask(ids.isin(["", "nan", "None", "<NA>"]))
    for col in TIME_COLUMNS:
        if col in df.columns:
            times = pd.to_datetime(df[col], errors="coerce", utc=True)
            df[col] = times.dt.tz_localize(None)
    for col in NUMBER_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
    if "IS_CURRENT" in df.columns:
        df["IS_CURRENT"] = df["IS_CURRENT"].astype(str).str.lower().isin(["true", "1"])
    return df


def load_live(settings: dict[str, str] | None = None) -> dict[str, pd.DataFrame]:
    settings = settings or snowflake_settings()
    if settings is None:
        raise LiveDataError("Snowflake isn't configured (docker/dags/.env not found).")
    try:
        conn = connect(settings)
    except Exception as exc:
        raise LiveDataError(f"login failed: {exc}") from exc
    try:
        cursor = conn.cursor()
        tables = {}
        for table in TABLES:
            sql = f"select * from {settings['database']}.ANALYTICS.{table}"
            tables[table] = normalize(query_df(cursor, sql))
        return tables
    except Exception as exc:
        raise LiveDataError(f"query failed: {exc}") from exc
    finally:
        conn.close()


def load_snapshot() -> dict[str, pd.DataFrame]:
    tables = {}
    for table in TABLES:
        path = SNAPSHOT_DIR / f"{table.lower()}.csv"
        raw = pd.read_csv(path, dtype={col: "string" for col in ID_COLUMNS})
        tables[table] = normalize(raw)
    return tables


def read_snapshot_meta() -> dict:
    if SNAPSHOT_META.exists():
        return json.loads(SNAPSHOT_META.read_text())
    return {}


def write_snapshot(tables: dict[str, pd.DataFrame], meta: dict) -> list[Path]:
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    written = []
    for table, df in tables.items():
        path = SNAPSHOT_DIR / f"{table.lower()}.csv"
        df.to_csv(path, index=False)
        written.append(path)
    SNAPSHOT_META.write_text(json.dumps(meta, indent=2) + "\n")
    written.append(SNAPSHOT_META)
    return written
