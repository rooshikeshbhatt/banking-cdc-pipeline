"""Shared helpers for the ops scripts (switch_snowflake_account.py, verify_pipeline.py).

Everything here works from the project root and the project's .venv.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_ROOT / "banking_dbt"
DAG_ENV = PROJECT_ROOT / "docker" / "dags" / ".env"
HOME_PROFILE = Path.home() / ".dbt" / "profiles.yml"
PROJECT_PROFILE = DBT_DIR / ".dbt" / "profiles.yml"
BACKUP_ROOT = Path.home() / "banking-cdc-backups"

PROFILE_NAME = "banking_dbt"
DATABASE = "BANKING"
RAW_TABLES = ("CUSTOMERS", "ACCOUNTS", "TRANSACTIONS")
MART_TABLES = ("DIM_CUSTOMERS", "DIM_ACCOUNTS", "FACT_TRANSACTIONS")
LOAD_DAG = "minio_to_snowflake_banking"
DBT_DAG = "SCD2_snapshots"
GITHUB_SECRETS = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD", "SNOWFLAKE_WAREHOUSE")

SETUP_SQL = (
    (
        "create warehouse if not exists {wh} warehouse_size = 'XSMALL' auto_suspend = 60 "
        "auto_resume = true initially_suspended = true"
    ),
    "alter warehouse {wh} set auto_suspend = 60",
    "use warehouse {wh}",
    "create database if not exists BANKING",
    "create schema if not exists BANKING.RAW",
    "create schema if not exists BANKING.ANALYTICS",
    "create table if not exists BANKING.RAW.CUSTOMERS (v variant)",
    "create table if not exists BANKING.RAW.ACCOUNTS (v variant)",
    "create table if not exists BANKING.RAW.TRANSACTIONS (v variant)",
)


# ---------------------------------------------------------------- output
def heading(text: str) -> None:
    print(f"\n━━ {text}")


def ok(text: str) -> None:
    print(f"  ✅ {text}")


def warn(text: str) -> None:
    print(f"  ⚠️  {text}")


def fail(text: str) -> None:
    print(f"  ❌ {text}")


def info(text: str) -> None:
    print(f"     {text}")


# ---------------------------------------------------------------- .env files
def read_env(path: Path = DAG_ENV) -> dict[str, str]:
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


def update_env(path: Path, updates: dict[str, str]) -> None:
    """Change only the given keys; keep every other line (and comment) as it is.

    The file is rewritten in place, so Docker bind mounts keep seeing it.
    """
    lines = path.read_text().splitlines() if path.exists() else []
    remaining = dict(updates)
    out = []
    for raw in lines:
        key = raw.split("=", 1)[0].strip() if "=" in raw and not raw.lstrip().startswith("#") else None
        if key in remaining:
            out.append(f"{key}={remaining.pop(key)}")
        else:
            out.append(raw)
    out.extend(f"{key}={value}" for key, value in remaining.items())
    with path.open("w") as handle:
        handle.write("\n".join(out) + "\n")


# ---------------------------------------------------------------- dbt profiles
def build_profile(account: str, user: str, password: str, warehouse: str) -> dict:
    return {
        PROFILE_NAME: {
            "outputs": {
                "dev": {
                    "account": account,
                    "database": "banking",
                    "password": password,
                    "role": "accountadmin",
                    "schema": "analytics",
                    "threads": 4,
                    "type": "snowflake",
                    "user": user,
                    "warehouse": warehouse,
                }
            },
            "target": "dev",
        }
    }


def write_profile(path: Path, profile: dict) -> bool:
    """Write profiles.yml in place. Returns True if the folder had to be created."""
    created = not path.parent.exists()
    path.parent.mkdir(parents=True, exist_ok=True)
    text = yaml.safe_dump(profile, sort_keys=False, default_flow_style=False)
    with path.open("w") as handle:  # same file, same folder: bind mounts stay valid
        handle.write(text)
    return created


def read_profile(path: Path) -> dict | None:
    """Return the dev output of the banking_dbt profile, or None."""
    if not path.exists():
        return None
    data = yaml.safe_load(path.read_text()) or {}
    profile = data.get(PROFILE_NAME, {})
    target = profile.get("target", "dev")
    return profile.get("outputs", {}).get(target)


# ---------------------------------------------------------------- Snowflake
def normalize_account(text: str) -> str:
    """Accept anything copied from Snowsight and return the bare account identifier.

    'rooshikeshbhatt::https://ab12345.us-east-2.aws.snowflakecomputing.com'
    'https://ab12345.us-east-2.aws.snowflakecomputing.com/'
    'ab12345.us-east-2.aws'  ->  'ab12345.us-east-2.aws'
    """
    value = text.strip().replace(" ", "")
    if "::" in value:
        value = value.split("::", 1)[1]
    for prefix in ("https://", "http://"):
        if value.lower().startswith(prefix):
            value = value[len(prefix):]
    value = value.rstrip("/")
    suffix = ".snowflakecomputing.com"
    if value.lower().endswith(suffix):
        value = value[: -len(suffix)]
    return value


class SnowflakeLoginError(RuntimeError):
    """Login to Snowflake failed (wrong account/password, suspended trial, no network...)."""


def snowflake_connect(account: str, user: str, password: str, warehouse: str | None = None,
                      database: str | None = None):
    import snowflake.connector

    kwargs = {
        "account": account,
        "user": user,
        "password": password,
        "role": "ACCOUNTADMIN",
        "login_timeout": 30,
        "network_timeout": 120,
    }
    if warehouse:
        kwargs["warehouse"] = warehouse
    if database:
        kwargs["database"] = database
    try:
        return snowflake.connector.connect(**kwargs)
    except Exception as exc:
        raise SnowflakeLoginError(str(exc)) from exc


def settings_from_env(env: dict[str, str]) -> dict[str, str] | None:
    keys = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD")
    if not all(env.get(key) for key in keys):
        return None
    return {
        "account": env["SNOWFLAKE_ACCOUNT"],
        "user": env["SNOWFLAKE_USER"],
        "password": env["SNOWFLAKE_PASSWORD"],
        "warehouse": env.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    }


def scalar(cursor, sql: str):
    cursor.execute(sql)
    row = cursor.fetchone()
    return row[0] if row else None


# ---------------------------------------------------------------- commands
def run(cmd: list[str], cwd: Path = PROJECT_ROOT, timeout: int = 300,
        stdin: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd, check=False, cwd=cwd, input=stdin, capture_output=True, text=True, timeout=timeout
    )


def compose(*args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    return run(["docker", "compose", *args], timeout=timeout)


def airflow(*args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    return compose("exec", "-T", "airflow-scheduler", "airflow", *args, timeout=timeout)


def dbt_executable() -> str:
    local = Path(sys.executable).parent / "dbt"
    if local.exists():
        return str(local)
    found = shutil.which("dbt")
    if not found:
        raise FileNotFoundError("dbt not found - activate the project venv first.")
    return found


def tail(text: str, lines: int = 15) -> str:
    return "\n".join(text.strip().splitlines()[-lines:])


# ---------------------------------------------------------------- GitHub
def github_repo_slug() -> str | None:
    result = run(["git", "remote", "get-url", "origin"])
    if result.returncode != 0:
        return None
    url = result.stdout.strip()
    for prefix in ("git@github.com:", "https://github.com/", "ssh://git@github.com/"):
        if url.startswith(prefix):
            return url[len(prefix):].removesuffix(".git")
    return None


def gh_ready() -> bool:
    if not shutil.which("gh"):
        return False
    return run(["gh", "auth", "status"], timeout=30).returncode == 0


# ---------------------------------------------------------------- backups
def backup(paths: list[Path]) -> Path:
    """Copy files to ~/banking-cdc-backups/<timestamp>/ (outside the repo, never committed)."""
    target = BACKUP_ROOT / datetime.now().strftime("%Y%m%d-%H%M%S")
    target.mkdir(parents=True, exist_ok=True)
    BACKUP_ROOT.chmod(0o700)
    for path in paths:
        if path.exists():
            try:
                relative = path.relative_to(Path.home())
            except ValueError:
                relative = Path(*path.parts[-3:])
            name = str(relative).replace("/", "__")
            shutil.copy2(path, target / name)
    return target
