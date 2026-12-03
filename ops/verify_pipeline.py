"""Check the whole pipeline end to end and print a checklist.

Run from the project root, with the venv active and Docker Desktop running:
    python ops/verify_pipeline.py

It only reads - nothing is changed. Snowflake is queried a few times (the warehouse
wakes for about a minute). Exit code 0 means no ❌ failures.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import urllib.request
from dataclasses import dataclass

import pipeline_config as cfg
import yaml

REQUIRED_SERVICES = (
    "postgres", "zookeeper", "kafka", "connect", "minio",
    "airflow-postgres", "airflow-webserver", "airflow-scheduler",
)


@dataclass
class Result:
    area: str
    status: str  # "ok" | "warn" | "fail" | "skip"
    detail: str


RESULTS: list[Result] = []
ICONS = {"ok": "✅", "warn": "⚠️ ", "fail": "❌", "skip": "➖"}


def record(area: str, status: str, detail: str) -> None:
    RESULTS.append(Result(area, status, detail))
    print(f"  {ICONS[status]} {area:<22} {detail}")


def check(area: str):
    """Run a check function; any unexpected error becomes a ❌ instead of a crash."""
    def wrap(func):
        def runner(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - every check must report, never crash
                record(area, "fail", f"{type(exc).__name__}: {str(exc).splitlines()[0][:150]}")
                return None
        return runner
    return wrap


def parse_json_list(text: str) -> list:
    """Find the JSON list in CLI output that may start with log lines like '[2026-...] INFO'."""
    decoder = json.JSONDecoder()
    for start in (i for i, ch in enumerate(text) if ch == "["):
        try:
            value, _ = decoder.raw_decode(text[start:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, list) and value and all(isinstance(item, dict) for item in value):
            return value
    return []


# ---------------------------------------------------------------- config
@check("Config files")
def check_config(env: dict[str, str]) -> None:
    if not cfg.settings_from_env(env):
        record("Config files", "fail", "docker/dags/.env has no Snowflake account/user/password")
        return
    keys = ("account", "user", "password", "warehouse")
    wanted = {
        "account": env["SNOWFLAKE_ACCOUNT"], "user": env["SNOWFLAKE_USER"],
        "password": env["SNOWFLAKE_PASSWORD"], "warehouse": env.get("SNOWFLAKE_WAREHOUSE", ""),
    }
    problems = []
    for label, path in (("~/.dbt/profiles.yml", cfg.HOME_PROFILE),
                        ("banking_dbt/.dbt/profiles.yml", cfg.PROJECT_PROFILE)):
        profile = cfg.read_profile(path)
        if profile is None:
            problems.append(f"{label} missing")
            continue
        differs = [k for k in keys if str(profile.get(k, "")).upper() != wanted[k].upper()]
        if differs:
            problems.append(f"{label}: {', '.join(differs)} differ from .env")
    if problems:
        record("Config files", "fail", "; ".join(problems))
    else:
        record("Config files", "ok", f".env and both profiles.yml point to {wanted['account']}")


# ---------------------------------------------------------------- local stack
def parse_compose_ps(text: str) -> list[dict]:
    """`docker compose ps --format json` prints a JSON list (older) or one object per line."""
    text = text.strip()
    if not text:
        return []
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip().startswith("{")]


def compose_services() -> list[dict]:
    result = cfg.compose("ps", "-a", "--format", "json", timeout=60)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "docker compose ps failed")
    return parse_compose_ps(result.stdout)


@check("Docker services")
def check_docker() -> bool:
    services = {s.get("Service"): s for s in compose_services()}
    down = [name for name in REQUIRED_SERVICES
            if str(services.get(name, {}).get("State", "missing")).lower() != "running"]
    init = services.get("airflow-init", {})
    if init and init.get("State") == "exited" and str(init.get("ExitCode", 0)) != "0":
        down.append(f"airflow-init (exit {init.get('ExitCode')})")
    if down:
        record("Docker services", "fail", "not running: " + ", ".join(down))
        return False
    record("Docker services", "ok", f"all {len(REQUIRED_SERVICES)} services running")
    return True


@check("Postgres (source)")
def check_postgres() -> None:
    sql = ("select (select count(*) from customers)||','||(select count(*) from accounts)"
           "||','||(select count(*) from transactions)")
    result = cfg.compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "banking",
                         "-tAc", sql, timeout=60)
    if result.returncode != 0:
        record("Postgres (source)", "fail", cfg.tail(result.stderr, 1))
        return
    customers, accounts, transactions = result.stdout.strip().split(",")
    record("Postgres (source)", "ok",
           f"{customers} customers, {accounts} accounts, {transactions} transactions")


@check("Debezium connector")
def check_debezium() -> None:
    url = "http://localhost:8083/connectors/postgres-connector/status"
    with urllib.request.urlopen(url, timeout=5) as response:
        status = json.load(response)
    states = [status["connector"]["state"]] + [t["state"] for t in status.get("tasks", [])]
    if all(s == "RUNNING" for s in states) and len(states) > 1:
        record("Debezium connector", "ok", "connector and task RUNNING")
    else:
        record("Debezium connector", "fail", f"states: {states}")


@check("Kafka topics")
def check_kafka() -> None:
    result = cfg.compose("exec", "-T", "kafka", "kafka-get-offsets", "--bootstrap-server",
                         "kafka:9092", "--topic", r"banking_server\.public\..*", timeout=60)
    offsets = {}
    for line in result.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[0].startswith("banking_server.public."):
            offsets[parts[0].rsplit(".", 1)[1]] = int(parts[2])
    if len(offsets) == 3:
        record("Kafka topics", "ok", ", ".join(f"{k} {v:,}" for k, v in sorted(offsets.items())))
    else:
        record("Kafka topics", "fail", f"expected 3 CDC topics, found {sorted(offsets) or 'none'}")


@check("MinIO landing zone")
def check_minio(env: dict[str, str]) -> None:
    import boto3

    bucket = env.get("MINIO_BUCKET", "raw")
    s3 = boto3.client(
        "s3", endpoint_url="http://localhost:9000",
        aws_access_key_id=env.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=env.get("MINIO_SECRET_KEY", "minioadmin"),
    )
    counts = {"customers": 0, "accounts": 0, "transactions": 0}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            prefix = obj["Key"].split("/", 1)[0]
            if prefix in counts:
                counts[prefix] += 1
    status = "ok" if all(counts.values()) else "warn"
    record("MinIO landing zone", status,
           f"bucket '{bucket}': " + ", ".join(f"{k} {v} file(s)" for k, v in counts.items()))


# ---------------------------------------------------------------- Airflow
@check("Airflow DAGs")
def check_airflow_dags() -> None:
    errors = cfg.airflow("dags", "list-import-errors", timeout=120)
    if "No data found" not in errors.stdout:
        record("Airflow DAGs", "fail", "import errors: " + cfg.tail(errors.stdout, 3))
        return
    listing = cfg.airflow("dags", "list", "--output", "json", timeout=120)
    dags = {d["dag_id"]: d for d in parse_json_list(listing.stdout)}
    missing = [d for d in (cfg.LOAD_DAG, cfg.DBT_DAG) if d not in dags]
    if missing:
        record("Airflow DAGs", "fail", "missing: " + ", ".join(missing))
        return
    load_paused = str(dags[cfg.LOAD_DAG].get("paused", dags[cfg.LOAD_DAG].get("is_paused")))
    if load_paused.lower() != "true":
        record("Airflow DAGs", "warn",
               f"{cfg.LOAD_DAG} is ON - it runs every minute and keeps Snowflake awake (credits)")
    else:
        record("Airflow DAGs", "ok", f"no import errors; {cfg.LOAD_DAG} paused, {cfg.DBT_DAG} present")


@check("Airflow sees settings")
def check_airflow_settings(env: dict[str, str]) -> None:
    profile_text = cfg.compose("exec", "-T", "airflow-scheduler", "cat",
                               "/home/airflow/.dbt/profiles.yml", timeout=60)
    if profile_text.returncode != 0:
        record("Airflow sees settings", "fail",
               "can't read /home/airflow/.dbt/profiles.yml in the container - run: docker compose "
               "up -d --force-recreate --no-deps airflow-webserver airflow-scheduler")
        return
    data = yaml.safe_load(profile_text.stdout) or {}
    inside = data.get(cfg.PROFILE_NAME, {}).get("outputs", {}).get("dev", {})
    dag_env = cfg.compose("exec", "-T", "airflow-scheduler", "cat", "/opt/airflow/dags/.env",
                          timeout=60)
    env_account = ""
    for line in dag_env.stdout.splitlines():
        if line.startswith("SNOWFLAKE_ACCOUNT="):
            env_account = line.split("=", 1)[1].strip()
    want = env["SNOWFLAKE_ACCOUNT"].upper()
    if str(inside.get("account", "")).upper() == want and env_account.upper() == want:
        record("Airflow sees settings", "ok", "container's .env and dbt profile match your files")
    else:
        record("Airflow sees settings", "fail",
               f"container has profile account '{inside.get('account')}', .env account "
               f"'{env_account}' - expected '{env['SNOWFLAKE_ACCOUNT']}'")


# ---------------------------------------------------------------- dbt + Snowflake
@check("dbt debug")
def check_dbt_debug() -> None:
    result = cfg.run([cfg.dbt_executable(), "debug"], cwd=cfg.DBT_DIR, timeout=180)
    if result.returncode == 0 and "All checks passed" in result.stdout:
        record("dbt debug", "ok", "profile valid, connection OK")
    else:
        record("dbt debug", "fail", cfg.tail(result.stdout, 2).replace("\n", " | "))


@check("Snowflake")
def check_snowflake(env: dict[str, str]) -> None:
    settings = cfg.settings_from_env(env)
    conn = cfg.snowflake_connect(settings["account"], settings["user"], settings["password"],
                                 warehouse=settings["warehouse"], database=cfg.DATABASE)
    try:
        cur = conn.cursor()
        cur.execute("select current_account(), current_region(), current_user()")
        account, region, user = cur.fetchone()
        record("Snowflake login", "ok", f"{user} on {account} ({region})")

        raw = {t: cfg.scalar(cur, f"select count(*) from BANKING.RAW.{t}") for t in cfg.RAW_TABLES}
        raw_status = "ok" if all(raw.values()) else "fail"
        record("Snowflake raw", raw_status, ", ".join(f"{t.lower()} {n:,}" for t, n in raw.items()))

        cur.execute("select table_name from BANKING.INFORMATION_SCHEMA.TABLES "
                    "where table_schema = 'ANALYTICS'")
        existing = {row[0].upper() for row in cur.fetchall()}
        marts = {
            table: cfg.scalar(cur, f"select count(*) from BANKING.ANALYTICS.{table}")
            if table in existing else None
            for table in cfg.MART_TABLES
        }
        if any(v is None for v in marts.values()):
            missing = [t for t, v in marts.items() if v is None]
            record("dbt marts", "fail", "missing: " + ", ".join(missing) + " - run dbt")
            return
        distinct_raw_tx = cfg.scalar(cur, "select count(distinct v:id) from BANKING.RAW.TRANSACTIONS")
        current_customers = cfg.scalar(
            cur, "select count(*) from BANKING.ANALYTICS.DIM_CUSTOMERS where is_current")
        history = cfg.scalar(
            cur, "select count(*) from (select customer_id from BANKING.ANALYTICS.DIM_CUSTOMERS "
                 "group by customer_id having count(*) > 1)")
        fact = marts["FACT_TRANSACTIONS"]
        status = "ok" if fact == distinct_raw_tx else "warn"
        detail = (f"fact {fact:,} (raw {distinct_raw_tx:,}), customers {current_customers:,} current, "
                  f"accounts {marts['DIM_ACCOUNTS']:,}")
        if status == "warn":
            detail += " - fact is behind raw: run dbt (or trigger SCD2_snapshots)"
        record("dbt marts", status, detail)
        record("SCD2 history", "ok" if history else "warn",
               f"{history} customer(s) with more than one version"
               + ("" if history else " (normal for a fresh account)"))
    finally:
        conn.close()


# ---------------------------------------------------------------- dashboard
def load_dashboard_module():
    path = cfg.PROJECT_ROOT / "dashboard" / "data_source.py"
    spec = importlib.util.spec_from_file_location("dashboard_data_source", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@check("Dashboard live mode")
def check_dashboard_live(ds) -> None:
    tables = ds.load_live()
    rows = ", ".join(f"{t.lower()} {len(df):,}" for t, df in tables.items())
    record("Dashboard live mode", "ok" if all(len(df) for df in tables.values()) else "fail", rows)


@check("Dashboard snapshot")
def check_dashboard_snapshot(ds) -> None:
    if ds.snapshot_available():
        meta = ds.read_snapshot_meta()
        record("Dashboard snapshot", "ok",
               f"CSV snapshot from {meta.get('exported_at', '?')} "
               f"(account {meta.get('snowflake_account', '?')})")
    else:
        record("Dashboard snapshot", "warn",
               "no CSV snapshot yet - run: python dashboard/export_snapshot.py")


# ---------------------------------------------------------------- GitHub
@check("GitHub")
def check_github() -> None:
    slug = cfg.github_repo_slug()
    if not slug or not cfg.gh_ready():
        record("GitHub secrets", "skip", "gh CLI not installed/logged in - check them on github.com")
        return
    secrets = cfg.run(["gh", "secret", "list", "--repo", slug, "--json", "name"], timeout=60)
    names = {s["name"] for s in json.loads(secrets.stdout or "[]")}
    needed = set(cfg.GITHUB_SECRETS) | {"POSTGRES_USER", "POSTGRES_PASSWORD"}
    missing = sorted(needed - names)
    record("GitHub secrets", "fail" if missing else "ok",
           f"missing: {', '.join(missing)}" if missing else f"all {len(needed)} present")
    runs = cfg.run(["gh", "run", "list", "--repo", slug, "--limit", "6", "--json",
                    "workflowName,conclusion,status,headBranch"], timeout=60)
    latest = {}
    for run in json.loads(runs.stdout or "[]"):
        latest.setdefault(run["workflowName"], run)
    if latest:
        summary = ", ".join(f"{name}: {r['conclusion'] or r['status']} ({r['headBranch']})"
                            for name, r in latest.items())
        failed = any(r["conclusion"] == "failure" for r in latest.values())
        record("GitHub Actions", "warn" if failed else "ok", summary)


def main() -> int:
    print("Verifying the banking CDC pipeline (read-only)\n")
    env = cfg.read_env(cfg.DAG_ENV)

    cfg.heading("Configuration")
    check_config(env)

    cfg.heading("Local stack: Postgres → Debezium → Kafka → MinIO")
    docker_up = check_docker()
    if docker_up:
        check_postgres()
        check_debezium()
        check_kafka()
        check_minio(env)
        cfg.heading("Airflow")
        check_airflow_dags()
        check_airflow_settings(env)
    else:
        record("Local stack", "skip", "start Docker Desktop, then: docker compose start")

    cfg.heading("dbt + Snowflake")
    check_dbt_debug()
    check_snowflake(env)

    cfg.heading("Dashboard")
    dashboard = load_dashboard_module()
    check_dashboard_live(dashboard)
    check_dashboard_snapshot(dashboard)

    cfg.heading("GitHub")
    check_github()

    counts = {s: sum(r.status == s for r in RESULTS) for s in ICONS}
    print(f"\nSummary: {counts['ok']} ✅  {counts['warn']} ⚠️   {counts['fail']} ❌  "
          f"{counts['skip']} skipped")
    if counts["fail"]:
        print("Fix the ❌ lines (each one says what's wrong), then run this again.")
    elif counts["warn"]:
        print("Everything works. The ⚠️ lines are worth a look but don't block anything.")
    else:
        print("Everything is working end to end. 🎉")
    return 1 if counts["fail"] else 0


if __name__ == "__main__":
    sys.exit(main())
