"""Move the whole pipeline to a new Snowflake (trial) account in one go.

Run from the project root, with the venv active and Docker Desktop running:
    python ops/switch_snowflake_account.py

What it does, in order (it stops at the first problem):
  1. asks for the new account, login name, password and warehouse
  2. tests the login
  3. creates the warehouse (auto-suspend 60 s), database, schemas and raw tables
  4. backs up and updates every place the credentials live:
       docker/dags/.env, ~/.dbt/profiles.yml, banking_dbt/.dbt/profiles.yml
  5. updates the GitHub Actions secrets (if the gh CLI is installed and logged in)
  6. restarts Airflow so it picks up the new settings
  7. reloads every raw file from MinIO into Snowflake (one run of the load DAG)
  8. rebuilds dbt: staging views -> snapshots -> marts

Then run:  python ops/verify_pipeline.py

Options: --skip-github, --skip-reload (stop after step 6), --yes (don't ask to confirm)
"""

from __future__ import annotations

import argparse
import getpass
import sys
import time

import pipeline_config as cfg


def ask(prompt: str, default: str | None = None) -> str:
    suffix = f" [{default}]" if default else ""
    value = input(f"{prompt}{suffix}: ").strip()
    return value or (default or "")


def collect_settings(current: dict[str, str]) -> dict[str, str]:
    cfg.heading("1/8  New Snowflake account details")
    cfg.info("In Snowsight: click your name (bottom left) → Session details, and copy the")
    cfg.info("'Snowflake Context' value. Pasting the whole line is fine.")
    account = cfg.normalize_account(ask("Account"))
    if not account:
        raise SystemExit("No account given - nothing changed.")
    user = ask("Login name", current.get("SNOWFLAKE_USER"))
    password = getpass.getpass("Password (input hidden, Enter keeps the current one): ")
    password = password or current.get("SNOWFLAKE_PASSWORD", "")
    warehouse = ask("Warehouse", current.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")).upper()
    if not (user and password):
        raise SystemExit("Login name and password are both needed - nothing changed.")
    cfg.info(f"Account {account} · login {user} · warehouse {warehouse}")
    return {"account": account, "user": user, "password": password, "warehouse": warehouse}


def test_login_and_setup(new: dict[str, str]) -> None:
    cfg.heading("2/8  Testing the login")
    try:
        conn = cfg.snowflake_connect(new["account"], new["user"], new["password"])
    except cfg.SnowflakeLoginError as exc:
        cfg.fail(f"Login failed: {exc}")
        raise SystemExit("Nothing was changed. Check the account value and password, then rerun.")
    try:
        cur = conn.cursor()
        cur.execute("select current_account(), current_region(), current_user(), current_role()")
        account, region, user, role = cur.fetchone()
        cfg.ok(f"Logged in as {user} ({role}) · account {account} · region {region}")

        cfg.heading("3/8  Creating warehouse, database, schemas and raw tables")
        for statement in cfg.SETUP_SQL:
            cur.execute(statement.format(wh=new["warehouse"]))
        cfg.ok(f"{new['warehouse']} (X-Small, auto-suspend 60 s), BANKING.RAW and "
               "BANKING.ANALYTICS, raw tables CUSTOMERS / ACCOUNTS / TRANSACTIONS")
    finally:
        conn.close()


def update_files(new: dict[str, str]) -> bool:
    cfg.heading("4/8  Updating credentials in the project")
    folder = cfg.backup([cfg.DAG_ENV, cfg.HOME_PROFILE, cfg.PROJECT_PROFILE])
    cfg.info(f"Backups of the old files: {folder}")

    cfg.update_env(cfg.DAG_ENV, {
        "SNOWFLAKE_ACCOUNT": new["account"],
        "SNOWFLAKE_USER": new["user"],
        "SNOWFLAKE_PASSWORD": new["password"],
        "SNOWFLAKE_WAREHOUSE": new["warehouse"],
    })
    cfg.ok("docker/dags/.env (used by the load DAG and the dashboard)")

    profile = cfg.build_profile(new["account"], new["user"], new["password"], new["warehouse"])
    cfg.write_profile(cfg.HOME_PROFILE, profile)
    cfg.ok("~/.dbt/profiles.yml (used when you run dbt yourself)")
    folder_created = cfg.write_profile(cfg.PROJECT_PROFILE, profile)
    cfg.ok("banking_dbt/.dbt/profiles.yml (used by Airflow's SCD2_snapshots DAG)")
    return folder_created


def update_github(new: dict[str, str]) -> None:
    cfg.heading("5/8  Updating GitHub Actions secrets")
    slug = cfg.github_repo_slug()
    if not slug:
        cfg.warn("Couldn't find the GitHub repo from `git remote` - skipped.")
        return
    if not cfg.gh_ready():
        cfg.warn("GitHub CLI (gh) isn't installed or logged in - update these by hand:")
        cfg.info(f"github.com/{slug} → Settings → Secrets and variables → Actions")
        cfg.info(f"SNOWFLAKE_ACCOUNT = {new['account']}")
        cfg.info(f"SNOWFLAKE_USER = {new['user']}")
        cfg.info("SNOWFLAKE_PASSWORD = your new password")
        cfg.info(f"SNOWFLAKE_WAREHOUSE = {new['warehouse']}")
        cfg.info("(or: brew install gh && gh auth login, then rerun with --skip-reload)")
        return
    values = {
        "SNOWFLAKE_ACCOUNT": new["account"],
        "SNOWFLAKE_USER": new["user"],
        "SNOWFLAKE_PASSWORD": new["password"],
        "SNOWFLAKE_WAREHOUSE": new["warehouse"],
    }
    for name, value in values.items():
        result = cfg.run(["gh", "secret", "set", name, "--repo", slug], stdin=value, timeout=60)
        if result.returncode == 0:
            cfg.ok(f"{name}")
        else:
            cfg.fail(f"{name}: {result.stderr.strip()}")


def restart_airflow(folder_created: bool) -> None:
    cfg.heading("6/8  Restarting Airflow")
    if folder_created:
        # A brand-new banking_dbt/.dbt folder needs fresh containers to be visible inside them.
        result = cfg.compose("up", "-d", "--force-recreate", "--no-deps",
                             "airflow-webserver", "airflow-scheduler")
    else:
        result = cfg.compose("restart", "airflow-scheduler", "airflow-webserver")
    if result.returncode != 0:
        cfg.fail(cfg.tail(result.stderr))
        raise SystemExit("Is Docker Desktop running? Start it, then rerun with the same answers.")
    time.sleep(20)
    cfg.ok("Airflow scheduler and webserver restarted")


def reload_raw(new: dict[str, str]) -> None:
    cfg.heading(f"7/8  Loading every raw file from MinIO (one run of {cfg.LOAD_DAG})")
    cfg.info("This runs the DAG once without unpausing it, so it can't start running every minute.")
    result = cfg.airflow("dags", "test", cfg.LOAD_DAG, timeout=900)
    loaded = [line for line in result.stdout.splitlines() if "Data loaded into" in line]
    for line in loaded:
        cfg.info("loaded into " + line.split("Data loaded into", 1)[1].strip())

    conn = cfg.snowflake_connect(new["account"], new["user"], new["password"],
                                 warehouse=new["warehouse"], database=cfg.DATABASE)
    try:
        cur = conn.cursor()
        counts = {t: cfg.scalar(cur, f"select count(*) from BANKING.RAW.{t}") for t in cfg.RAW_TABLES}
    finally:
        conn.close()
    if all(counts.values()):
        cfg.ok("Raw tables: " + ", ".join(f"{t.lower()} {n:,}" for t, n in counts.items()))
    else:
        cfg.fail("Raw tables are still empty: " + str(counts))
        cfg.info(cfg.tail(result.stdout + "\n" + result.stderr, 25))
        raise SystemExit("The load DAG didn't load anything - see the log lines above.")


def rebuild_dbt() -> None:
    cfg.heading("8/8  Rebuilding dbt: staging → snapshots → marts")
    dbt = cfg.dbt_executable()
    for label, args in (
        ("staging views", ["run", "--select", "staging"]),
        ("snapshots (SCD2)", ["snapshot"]),
        ("marts", ["run", "--select", "marts"]),
    ):
        result = cfg.run([dbt, *args], cwd=cfg.DBT_DIR, timeout=900)
        done = [line for line in result.stdout.splitlines() if "Done. PASS=" in line]
        if result.returncode == 0:
            cfg.ok(f"{label}: {done[-1].split('Done. ', 1)[1] if done else 'done'}")
        else:
            cfg.fail(f"{label} failed")
            cfg.info(cfg.tail(result.stdout, 25))
            raise SystemExit("Fix the dbt error above, then run the remaining dbt steps by hand.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--skip-github", action="store_true", help="don't touch GitHub secrets")
    parser.add_argument("--skip-reload", action="store_true",
                        help="stop after updating settings (no data reload, no dbt)")
    parser.add_argument("--yes", action="store_true", help="don't ask for confirmation")
    args = parser.parse_args()

    if not cfg.DAG_ENV.exists():
        print(f"❌ {cfg.DAG_ENV} not found - run this from the project folder.")
        return 1
    current = cfg.read_env(cfg.DAG_ENV)
    print(f"Current account in docker/dags/.env: {current.get('SNOWFLAKE_ACCOUNT', '(none)')}")

    new = collect_settings(current)
    if not args.yes and ask("Switch the whole pipeline to this account? (y/n)", "n").lower() != "y":
        print("Stopped - nothing changed.")
        return 1

    test_login_and_setup(new)
    folder_created = update_files(new)
    if args.skip_github:
        cfg.heading("5/8  GitHub secrets - skipped (--skip-github)")
    else:
        update_github(new)
    restart_airflow(folder_created)
    if args.skip_reload:
        cfg.heading("Stopped before reloading data (--skip-reload).")
    else:
        reload_raw(new)
        rebuild_dbt()

    cfg.heading("Done")
    cfg.info("Next: python ops/verify_pipeline.py")
    cfg.info("Power BI (if you use it): update the semantic model's Snowflake server and")
    cfg.info("credentials; the server is the 'Snowflake Context' address from Session details.")
    cfg.info("The dashboard snapshot in dashboard/data/ is left as it is - it keeps the old")
    cfg.info("account's SCD2 history. Re-export only if you want the new account's data.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
