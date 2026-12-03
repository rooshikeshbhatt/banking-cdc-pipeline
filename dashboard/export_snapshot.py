"""Export the dbt marts from Snowflake to CSV, so the dashboard works without Snowflake.

Run from the project root, with the venv active:
    python dashboard/export_snapshot.py

Writes dashboard/data/{dim_customers,dim_accounts,fact_transactions}.csv and
snapshot_meta.json. Commit those files: Streamlit Community Cloud and anyone cloning the
repo then see the same data, even after the Snowflake account is gone.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime

import data_source as ds


def main() -> int:
    settings = ds.snowflake_settings()
    if settings is None:
        print("❌ No Snowflake credentials found in docker/dags/.env - nothing to export.")
        return 1

    print(f"Reading BANKING.ANALYTICS from Snowflake account {settings['account']} ...")
    try:
        tables = ds.load_live(settings)
    except ds.LiveDataError as exc:  # e.g. a suspended trial account
        print(f"❌ Couldn't read from Snowflake: {exc}")
        return 1

    meta = {
        "exported_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "snowflake_account": settings["account"],
        "rows": {table: len(df) for table, df in tables.items()},
    }
    for path in ds.write_snapshot(tables, meta):
        print(f"  wrote {path.relative_to(ds.PROJECT_ROOT)}")
    for table, rows in meta["rows"].items():
        print(f"  {table:<18} {rows:>6,} rows")
    print("✅ Snapshot saved. Commit dashboard/data/ to keep it with the code.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
