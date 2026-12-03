"""Banking CDC Pipeline dashboard.

Run from the project root:
    streamlit run dashboard/app.py

Reads the dbt marts (dim_customers, dim_accounts, fact_transactions) either live from
Snowflake or from the CSV snapshot in dashboard/data/ - see data_source.py.
"""

from __future__ import annotations

import os

import altair as alt
import data_source as ds
import pandas as pd
import streamlit as st

REPO_URL = "https://github.com/rooshikeshbhatt/banking-cdc-pipeline"
LIVE = "Live (Snowflake)"
SNAPSHOT = "Snapshot (CSV)"
NO_ACCOUNT = "No matching account"

# Validated categorical order (blue, orange, aqua) - colour follows the type, always.
TYPE_COLORS = {"DEPOSIT": "#257de0", "WITHDRAWAL": "#f47230", "TRANSFER": "#00b894"}
TYPE_LABELS = {"DEPOSIT": "Deposit", "WITHDRAWAL": "Withdrawal", "TRANSFER": "Transfer"}
SINGLE_SERIES = "#257de0"
INK = "#191919"
INK_2 = "#666666"

st.set_page_config(page_title="Banking CDC Pipeline", page_icon="🏦", layout="wide")


# ---------------------------------------------------------------- data loading
@st.cache_data(ttl=600, show_spinner="Querying Snowflake…")
def get_live() -> dict[str, pd.DataFrame]:
    return ds.load_live()


@st.cache_data(show_spinner=False)
def get_snapshot() -> dict[str, pd.DataFrame]:
    return ds.load_snapshot()


def choose_source() -> tuple[str, dict[str, pd.DataFrame]]:
    options = []
    if ds.live_available():
        options.append(LIVE)
    if ds.snapshot_available():
        options.append(SNAPSHOT)
    if not options:
        st.error(
            "No data source found. Either add Snowflake credentials to docker/dags/.env "
            "or create a snapshot with `python dashboard/export_snapshot.py`."
        )
        st.stop()

    wanted = os.environ.get("DASHBOARD_MODE", "").lower()
    default = SNAPSHOT if wanted == "snapshot" and SNAPSHOT in options else options[0]
    source = st.sidebar.radio("Data source", options, index=options.index(default))

    if source == LIVE:
        try:
            return LIVE, get_live()
        except ds.LiveDataError as exc:
            st.sidebar.warning("Snowflake isn't reachable right now.")
            if SNAPSHOT not in options:
                st.error(f"Couldn't load data from Snowflake: {exc}")
                st.stop()
            st.sidebar.info("Showing the CSV snapshot instead.")
    return SNAPSHOT, get_snapshot()


def prepare(tables: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    customers = tables["DIM_CUSTOMERS"].copy()
    customers["CUSTOMER_NAME"] = (
        customers["FIRST_NAME"].fillna("") + " " + customers["LAST_NAME"].fillna("")
    ).str.strip()
    current_customers = customers[customers["IS_CURRENT"]]

    accounts = tables["DIM_ACCOUNTS"]
    current_accounts = accounts[accounts["IS_CURRENT"]]

    tx = tables["FACT_TRANSACTIONS"].merge(
        current_accounts[["ACCOUNT_ID", "ACCOUNT_TYPE"]], on="ACCOUNT_ID", how="left"
    )
    tx = tx.merge(
        current_customers[["CUSTOMER_ID", "CUSTOMER_NAME"]], on="CUSTOMER_ID", how="left"
    )
    tx["ACCOUNT_TYPE"] = tx["ACCOUNT_TYPE"].str.title().fillna(NO_ACCOUNT)
    tx["TYPE_LABEL"] = tx["TRANSACTION_TYPE"].map(TYPE_LABELS).fillna(tx["TRANSACTION_TYPE"])
    return {
        "customers": customers,
        "current_customers": current_customers,
        "accounts": accounts,
        "current_accounts": current_accounts,
        "tx": tx,
    }


# ---------------------------------------------------------------- formatting
def money(value: float) -> str:
    sign = "-" if value < 0 else ""
    return f"{sign}${abs(value):,.2f}"


def base_chart(chart: alt.Chart, height: int) -> alt.Chart:
    """Recessive axes and grid, system font, no chart border."""
    return (
        chart.properties(height=height)
        .configure(font="system-ui, -apple-system, 'Segoe UI', sans-serif")
        .configure_view(strokeWidth=0)
        .configure_axis(
            labelColor=INK_2,
            titleColor=INK_2,
            labelFontSize=12,
            titleFontSize=12,
            titleFontWeight="normal",
            gridColor="#e7e7e7",
            domainColor="#c2c2c2",
            tickColor="#c2c2c2",
        )
        .configure_legend(
            labelColor=INK_2, titleColor=INK_2, labelFontSize=12, orient="top", title=None
        )
    )


def type_color_scale(types: list[str]) -> alt.Scale:
    present = [t for t in TYPE_COLORS if t in types]
    return alt.Scale(
        domain=[TYPE_LABELS[t] for t in present], range=[TYPE_COLORS[t] for t in present]
    )


# ---------------------------------------------------------------- charts
def chart_value_by_type(tx: pd.DataFrame) -> alt.Chart:
    data = (
        tx.groupby(["TRANSACTION_TYPE", "TYPE_LABEL"], as_index=False)
        .agg(VALUE=("AMOUNT", "sum"), COUNT=("TRANSACTION_ID", "count"))
        .sort_values("VALUE", ascending=False)
    )
    data["SHARE"] = data["VALUE"] / data["VALUE"].sum()
    data["LABEL"] = data["VALUE"].map(lambda v: f"${v / 1000:,.1f}K")
    order = data["TYPE_LABEL"].tolist()
    y = alt.Y("TYPE_LABEL:N", sort=order, title=None)
    bars = alt.Chart(data).mark_bar(cornerRadiusEnd=4, height={"band": 0.6}).encode(
        x=alt.X("VALUE:Q", title="Transaction value ($)", axis=alt.Axis(format="$,.0f")),
        y=y,
        color=alt.Color("TYPE_LABEL:N", scale=type_color_scale(data["TRANSACTION_TYPE"].tolist()),
                        legend=None),
        tooltip=[
            alt.Tooltip("TYPE_LABEL:N", title="Type"),
            alt.Tooltip("VALUE:Q", title="Value", format="$,.2f"),
            alt.Tooltip("COUNT:Q", title="Transactions"),
            alt.Tooltip("SHARE:Q", title="Share of value", format=".1%"),
        ],
    )
    labels = alt.Chart(data).mark_text(align="left", dx=6, color=INK, fontSize=12).encode(
        x="VALUE:Q", y=y, text="LABEL:N"
    )
    return base_chart(bars + labels, height=260)


def chart_value_by_account_type(tx: pd.DataFrame) -> alt.Chart:
    data = tx.groupby(["ACCOUNT_TYPE", "TRANSACTION_TYPE", "TYPE_LABEL"], as_index=False).agg(
        VALUE=("AMOUNT", "sum"), COUNT=("TRANSACTION_ID", "count")
    )
    account_order = [a for a in ("Savings", "Checking") if a in set(data["ACCOUNT_TYPE"])]
    account_order += sorted(set(data["ACCOUNT_TYPE"]) - set(account_order))
    type_order = [TYPE_LABELS[t] for t in TYPE_COLORS if t in set(data["TRANSACTION_TYPE"])]
    chart = alt.Chart(data).mark_bar(cornerRadiusEnd=4, stroke="white", strokeWidth=2).encode(
        x=alt.X("ACCOUNT_TYPE:N", sort=account_order, title=None,
                axis=alt.Axis(labelAngle=0)),
        xOffset=alt.XOffset("TYPE_LABEL:N", sort=type_order),
        y=alt.Y("VALUE:Q", title="Transaction value ($)", axis=alt.Axis(format="$,.0f")),
        color=alt.Color("TYPE_LABEL:N", sort=type_order,
                        scale=type_color_scale(data["TRANSACTION_TYPE"].tolist())),
        tooltip=[
            alt.Tooltip("ACCOUNT_TYPE:N", title="Account type"),
            alt.Tooltip("TYPE_LABEL:N", title="Transaction type"),
            alt.Tooltip("VALUE:Q", title="Value", format="$,.2f"),
            alt.Tooltip("COUNT:Q", title="Transactions"),
        ],
    )
    return base_chart(chart, height=260)


def chart_top_customers(tx: pd.DataFrame, top_n: int = 10) -> alt.Chart:
    known = tx.dropna(subset=["CUSTOMER_NAME"])
    data = (
        known.groupby(["CUSTOMER_ID", "CUSTOMER_NAME"], as_index=False)
        .agg(VALUE=("AMOUNT", "sum"), COUNT=("TRANSACTION_ID", "count"))
        .nlargest(top_n, "VALUE")
    )
    data["LABEL"] = data["VALUE"].map(lambda v: f"${v:,.0f}")
    order = data["CUSTOMER_NAME"].tolist()
    y = alt.Y("CUSTOMER_NAME:N", sort=order, title=None)
    bars = alt.Chart(data).mark_bar(
        cornerRadiusEnd=4, height={"band": 0.6}, color=SINGLE_SERIES
    ).encode(
        x=alt.X("VALUE:Q", title="Transaction value ($)", axis=alt.Axis(format="$,.0f")),
        y=y,
        tooltip=[
            alt.Tooltip("CUSTOMER_NAME:N", title="Customer"),
            alt.Tooltip("CUSTOMER_ID:N", title="Customer ID"),
            alt.Tooltip("VALUE:Q", title="Value", format="$,.2f"),
            alt.Tooltip("COUNT:Q", title="Transactions"),
        ],
    )
    labels = alt.Chart(data).mark_text(align="left", dx=6, color=INK, fontSize=12).encode(
        x="VALUE:Q", y=y, text="LABEL:N"
    )
    return base_chart(bars + labels, height=320)


def chart_amount_distribution(tx: pd.DataFrame) -> alt.Chart:
    chart = alt.Chart(tx).mark_bar(
        cornerRadiusEnd=4, color=SINGLE_SERIES, stroke="white", strokeWidth=2
    ).encode(
        x=alt.X("AMOUNT:Q", bin=alt.Bin(step=100), title="Transaction amount ($)",
                axis=alt.Axis(format="$,.0f")),
        y=alt.Y("count():Q", title="Transactions"),
        tooltip=[
            alt.Tooltip("AMOUNT:Q", bin=alt.Bin(step=100), title="Amount from", format="$,.0f"),
            alt.Tooltip("count():Q", title="Transactions"),
        ],
    )
    return base_chart(chart, height=320)


def show_chart(chart: alt.Chart, data: pd.DataFrame, caption: str) -> None:
    st.altair_chart(chart, width="stretch", theme=None)
    with st.expander(f"Data behind this chart — {caption}"):
        st.dataframe(data, hide_index=True, width="stretch")


# ---------------------------------------------------------------- page
source, raw_tables = choose_source()
model = prepare(raw_tables)
tx_all = model["tx"]

st.sidebar.header("Filters")
type_options = [t for t in TYPE_COLORS if t in set(tx_all["TRANSACTION_TYPE"])]
chosen_types = st.sidebar.multiselect(
    "Transaction type", type_options, default=type_options, format_func=TYPE_LABELS.get
)
account_options = sorted(tx_all["ACCOUNT_TYPE"].unique().tolist())
chosen_accounts = st.sidebar.multiselect("Account type", account_options, default=account_options)
st.sidebar.caption("Filters apply to the Overview transaction charts and the first row of KPIs.")

tx = tx_all[
    tx_all["TRANSACTION_TYPE"].isin(chosen_types) & tx_all["ACCOUNT_TYPE"].isin(chosen_accounts)
]

st.title("🏦 Banking CDC Pipeline")
st.caption(
    "Postgres → Debezium / Kafka → MinIO → Airflow → Snowflake → dbt (SCD2 snapshots, "
    "facts and dimensions) · [code on GitHub](" + REPO_URL + ")"
)
if source == LIVE:
    st.success("**Live** — reading `BANKING.ANALYTICS` in Snowflake (cached for 10 minutes).")
else:
    meta = ds.read_snapshot_meta()
    exported = meta.get("exported_at", "unknown date")
    st.info(f"**Snapshot** — CSV export of the dbt marts taken {exported}.")

overview, history, quality = st.tabs(["Overview", "Customer history (SCD2)", "Data quality"])

# ---- Overview
with overview:
    deposits = tx.loc[tx["TRANSACTION_TYPE"] == "DEPOSIT", "AMOUNT"].sum()
    withdrawals = tx.loc[tx["TRANSACTION_TYPE"] == "WITHDRAWAL", "AMOUNT"].sum()
    orphans = int(tx_all["ACCOUNT_TYPE"].eq(NO_ACCOUNT).sum())

    st.markdown("##### Transactions")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Transactions", f"{len(tx):,}", border=True)
    c2.metric("Total value", money(tx["AMOUNT"].sum()), border=True)
    c3.metric("Average transaction", money(tx["AMOUNT"].mean() if len(tx) else 0), border=True)
    c4.metric(
        "Net flow", money(deposits - withdrawals), border=True,
        help="Deposits minus withdrawals. Transfers move money between accounts, so they're left out.",
    )

    st.markdown("##### Customers & accounts")
    c5, c6, c7, c8 = st.columns(4)
    c5.metric(
        "Active customers", f"{model['current_customers']['CUSTOMER_ID'].nunique():,}", border=True,
        help="Current rows only (IS_CURRENT = true), so a customer with SCD2 history counts once.",
    )
    c6.metric("Accounts", f"{model['current_accounts']['ACCOUNT_ID'].nunique():,}", border=True)
    c7.metric(
        "Avg opening balance", money(model["current_accounts"]["BALANCE"].mean()), border=True,
        help="BALANCE is the balance each account was opened with; transactions don't change it.",
    )
    c8.metric(
        "Orphan transactions", f"{orphans:,}", border=True,
        help="Transactions whose account never reached Snowflake. See the Data quality tab.",
    )

    if tx.empty:
        st.warning("No transactions match the current filters.")
    else:
        left, right = st.columns(2, gap="large")
        with left:
            st.subheader("Value by transaction type")
            chart = chart_value_by_type(tx)
            data = tx.groupby("TYPE_LABEL", as_index=False).agg(
                value=("AMOUNT", "sum"), transactions=("TRANSACTION_ID", "count")
            )
            show_chart(chart, data, "value by transaction type")
        with right:
            st.subheader("Value by account type")
            chart = chart_value_by_account_type(tx)
            data = tx.groupby(["ACCOUNT_TYPE", "TYPE_LABEL"], as_index=False).agg(
                value=("AMOUNT", "sum"), transactions=("TRANSACTION_ID", "count")
            )
            show_chart(chart, data, "value by account and transaction type")

        left, right = st.columns(2, gap="large")
        with left:
            st.subheader("Top 10 customers by value")
            chart = chart_top_customers(tx)
            data = (
                tx.dropna(subset=["CUSTOMER_NAME"])
                .groupby(["CUSTOMER_ID", "CUSTOMER_NAME"], as_index=False)
                .agg(value=("AMOUNT", "sum"), transactions=("TRANSACTION_ID", "count"))
                .nlargest(10, "value")
            )
            show_chart(chart, data, "top 10 customers")
        with right:
            st.subheader("Transaction amounts")
            chart = chart_amount_distribution(tx)
            band = (tx["AMOUNT"] // 100 * 100).astype(int)
            data = band.value_counts().sort_index().rename_axis("band_start").reset_index(
                name="transactions"
            )
            data.insert(0, "amount range", data["band_start"].map(
                lambda b: f"${b:,} to ${b + 100:,}"
            ))
            data = data.drop(columns="band_start")
            show_chart(chart, data, "amounts in $100 bands")
        st.caption(
            "The generator picks amounts at random between $1 and $1,000, so an even "
            "spread across the bands is what correct data looks like here."
        )

# ---- Customer history (SCD2)
with history:
    customers = model["customers"]
    versions = customers.groupby("CUSTOMER_ID")["CUSTOMER_ID"].transform("count")
    changed = customers[versions > 1].sort_values(["CUSTOMER_ID", "EFFECTIVE_FROM"])

    st.markdown(
        "`dim_customers` is built from a **dbt snapshot** (SCD Type 2, check strategy on "
        "first name, last name and email). When a customer changes, the old row is closed "
        "with an **effective to** time and a new current row is added, so history is kept "
        "instead of overwritten."
    )
    h1, h2 = st.columns(2)
    h1.metric("Customers with history", f"{changed['CUSTOMER_ID'].nunique():,}", border=True)
    h2.metric("Customer versions stored", f"{len(customers):,}", border=True)

    if changed.empty:
        st.info(
            "No customer changes captured yet. A new Snowflake account starts its snapshot "
            "history from scratch; update a customer in Postgres and run the pipeline to "
            "see one appear."
        )
    else:
        st.dataframe(
            changed[["CUSTOMER_ID", "CUSTOMER_NAME", "EMAIL", "EFFECTIVE_FROM", "EFFECTIVE_TO",
                     "IS_CURRENT"]],
            hide_index=True,
            width="stretch",
            column_config={
                "CUSTOMER_ID": "Customer ID",
                "CUSTOMER_NAME": "Name",
                "EMAIL": "Email",
                "EFFECTIVE_FROM": st.column_config.DatetimeColumn("Valid from"),
                "EFFECTIVE_TO": st.column_config.DatetimeColumn("Valid to"),
                "IS_CURRENT": st.column_config.CheckboxColumn("Current"),
            },
        )

    accounts = model["accounts"]
    account_versions = accounts.groupby("ACCOUNT_ID")["ACCOUNT_ID"].transform("count")
    changed_accounts = accounts[account_versions > 1]
    st.caption(
        f"Accounts are tracked the same way (on customer, account type and balance): "
        f"{changed_accounts['ACCOUNT_ID'].nunique():,} account(s) with history."
    )

# ---- Data quality
with quality:
    known_accounts = set(model["current_accounts"]["ACCOUNT_ID"].dropna())
    known_customers = set(model["current_customers"]["CUSTOMER_ID"].dropna())
    orphan_tx = tx_all[~tx_all["ACCOUNT_ID"].isin(known_accounts)]
    accounts_without_customer = model["current_accounts"][
        ~model["current_accounts"]["CUSTOMER_ID"].isin(known_customers)
    ]
    duplicate_ids = int(tx_all["TRANSACTION_ID"].duplicated().sum())
    multi_current = int(
        model["current_customers"]["CUSTOMER_ID"].duplicated().sum()
    )

    def status(ok: bool) -> str:
        return "✅ OK" if ok else "⚠️ Review"

    checks = pd.DataFrame(
        [
            {
                "Check": "Transactions with a matching account",
                "Result": f"{len(orphan_tx):,} orphan transaction(s)",
                "Status": status(orphan_tx.empty),
            },
            {
                "Check": "Accounts with a matching customer",
                "Result": f"{len(accounts_without_customer):,} account(s) without a customer",
                "Status": status(accounts_without_customer.empty),
            },
            {
                "Check": "Unique transaction IDs in fact_transactions",
                "Result": f"{duplicate_ids:,} duplicate(s)",
                "Status": status(duplicate_ids == 0),
            },
            {
                "Check": "One current row per customer (SCD2)",
                "Result": f"{multi_current:,} customer(s) with more than one current row",
                "Status": status(multi_current == 0),
            },
        ]
    )
    st.dataframe(checks, hide_index=True, width="stretch")

    if not orphan_tx.empty or not accounts_without_customer.empty:
        missing_accounts = sorted(orphan_tx["ACCOUNT_ID"].dropna().unique(), key=lambda v: (len(v), v))
        st.markdown(
            "**Why this happens:** the Kafka consumer writes to MinIO in batches of 50 rows "
            "per table and doesn't flush a partial batch when it's stopped. Rows still in "
            "that last batch never reach Snowflake, so transactions can arrive whose account "
            "(or accounts whose customer) never did."
        )
        if missing_accounts:
            st.caption(
                f"Missing accounts: {', '.join(missing_accounts)} · "
                f"value of orphan transactions: {money(orphan_tx['AMOUNT'].sum())}"
            )
        if not accounts_without_customer.empty:
            lonely = accounts_without_customer.sort_values(
                "ACCOUNT_ID", key=lambda ids: pd.to_numeric(ids, errors="coerce")
            )
            pairs = [
                f"account {a} (customer {c})"
                for a, c in zip(lonely["ACCOUNT_ID"], lonely["CUSTOMER_ID"])
            ]
            st.caption(f"Accounts whose customer is missing: {', '.join(pairs)}")
        st.caption(
            "Possible fix: flush the remaining buffer when the consumer shuts down, or "
            "flush on a timer as well as on batch size."
        )

    freshness = pd.DataFrame(
        [
            {"Measure": "Latest transaction time", "Value": str(tx_all["TRANSACTION_TIME"].max())},
            {"Measure": "Latest dbt load", "Value": str(tx_all["LOAD_TIMESTAMP"].max())},
        ]
    )
    st.markdown("##### Freshness")
    st.dataframe(freshness, hide_index=True, width="stretch")

st.divider()
st.caption(
    f"Source: {source}. Built with Streamlit + Altair on the dbt marts "
    "`dim_customers`, `dim_accounts` and `fact_transactions`."
)
