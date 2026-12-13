"""Dashboard view 4: Pipeline & Data Quality Health (owner: Hnin).

Reads only `dq/dq_audit_results`. Start widget keys with `dq_`, because all tabs share one page.

- The audit table keeps the latest result per batch date and table: re-running a day replaces it.
- Rows ingested = the Bronze `row_count` check. Rows quarantined = `failed_count` of the Silver
  `quarantine_ratio` check, whose `total_count` is every row the Silver job read (team definition,
  `docs/architecture.md` §6: duplicate copies count as quarantined).
- A source can be picked by its Bronze or its Silver name; the view then shows both tables.
- `INFO` rows only carry row counts, so they are not counted as checks.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import query_delta
from reporting.ui import tables_ready

AUDIT = "dq/dq_audit_results"

# Daily Bronze source -> the Silver table whose `quarantine_ratio` covers the same rows. The
# reference snapshots (clients, projects, survey_questions) are reloaded in full every day, so
# adding them up per day would say nothing.
DAILY_SOURCES = {
    "crm_events": "silver_crm_events",
    "employee_surveys": "silver_survey_responses",
    "employees": "silver_employees_scd2",
    "expenses": "silver_expenses",
    "fx_rates": "silver_fx_rates_daily",
    "invoices": "silver_invoices",
    "timesheets": "silver_timesheets",
}
QUARANTINE_LIMIT = 0.08  # assignment §4.3: warn above 8%

LAYERS = ["bronze", "silver", "gold"]
STATUSES = ["PASS", "WARN", "FAIL"]
STATUS_COLORS = {"PASS": "#0aac23", "WARN": "#fbb315", "FAIL": "#dc3c3d"}
KEPT, QUARANTINED, PENDING = "Passed row checks", "Quarantined", "Not checked by Silver"
ROW_COLORS = {KEPT: "#257de0", QUARANTINED: "#f47230", PENDING: "#a6a6a6"}


def checks_only(audit: pd.DataFrame) -> pd.DataFrame:
    return audit[audit["severity"] != "INFO"]


def daily_rows(audit: pd.DataFrame) -> pd.DataFrame:
    """One row per batch date and daily source: ingested, kept, quarantined and pending rows."""
    bronze = audit[(audit["layer"] == "bronze") & (audit["check_name"] == "row_count")]
    silver = audit[(audit["layer"] == "silver") & (audit["check_name"] == "quarantine_ratio")]
    bronze = bronze[bronze["table_name"].isin(DAILY_SOURCES)]
    out = bronze[["batch_date", "table_name", "total_count"]].rename(
        columns={"table_name": "source", "total_count": "ingested"}
    )
    out["silver_table"] = out["source"].map(DAILY_SOURCES)
    out = out.merge(
        silver[["batch_date", "table_name", "failed_count", "total_count"]].rename(
            columns={
                "table_name": "silver_table",
                "failed_count": "quarantined",
                "total_count": "read",
            }
        ),
        on=["batch_date", "silver_table"],
        how="left",
    )
    out[["quarantined", "read"]] = out[["quarantined", "read"]].fillna(0).astype("int64")
    out["kept"] = out["read"] - out["quarantined"]
    out["pending"] = (out["ingested"] - out["read"]).clip(lower=0)
    return out.drop(columns="silver_table")


def quarantine_by_source(rows: pd.DataFrame) -> pd.DataFrame:
    """Quarantine rate per source over the rows Silver has read (unread sources are left out)."""
    out = rows.groupby("source", as_index=False)[["ingested", "read", "quarantined"]].sum()
    out = out[out["read"] > 0]
    out["rate"] = out["quarantined"] / out["read"]
    return out.sort_values("rate", ascending=False, ignore_index=True)


def open_findings(audit: pd.DataFrame) -> pd.DataFrame:
    """Checks that did not pass, per table and rule, worst and most frequent first."""
    bad = checks_only(audit)
    bad = bad[bad["status"] != "PASS"]
    out = bad.groupby(["layer", "table_name", "check_name", "status"], as_index=False).agg(
        days=("batch_date", "nunique"),
        failed=("failed_count", "sum"),
        checked=("total_count", "sum"),
        last_day=("batch_date", "max"),
    )
    return out.sort_values(
        ["status", "days", "failed"], ascending=[True, False, False], ignore_index=True
    )


def status_grid(audit: pd.DataFrame) -> pd.DataFrame:
    """Worst status (0 PASS, 1 WARN, 2 FAIL) per layer.table and day; NaN = no checks."""
    checks = checks_only(audit)
    checks = checks.assign(
        table=checks["layer"] + "." + checks["table_name"],
        level=checks["status"].map(STATUSES.index),
    )
    grid = checks.pivot_table(index="table", columns="batch_date", values="level", aggfunc="max")
    # Every calendar day gets a column, so a day that never ran stays blank.
    grid = grid.reindex(columns=pd.date_range(grid.columns.min(), grid.columns.max()))
    return grid.loc[sorted(grid.index, key=lambda t: (LAYERS.index(t.split(".")[0]), t))]


def run_history(audit: pd.DataFrame) -> pd.DataFrame:
    """One row per batch date and run id with its PASS / WARN / FAIL counts, newest first."""
    checks = checks_only(audit)
    counts = (
        checks.groupby(["batch_date", "run_id", "status"])
        .size()
        .unstack("status", fill_value=0)
        .reindex(columns=STATUSES, fill_value=0)
    )
    info = checks.groupby(["batch_date", "run_id"]).agg(
        tables=("table_name", "nunique"), finished=("checked_at", "max")
    )
    out = info.join(counts).reset_index()
    return out.sort_values(["batch_date", "finished"], ascending=False, ignore_index=True)


def with_partner_tables(tables: list[str]) -> set[str]:
    """Add the Silver table of each chosen Bronze source and the other way round."""
    pairs = DAILY_SOURCES.items()
    return set(tables).union(*({b, s} for b, s in pairs if b in tables or s in tables))


def _layout(fig: go.Figure, height: int, **kwargs) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=0, r=16, t=32, b=0),
        legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, traceorder="normal"),
        **kwargs,
    )
    return fig


def _rows_chart(rows: pd.DataFrame) -> go.Figure:
    daily = rows.groupby("batch_date", as_index=False)[["kept", "quarantined", "pending"]].sum()
    fig = go.Figure()
    for column, label in (("kept", KEPT), ("quarantined", QUARANTINED), ("pending", PENDING)):
        if daily[column].sum():
            fig.add_bar(
                x=daily["batch_date"],
                y=daily[column],
                name=label,
                marker_color=ROW_COLORS[label],
                hovertemplate="%{y:,} rows",
            )
    _layout(fig, 320, barmode="stack", bargap=0.25, hovermode="x unified")
    fig.update_yaxes(tickformat=",", title="Rows ingested")
    return fig


def _rate_chart(rates: pd.DataFrame) -> go.Figure:
    fig = go.Figure(
        go.Bar(
            x=rates["rate"],
            y=rates["source"],
            orientation="h",
            marker_color=ROW_COLORS[QUARANTINED],
            text=[f"{rate:.1%}" for rate in rates["rate"]],
            textposition="outside",
            cliponaxis=False,
            customdata=rates[["quarantined", "read"]],
            hovertemplate="%{y}: %{customdata[0]:,} of %{customdata[1]:,} rows<extra></extra>",
        )
    )
    fig.add_vline(
        x=QUARANTINE_LIMIT,
        line_width=1,
        line_color="#8c8c8c",
        layer="below",
        annotation_text=f"{QUARANTINE_LIMIT:.0%} daily warning limit",
        annotation_position="top",
    )
    _layout(fig, 100 + 36 * len(rates), bargap=0.4)
    fig.update_yaxes(autorange="reversed")
    fig.update_xaxes(tickformat=".0%", range=[0, max(rates["rate"].max() * 1.15, 0.1)])
    return fig


def _findings_chart(findings: pd.DataFrame) -> go.Figure:
    labels = findings["table_name"] + " · " + findings["check_name"]
    fig = go.Figure()
    for status in ("FAIL", "WARN"):
        part = findings["status"] == status
        if part.any():
            fig.add_bar(
                x=findings.loc[part, "days"],
                y=labels[part],
                orientation="h",
                name=status,
                marker_color=STATUS_COLORS[status],
                text=findings.loc[part, "days"],
                textposition="outside",
                cliponaxis=False,
                customdata=findings.loc[part, ["failed", "checked"]],
                hovertemplate="%{y}: %{x} days, %{customdata[0]:,} of %{customdata[1]:,} failed",
            )
    _layout(fig, 100 + 32 * labels.nunique(), barmode="overlay", bargap=0.4, showlegend=True)
    fig.update_yaxes(autorange="reversed")
    fig.update_xaxes(title="Batch days", rangemode="tozero", tickformat="d")
    return fig


def _grid_chart(grid: pd.DataFrame) -> go.Figure:
    names = grid.map(lambda v: "no checks" if pd.isna(v) else STATUSES[int(v)])
    # A mark as well as a color, so the status can be read without telling the colors apart.
    marks = names.replace({"PASS": "", "WARN": "!", "FAIL": "✕", "no checks": ""})
    colors = [STATUS_COLORS[s] for s in STATUSES]
    fig = go.Figure(
        go.Heatmap(
            z=grid.to_numpy(),
            x=[str(day)[:10] for day in grid.columns],
            y=list(grid.index),
            zmin=-0.5,
            zmax=2.5,
            colorscale=[[(i + j) / 3, c] for i, c in enumerate(colors) for j in (0, 1)],
            showscale=False,
            xgap=2,
            ygap=2,
            text=marks.to_numpy(),
            texttemplate="%{text}",
            textfont=dict(color="#191919"),
            customdata=names.to_numpy(),
            hovertemplate="%{y}<br>%{x}: %{customdata}<extra></extra>",
        )
    )
    _layout(fig, 60 + 26 * len(grid))
    # Not a date axis: with a single day, Plotly would draw its cells one millisecond wide.
    fig.update_xaxes(type="category", showgrid=False, nticks=15, tickangle=0)
    fig.update_yaxes(autorange="reversed", showgrid=False)
    return fig


@st.cache_data(ttl=60, show_spinner=False)
def _load_audit() -> pd.DataFrame:
    """Every click reruns the whole app, so keep the audit table for a minute."""
    audit = query_delta("SELECT * FROM {audit}", audit=AUDIT)
    audit["batch_date"] = pd.to_datetime(audit["batch_date"])
    return audit


def _filters(audit: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Draw the filters. Returns the audit rows for all of them, and for dates and tables only."""
    days = audit["batch_date"]
    first, last = days.min().date(), days.max().date()
    col_dates, col_layers, col_tables = st.columns([1, 1, 2])
    picked = col_dates.date_input(
        "Batch dates", (first, last), min_value=first, max_value=last, key="dq_dates"
    )
    layers = col_layers.multiselect("Layers", LAYERS, key="dq_layers")
    tables = col_tables.multiselect("Tables", sorted(audit["table_name"].unique()), key="dq_tables")
    # The picker returns fewer than two dates while a range is being chosen.
    start, end = (picked[0], picked[-1]) if picked else (first, last)
    audit = audit[days.between(pd.Timestamp(start), pd.Timestamp(end))]
    if tables:
        audit = audit[audit["table_name"].isin(with_partner_tables(tables))]
    return (audit[audit["layer"].isin(layers)] if layers else audit), audit


def render() -> None:
    st.subheader("Pipeline & Data Quality Health")
    if not tables_ready(AUDIT):
        return
    everything = _load_audit()
    if everything.empty:
        st.info("The audit table has no results yet.")
        return
    st.caption(
        "Latest result per batch date and table: re-running a day replaces its earlier results."
    )
    audit, all_layers = _filters(everything)
    checks = checks_only(audit)
    if checks.empty:
        st.info("No checks match these filters.")
        return

    counts = checks["status"].value_counts()
    # Row volumes need both the Bronze and the Silver side, so the layer filter is left out.
    rows = daily_rows(all_layers)
    read, ingested = int(rows["read"].sum()), int(rows["ingested"].sum())

    tiles = st.columns(5)
    tiles[0].metric(
        "Batch days", audit["batch_date"].nunique(), help="Days with at least one audit result."
    )
    tiles[1].metric(
        "Checks passed",
        f"{counts.get('PASS', 0) / len(checks):.1%}",
        help="Passed ÷ all checks. One check = one rule on one table on one day; "
        "INFO row counts are not checks.",
    )
    tiles[2].metric(
        "Warnings",
        int(counts.get("WARN", 0)),
        help="Checks above a warning limit. The data is still published. A rule that warns on "
        "14 days counts 14 times.",
    )
    tiles[3].metric(
        "Failures",
        int(counts.get("FAIL", 0)),
        help="Failed ERROR checks. The job stops and does not publish that table.",
    )
    tiles[4].metric(
        "Quarantine rate",
        f"{rows['quarantined'].sum() / read:.1%}" if read else "–",
        help="Quarantined rows ÷ rows checked by Silver, daily sources only. Includes duplicates.",
    )
    if read < ingested:
        st.caption(
            f"The quarantine rate covers {read / ingested:.0%} of the ingested rows; "
            "Silver has not checked the rest yet."
        )

    st.markdown("#### Rows ingested vs. quarantined")
    if rows.empty:
        st.info("There are no Bronze row counts of daily sources for this selection.")
    else:
        left, right = st.columns([3, 2])
        left.plotly_chart(_rows_chart(rows), key="dq_rows_chart")
        rates = quarantine_by_source(rows)
        if rates.empty:
            right.info("Silver has not read any of these rows yet.")
        else:
            right.plotly_chart(_rate_chart(rates), key="dq_rate_chart")
        st.caption(
            "Daily sources only; the layer filter does not apply here. Clients, projects and "
            "survey questions are full snapshots reloaded every day, so they are left out, and so "
            "are survey answers (about ten per response). The 8% limit applies per day, the bars "
            "to the whole period."
        )
        with st.expander("Daily numbers"):
            st.dataframe(
                rows.assign(batch_date=rows["batch_date"].dt.date).sort_values(
                    ["batch_date", "source"], ascending=[False, True]
                ),
                hide_index=True,
            )

    st.markdown("#### Warnings and failures by rule and table")
    findings = open_findings(audit)
    if findings.empty:
        st.success("Every check passed for this selection.")
    else:
        st.plotly_chart(_findings_chart(findings), key="dq_findings_chart")
        st.dataframe(
            findings.assign(last_day=findings["last_day"].dt.date),
            hide_index=True,
        )

    st.markdown("#### Run history")
    st.caption(
        "Worst result per table and day. Green = passed, ! = warning, ✕ = failed, "
        "blank = no checks that day. With many days the marks are hidden: hover over a cell."
    )
    st.plotly_chart(_grid_chart(status_grid(audit)), key="dq_grid_chart")
    history = run_history(audit)
    with st.expander("Runs"):
        st.dataframe(history.assign(batch_date=history["batch_date"].dt.date), hide_index=True)
