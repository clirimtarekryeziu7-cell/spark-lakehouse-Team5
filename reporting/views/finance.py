"""Dashboard view 1: Finance & Project Profitability (owner: Cli).

Reads only Gold tables: `gold_project_profitability` (project × month) and
`gold_department_finance` (department × category × month). Widget keys start with `finance_`,
because all tabs share one page.

Sections (assignment §4.5, view 1):
1. Headline numbers for the selected months: net revenue, credit notes, labour cost, gross margin.
2. Revenue vs. credit notes vs. labour cost per month.
3. Top and bottom projects by gross margin.
4. Budget burn: labour cost as % of each project's budget.
5. Department expenses by category, with headcount and billable utilization.

Margin % follows the Gold rule: only shown when net revenue is at least 1 cent (a credit-only
period would otherwise show a loss as a profit).
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from reporting.db import query_delta
from reporting.ui import tables_ready

PROJECTS = "gold/gold_project_profitability"
DEPARTMENTS = "gold/gold_department_finance"

# Categorical slots in fixed order (validated: CVD ΔE >= 11.8 light). Colour follows the series,
# never its rank; contrast is below 3:1 for some slots, so every chart has a data table.
SERIES_COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]
MONEY_SERIES = ["Invoiced revenue", "Credit notes", "Labour cost"]
TOP_N = 10


def _eur(value: float | None) -> str:
    if value is None or pd.isna(value):
        return "–"
    return f"−€{-value:,.0f}" if value < 0 else f"€{value:,.0f}"


def _pct(value: float | None) -> str:
    return "–" if value is None or pd.isna(value) else f"{value:,.1f}%"


def _filters() -> tuple[str, str, list[str]] | None:
    """Month range and project status, in one row above the charts."""
    options = query_delta(
        "SELECT DISTINCT year_month, project_status FROM {p} ORDER BY year_month", p=PROJECTS
    )
    if options is None or options.empty:
        st.info("`gold_project_profitability` has no rows yet.")
        return None
    months = sorted(options["year_month"].dropna().unique().tolist())
    statuses = sorted(options["project_status"].dropna().unique().tolist())

    left, right = st.columns([2, 1])
    with left:
        if len(months) > 1:
            start, end = st.select_slider(
                "Months", options=months, value=(months[0], months[-1]), key="finance_months"
            )
        else:
            start = end = months[0]
            st.caption(f"Month: {start}")
    with right:
        chosen = st.multiselect("Project status", statuses, default=statuses, key="finance_status")
    return start, end, chosen


def _kpis(start: str, end: str, statuses: list[str]) -> None:
    df = query_delta(
        """
        SELECT SUM(net_revenue_eur) AS net, SUM(credit_notes_eur) AS credit,
               SUM(labor_cost_eur) AS labor, SUM(gross_margin_eur) AS margin
        FROM {p}
        WHERE year_month BETWEEN ? AND ? AND list_contains(?, project_status)
        """,
        [start, end, statuses],
        p=PROJECTS,
    )
    row = df.iloc[0]
    net = row["net"]
    pct = row["margin"] / net * 100 if pd.notna(net) and net >= 0.01 else None
    cols = st.columns(5)
    cols[0].metric("Net revenue", _eur(net))
    cols[1].metric("Credit notes", _eur(row["credit"]))
    cols[2].metric("Labour cost (point-in-time)", _eur(row["labor"]))
    cols[3].metric("Gross margin", _eur(row["margin"]))
    cols[4].metric(
        "Gross margin %",
        _pct(pct),
        help="Gross margin ÷ net revenue. Blank when net revenue is zero or negative.",
    )


def _monthly(start: str, end: str, statuses: list[str]) -> None:
    st.markdown("#### Revenue, credit notes and labour cost per month")
    df = query_delta(
        """
        SELECT year_month,
               SUM(invoiced_revenue_eur) AS "Invoiced revenue",
               -SUM(credit_notes_eur) AS "Credit notes",
               SUM(labor_cost_eur) AS "Labour cost",
               SUM(net_revenue_eur) AS "Net revenue"
        FROM {p}
        WHERE year_month BETWEEN ? AND ? AND list_contains(?, project_status)
        GROUP BY year_month ORDER BY year_month
        """,
        [start, end, statuses],
        p=PROJECTS,
    )
    long = df.melt("year_month", MONEY_SERIES, var_name="series", value_name="eur")
    chart = (
        alt.Chart(long)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, width={"band": 0.9})
        .encode(
            x=alt.X("year_month:N", title=None, axis=alt.Axis(labelAngle=0)),
            xOffset=alt.XOffset("series:N", sort=MONEY_SERIES),
            y=alt.Y("eur:Q", title="EUR", axis=alt.Axis(format="~s", grid=True)),
            color=alt.Color(
                "series:N",
                sort=MONEY_SERIES,
                scale=alt.Scale(domain=MONEY_SERIES, range=SERIES_COLORS[:3]),
                legend=alt.Legend(orient="top", title=None),
            ),
            tooltip=[
                alt.Tooltip("year_month:N", title="Month"),
                alt.Tooltip("series:N", title="Measure"),
                alt.Tooltip("eur:Q", title="EUR", format=",.0f"),
            ],
        )
        .properties(height=320)
    )
    st.altair_chart(chart, width="stretch")
    st.caption("Credit notes are shown as positive amounts; net revenue = invoiced − credit notes.")
    with st.expander("Show data"):
        st.dataframe(df, hide_index=True, width="stretch")


def _projects(start: str, end: str, statuses: list[str]) -> pd.DataFrame:
    return query_delta(
        """
        SELECT project_id, ANY_VALUE(client_id) AS client_id,
               ANY_VALUE(project_status) AS status, ANY_VALUE(budget_eur) AS budget_eur,
               SUM(net_revenue_eur) AS net_revenue_eur, SUM(labor_cost_eur) AS labor_cost_eur,
               SUM(gross_margin_eur) AS gross_margin_eur, SUM(billable_hours) AS billable_hours
        FROM {p}
        WHERE year_month BETWEEN ? AND ? AND list_contains(?, project_status)
        GROUP BY project_id
        """,
        [start, end, statuses],
        p=PROJECTS,
    ).assign(
        gross_margin_pct=lambda d: (d["gross_margin_eur"] / d["net_revenue_eur"] * 100).where(
            d["net_revenue_eur"] >= 0.01
        ),
        budget_utilization_pct=lambda d: (d["labor_cost_eur"] / d["budget_eur"] * 100).where(
            d["budget_eur"] > 0
        ),
    )


def _margin_tables(projects: pd.DataFrame) -> None:
    st.markdown("#### Top and bottom projects by gross margin (EUR)")
    columns = {
        "project_id": "Project",
        "net_revenue_eur": st.column_config.NumberColumn("Net revenue €", format="%,.0f"),
        "labor_cost_eur": st.column_config.NumberColumn("Labour cost €", format="%,.0f"),
        "gross_margin_eur": st.column_config.NumberColumn("Gross margin €", format="%,.0f"),
        "margin_pct_text": st.column_config.TextColumn("Margin %"),
    }
    shown = list(columns)
    # Shown as text so a blank margin reads "–" rather than "None".
    ranked = projects.sort_values("gross_margin_eur", ascending=False).assign(
        margin_pct_text=lambda d: d["gross_margin_pct"].map(_pct)
    )
    left, right = st.columns(2)
    with left:
        st.caption(f"Top {TOP_N}")
        st.dataframe(
            ranked.head(TOP_N)[shown],
            column_config=columns,
            hide_index=True,
            width="stretch",
        )
    with right:
        st.caption(f"Bottom {TOP_N}")
        st.dataframe(
            ranked.tail(TOP_N).iloc[::-1][shown],
            column_config=columns,
            hide_index=True,
            width="stretch",
        )
    st.caption("Margin % is blank where net revenue is zero or negative (credit notes only).")


def _budget_burn(projects: pd.DataFrame) -> None:
    st.markdown("#### Budget burn")
    with_budget = projects.dropna(subset=["budget_utilization_pct"])
    over = int((with_budget["budget_utilization_pct"] > 100).sum())
    verb = "is" if over == 1 else "are"
    st.caption(
        f"Labour cost in the selected months as % of budget. {over} of {len(with_budget)} "
        f"projects {verb} over 100%."
    )
    top = with_budget.nlargest(15, "budget_utilization_pct")
    bars = (
        alt.Chart(top)
        .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4, color=SERIES_COLORS[0])
        .encode(
            y=alt.Y("project_id:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
            x=alt.X("budget_utilization_pct:Q", title="% of budget used"),
            tooltip=[
                alt.Tooltip("project_id:N", title="Project"),
                alt.Tooltip("budget_utilization_pct:Q", title="% of budget", format=".1f"),
                alt.Tooltip("labor_cost_eur:Q", title="Labour cost €", format=",.0f"),
                alt.Tooltip("budget_eur:Q", title="Budget €", format=",.0f"),
            ],
        )
    )
    limit = alt.Chart(pd.DataFrame({"x": [100]})).mark_rule(strokeDash=[4, 4]).encode(x="x:Q")
    chart = (bars + limit).properties(height=26 * max(len(top), 1))
    st.altair_chart(chart, width="stretch")
    with st.expander("Show data"):
        st.dataframe(
            with_budget.sort_values("budget_utilization_pct", ascending=False)[
                ["project_id", "status", "budget_eur", "labor_cost_eur", "budget_utilization_pct"]
            ],
            hide_index=True,
            width="stretch",
        )


def _departments(start: str, end: str) -> None:
    st.markdown("#### Department expenses by category")
    if not tables_ready(DEPARTMENTS):
        return
    df = query_delta(
        """
        SELECT department, category, SUM(total_expense_eur) AS expense_eur,
               SUM(expense_count) AS expense_count
        FROM {d} WHERE year_month BETWEEN ? AND ?
        GROUP BY department, category
        """,
        [start, end],
        d=DEPARTMENTS,
    )
    categories = sorted(df["category"].dropna().unique().tolist())
    chart = (
        alt.Chart(df)
        .mark_bar(stroke="white", strokeWidth=2)
        .encode(
            x=alt.X("department:N", title=None, sort="-y", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("sum(expense_eur):Q", title="EUR", axis=alt.Axis(format="~s")),
            color=alt.Color(
                "category:N",
                sort=categories,
                scale=alt.Scale(domain=categories, range=SERIES_COLORS[: len(categories)]),
                legend=alt.Legend(orient="top", title=None),
            ),
            order=alt.Order("category:N"),
            tooltip=[
                alt.Tooltip("department:N", title="Department"),
                alt.Tooltip("category:N", title="Category"),
                alt.Tooltip("expense_eur:Q", title="EUR", format=",.0f"),
                alt.Tooltip("expense_count:Q", title="Expenses"),
            ],
        )
        .properties(height=320)
    )
    st.altair_chart(chart, width="stretch")
    with st.expander("Show data"):
        st.dataframe(df, hide_index=True, width="stretch")

    # HR metrics repeat on every category row of a department-month: take them once.
    hr = query_delta(
        """
        SELECT department, year_month,
               ANY_VALUE(headcount) AS headcount,
               ANY_VALUE(billable_hours) AS billable_hours,
               ANY_VALUE(available_hours) AS available_hours,
               ANY_VALUE(billable_utilization_pct) AS billable_utilization_pct
        FROM {d} WHERE year_month BETWEEN ? AND ?
        GROUP BY department, year_month ORDER BY department, year_month
        """,
        [start, end],
        d=DEPARTMENTS,
    )
    st.markdown("#### Headcount and billable utilization")
    st.caption(
        "Headcount = employees active in the department on any day of the month, so someone who "
        "moved department that month counts in both, and the departments can add up to a little "
        "more than the company total. The HR view counts headcount on one day (the first survey "
        "day), so the two views can differ slightly. Utilization = billable hours ÷ (active "
        "employee-weekdays × 8 h); weekend hours count as billable, so a value can pass 100%."
    )
    st.dataframe(
        hr,
        column_config={
            "department": "Department",
            "year_month": "Month",
            "headcount": st.column_config.NumberColumn("Headcount"),
            "billable_hours": st.column_config.NumberColumn("Billable h", format="%,.0f"),
            "available_hours": st.column_config.NumberColumn("Available h", format="%,.0f"),
            "billable_utilization_pct": st.column_config.NumberColumn(
                "Utilization %", format="%.1f%%"
            ),
        },
        hide_index=True,
        width="stretch",
    )


def render() -> None:
    st.subheader("Finance & Project Profitability")
    if not tables_ready(PROJECTS):
        return
    chosen = _filters()
    if chosen is None:
        return
    start, end, statuses = chosen
    if not statuses:
        st.info("Pick at least one project status.")
        return

    _kpis(start, end, statuses)
    _monthly(start, end, statuses)
    projects = _projects(start, end, statuses)
    _margin_tables(projects)
    _budget_burn(projects)
    _departments(start, end)
