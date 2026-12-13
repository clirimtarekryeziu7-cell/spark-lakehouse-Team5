"""Home tab: which Lakehouse tables are built."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from reporting.db import get_lakehouse_root, get_table_row_count, table_exists

EXPECTED_TABLES: list[tuple[str, str, str]] = [
    ("DQ Audit", "dq/dq_audit_results", "Pipeline data quality audit log"),
    ("Gold", "gold/gold_project_profitability", "Project revenue, labor cost & margin"),
    ("Gold", "gold/gold_department_finance", "Department expenses & utilization"),
    ("Gold", "gold/gold_client_engagement", "CRM events, API latency & ARR delta"),
    ("Gold", "gold/gold_hr_enps_analytics", "eNPS, Q02-Q10 drivers & attrition"),
    ("Gold", "gold/gold_hr_attrition", "Attrition by compa-ratio bucket"),
    ("Gold", "gold/gold_survey_comments", "Anonymised survey comments"),
    ("Gold", "gold/gold_employee_churn_features", "Point-in-time ML churn features"),
]


def render() -> None:
    """Render the Lakehouse status overview home page."""
    st.subheader("Lakehouse Table Availability")
    st.caption(f"Reading Delta Lake tables from `{get_lakehouse_root().resolve()}`")

    rows: list[dict[str, object]] = []
    for layer, rel_path, description in EXPECTED_TABLES:
        exists = table_exists(rel_path)
        row_count = get_table_row_count(rel_path) if exists else None
        rows.append(
            {
                "Layer": layer,
                "Table Path": rel_path,
                "Status": "Ready" if exists else "Not built yet",
                "Row Count": row_count if row_count is not None else 0,
                "Purpose": description,
            }
        )

    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    st.info("Tables marked *Not built yet* appear here once their Gold job has run.")
