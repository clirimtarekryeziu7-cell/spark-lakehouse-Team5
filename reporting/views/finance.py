"""Dashboard view 1: Finance & Project Profitability (owner: Cli).

Read only Gold tables and `dq_audit_results`.
Start widget keys with `finance_`, because all tabs share one page.
"""

from __future__ import annotations

import streamlit as st


def render() -> None:
    st.subheader("Finance & Project Profitability (TODO)")
    st.warning(
        "TODO: Implement this view reading from `gold/gold_project_profitability` "
        "and `gold/gold_department_finance`.\n\n"
        "Required KPIs (see `docs/STUDENT_ASSIGNMENT.md` Section 4.5):\n"
        "- Net revenue vs. credit notes (EUR)\n"
        "- Point-in-time labor cost (EUR)\n"
        "- Top/bottom gross margin projects & budget utilization\n"
        "- Departmental expense breakdown"
    )
