"""Dashboard view 2: HR, Attrition & eNPS Pulse (owner: Hnin).

Read only Gold tables and `dq_audit_results`.
Start widget keys with `hr_`, because all tabs share one page.
"""

from __future__ import annotations

import streamlit as st


def render() -> None:
    st.subheader("HR, Attrition & eNPS Pulse (TODO)")
    st.warning(
        "TODO: Implement this view reading from `gold/gold_hr_enps_analytics` "
        "(and optional comment insights).\n\n"
        "Required KPIs (see `docs/STUDENT_ASSIGNMENT.md` Section 4.5):\n"
        "- Company & departmental eNPS score\n"
        "- 10-question driver breakdown (`Q02`–`Q10`)\n"
        "- Attrition breakdown by department, `work_mode`, and `compa_ratio` bucket\n"
        "- Filterable written employee comments"
    )
