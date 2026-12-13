"""Dashboard view 3: CRM Client Engagement (owner: Li).

Read only Gold tables and `dq_audit_results`.
Start widget keys with `crm_`, because all tabs share one page.
"""

from __future__ import annotations

import streamlit as st


def render() -> None:
    st.subheader("CRM Client Engagement (TODO)")
    st.warning(
        "TODO: Implement this view reading from `gold/gold_client_engagement`.\n\n"
        "Required KPIs (see `docs/STUDENT_ASSIGNMENT.md` Section 4.5):\n"
        "- Event volume by client tier and `event_type`\n"
        "- `VIP_CORP_001` traffic share\n"
        "- Average API latency & critical support ticket trends"
    )
