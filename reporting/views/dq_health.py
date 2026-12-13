"""Dashboard view 4: Pipeline & Data Quality Health (owner: Hnin).

Read only Gold tables and `dq_audit_results`.
Start widget keys with `dq_`, because all tabs share one page.
"""

from __future__ import annotations

import streamlit as st

from reporting.db import read_delta_table


def render() -> None:
    st.subheader("Pipeline & Data Quality Health (TODO)")
    st.warning(
        "TODO: Build interactive DQ health charts, daily ingested vs. quarantined "
        "metrics, and rule/table failure breakdowns from `dq/dq_audit_results`."
    )
    audit_df = read_delta_table("dq/dq_audit_results", limit=200)
    if audit_df is not None:
        st.caption("Preview of `dq/dq_audit_results` (DuckDB `delta_scan` connectivity check):")
        st.dataframe(audit_df, use_container_width=True, hide_index=True)
    else:
        st.info("No `dq/dq_audit_results` table found yet.")
