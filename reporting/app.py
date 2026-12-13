"""Streamlit entry point of the CorpTech Lakehouse dashboard.

Only the page frame lives here. Each tab is a module in `reporting/views/` with a `render()`
function, so the owners of the four views work in separate files:

- `views/finance.py` (view 1, Cli), `views/hr_enps.py` (view 2, Hnin),
- `views/crm.py` (view 3, Li), `views/dq_health.py` (view 4, Hnin).

Shared helpers: `reporting/db.py` (read Delta tables) and `reporting/ui.py` (display). The folder
is not called `pages/` because Streamlit turns that name into its own navigation menu.
"""

from __future__ import annotations

import streamlit as st

from reporting.db import get_lakehouse_root, table_exists
from reporting.ui import render_view
from reporting.views import crm, dq_health, finance, hr_enps, overview

VIEWS = [
    ("Home / Overview", overview),
    ("1. Finance & Profitability", finance),
    ("2. HR, Attrition & eNPS", hr_enps),
    ("3. CRM Engagement", crm),
    ("4. Pipeline & DQ Health", dq_health),
]


def main() -> None:
    st.set_page_config(
        page_title="CorpTech Lakehouse Analytics",
        page_icon=":bar_chart:",
        layout="wide",
    )

    st.title("CorpTech Consulting — Enterprise Lakehouse")
    st.markdown("Reporting layer on the Gold and DQ Delta tables (**Streamlit + DuckDB**).")

    with st.sidebar:
        st.header("Lakehouse Status")
        st.code(str(get_lakehouse_root()), language="text")
        if st.button("Refresh Status"):
            st.rerun()
        st.divider()
        for _, rel_path, _ in overview.EXPECTED_TABLES:
            icon = "Ready" if table_exists(rel_path) else "Missing"
            st.text(f"[{icon}] {rel_path}")

    for tab, (name, view) in zip(st.tabs([name for name, _ in VIEWS]), VIEWS):
        with tab:
            render_view(name, view.render)


if __name__ == "__main__":
    main()
