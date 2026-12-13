"""Small helpers shared by the dashboard views."""

from __future__ import annotations

import logging
from collections.abc import Callable

import streamlit as st

from reporting.db import table_exists

logger = logging.getLogger(__name__)


def tables_ready(*relative_paths: str) -> bool:
    """True if every table exists; otherwise tell the user which ones are not built yet."""
    missing = [path for path in relative_paths if not table_exists(path)]
    if missing:
        st.info("Not built yet: " + ", ".join(f"`{path}`" for path in missing))
    return not missing


def render_view(name: str, render: Callable[[], None]) -> None:
    """Render one view; an error stays inside its own tab so the other views keep working.

    To leave a view early use `return`, not `st.stop()`: that would also skip every later tab.
    """
    try:
        render()
    except Exception as exc:
        logger.exception("View %s failed", name)
        st.error(f"This view failed to load: {type(exc).__name__}: {exc}")
