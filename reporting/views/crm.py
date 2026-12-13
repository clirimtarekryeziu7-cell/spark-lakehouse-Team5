"""Dashboard view 3: CRM Client Engagement (owner: Li).

Read only Gold tables and `dq_audit_results`.
Start widget keys with `crm_`, because all tabs share one page.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from reporting.db import query_delta
from reporting.ui import tables_ready

MART = "gold/gold_client_engagement"
VIP = "VIP_CORP_001"
ALL_CLIENTS = "All clients"

# Averages are weighted by the number of calls behind each row.
AVG_LATENCY = (
    "SUM(avg_api_latency_ms * latency_sample_count) / NULLIF(SUM(latency_sample_count), 0)"
)

DEFINITIONS = f"""
- **Events**: number of CRM events.
- **{VIP} share**: its events divided by all events of the selected dates and tiers.
- **Critical tickets**: support tickets with severity `critical`.
- **Avg API latency**: mean over `api_call` events, weighted by the number of calls.
- **p95 API latency**: 95% of a client's calls that day were at least this fast. It is shown for one
  client only, because percentiles of different clients cannot be combined.
- **Rate limited (429)**: API calls refused with HTTP 429.
- **Open pipeline ARR**: yearly revenue change of renewal opportunities that are not yet
  `closed_won`, counting each opportunity once, at its latest event. It is the current value, so the
  date filter does not apply.
"""


def _query(sql: str, params: list) -> pd.DataFrame:
    return query_delta(sql, params, t=MART)


def _where(clauses: list[str]) -> str:
    return "WHERE " + " AND ".join(clauses) if clauses else ""


def render() -> None:
    st.subheader("CRM Client Engagement")
    if not tables_ready(MART):
        return

    bounds = _query("SELECT MIN(event_date) AS lo, MAX(event_date) AS hi FROM {t}", []).iloc[0]
    first, last = bounds["lo"].date(), bounds["hi"].date()
    tiers = _query("SELECT DISTINCT client_tier FROM {t} ORDER BY 1", [])["client_tier"].tolist()
    clients = _query("SELECT DISTINCT client_id FROM {t} ORDER BY 1", [])["client_id"].tolist()

    left, middle, right = st.columns(3)
    dates = left.date_input(
        "Date range", (first, last), min_value=first, max_value=last, key="crm_dates"
    )
    picked_tiers = middle.multiselect("Client tier", tiers, key="crm_tiers", placeholder="All")
    client = right.selectbox("Client", [ALL_CLIENTS, *clients], key="crm_client")
    if len(dates) != 2:
        st.info("Pick an end date.")
        return

    # Filter values are passed as parameters, never written into the SQL.
    who: list[str] = []
    who_params: list = []
    if picked_tiers:
        who.append(f"client_tier IN ({', '.join('?' for _ in picked_tiers)})")
        who_params += picked_tiers
    if client != ALL_CLIENTS:
        who.append("client_id = ?")
        who_params.append(client)
    where = _where([*who, "event_date BETWEEN ? AND ?"])
    params = [*who_params, *dates]

    kpi = _query(
        f"""SELECT COALESCE(SUM(event_count), 0) AS events,
                   SUM(CASE WHEN client_id = '{VIP}' THEN event_count ELSE 0 END) AS vip,
                   SUM(critical_ticket_count) AS critical,
                   {AVG_LATENCY} AS latency,
                   SUM(rate_limited_count) AS limited
            FROM {{t}} {where}""",
        params,
    ).iloc[0]
    if not kpi["events"]:
        st.info("No events match these filters.")
        return
    pipeline = _query(
        f"SELECT SUM(pipeline_arr_delta_eur) AS arr FROM {{t}} {_where(who)}", who_params
    ).iloc[0]["arr"]

    one_client = client != ALL_CLIENTS
    latency = "-" if pd.isna(kpi["latency"]) else f"{kpi['latency']:,.0f} ms"
    top = st.columns(3)
    top[0].metric("Events", f"{kpi['events']:,.0f}")
    if not one_client:
        top[1].metric(f"{VIP} share", f"{kpi['vip'] / kpi['events']:.1%}")
    top[2].metric("Critical tickets", f"{kpi['critical']:,.0f}")
    bottom = st.columns(3)
    bottom[0].metric("Avg API latency", latency)
    bottom[1].metric("Rate limited (429)", f"{kpi['limited']:,.0f}")
    bottom[2].metric("Open pipeline ARR", f"EUR {pipeline:,.0f}")
    with st.expander("How these numbers are calculated"):
        st.markdown(DEFINITIONS)

    st.markdown("Event volume by client tier and event type")
    volume = _query(
        f"""SELECT CASE WHEN client_id = '{VIP}' THEN '{VIP}' ELSE client_tier END AS segment,
                   event_type AS "Event type", SUM(event_count)::BIGINT AS events
            FROM {{t}} {where} GROUP BY ALL ORDER BY ALL""",
        params,
    )
    st.bar_chart(
        volume,
        x="segment",
        y="events",
        color="Event type",
        x_label="Client tier",
        y_label="Events",
    )
    st.caption(f"{VIP} has its own bar; its tier's bar holds the other clients of that tier.")

    if not one_client:
        st.markdown("Top 10 clients by events")
        top_clients = _query(
            f"""SELECT client_id AS "Client", client_tier AS "Tier",
                       SUM(event_count)::BIGINT AS "Events",
                       SUM(critical_ticket_count)::BIGINT AS "Critical tickets",
                       ROUND({AVG_LATENCY})::BIGINT AS "Avg API latency (ms)",
                       SUM(rate_limited_count)::BIGINT AS "Rate limited (429)"
                FROM {{t}} {where}
                GROUP BY client_id, client_tier
                ORDER BY "Events" DESC, client_id
                LIMIT 10""",
            params,
        )
        st.dataframe(top_clients, hide_index=True, use_container_width=True)

    daily = _query(
        f"""SELECT event_date,
                   100 * SUM(CASE WHEN client_id = '{VIP}' THEN event_count ELSE 0 END)
                       / SUM(event_count) AS vip_share_pct,
                   {AVG_LATENCY} AS "Average",
                   MAX(p95_api_latency_ms) AS "p95",
                   SUM(critical_ticket_count)::BIGINT AS critical_tickets
            FROM {{t}} {where} GROUP BY event_date ORDER BY event_date""",
        params,
    )
    if not one_client:
        st.markdown(f"{VIP} share of daily traffic (%)")
        st.line_chart(
            daily, x="event_date", y="vip_share_pct", x_label="Date", y_label="VIP share (%)"
        )

    if one_client:
        st.markdown("API latency per day (average and p95)")
        st.line_chart(
            daily, x="event_date", y=["Average", "p95"], x_label="Date", y_label="Latency (ms)"
        )
    else:
        st.markdown("Average API latency per day (ms)")
        st.line_chart(daily, x="event_date", y="Average", x_label="Date", y_label="Latency (ms)")
        st.caption("Pick a client to see its p95 latency.")

    st.markdown("Critical support tickets per day")
    st.line_chart(
        daily, x="event_date", y="critical_tickets", x_label="Date", y_label="Critical tickets"
    )
