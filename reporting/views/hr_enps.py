"""Dashboard view 2: HR, Attrition & eNPS Pulse (owner: Hnin).

Reads only Gold: `gold_hr_enps_analytics` (eNPS, drivers), `gold_hr_attrition` and
`gold_survey_comments`. Start widget keys with `hr_`, because all tabs share one page.

- Cells are rolled up from their counts: eNPS = (promoters - detractors) / respondents x 100,
  driver averages = sum(average x answers) / sum(answers). Averages are never averaged.
- Groups of fewer than `MIN_GROUP` people are not shown. If the hidden groups together are still
  that small, the next smallest group is hidden too: otherwise total minus visible groups would
  give them away.
- Filters must not give a hidden group away either (all work modes minus Hybrid minus Remote =
  Onsite). So seniority is only a group for the whole company, compa-ratio only for all work
  modes, and comment scores ignore the filters. This relies on no department x work mode being
  smaller than `MIN_GROUP` (docs/architecture.md §2.3). The page is for HR, not a public release.
- Attrition follows Gold: people employed on the first survey day who leave within 90 days.
- Comments were already anonymised in Gold (`build_survey_comments.py`): attributes of small
  groups are NULL there, so those comments only show up without that filter.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import query_delta
from reporting.ui import tables_ready

ANALYTICS = "gold/gold_hr_enps_analytics"
ATTRITION = "gold/gold_hr_attrition"
COMMENTS = "gold/gold_survey_comments"

MIN_GROUP = 5
ALL = "All"
DRIVERS = {
    "q02": "Work-life balance",
    "q03": "Fair pay",
    "q04": "Manager support",
    "q05": "Career growth",
    "q06": "Role clarity",
    "q07": "Team collaboration",
    "q08": "Tools and processes",
    "q09": "Leadership vision",
    "q10": "Recognition",
}
TOPICS = {
    "Q01": "Q01 Would recommend us",
    **{q.upper(): f"{q.upper()} {label}" for q, label in DRIVERS.items()},
    "OVERALL": "Overall comment",
}
DIMENSIONS = {
    "department": "Department",
    "work_mode": "Work mode",
    "seniority_level": "Seniority",
    "compa_ratio_bucket": "Compa-ratio (pay vs. peers)",
}
# Questions answered from 0 to 10; the others from 1 to 5.
TEN_POINT = ("Q01", "OVERALL")
# Dimensions with a natural order. The others are sorted by value.
ORDER = {
    "seniority_level": ["Junior", "Mid", "Senior", "Lead", "Principal"],
    "compa_ratio_bucket": ["below_0.90", "0.90-1.10", "above_1.10"],
}
BUCKET_LABELS = {
    "below_0.90": "Below 0.90",
    "0.90-1.10": "0.90 to 1.10",
    "above_1.10": "1.10 and above",
}
# Blue and orange stay apart for color-blind readers; gray is the neutral middle.
CATEGORIES = {
    "detractor_count": ("Detractors (0–6)", "#f47230"),
    "passive_count": ("Passives (7–8)", "#a6a6a6"),
    "promoter_count": ("Promoters (9–10)", "#257de0"),
}
LEAVERS = {
    "voluntary_terminations": ("Voluntary", "#257de0"),
    "involuntary_terminations": ("Involuntary", "#f47230"),
}


def enps(df: pd.DataFrame) -> pd.Series:
    """eNPS per row from the counts; NaN without respondents."""
    people = df["respondent_count"].where(df["respondent_count"] > 0)
    return (df["promoter_count"] - df["detractor_count"]) / people * 100


def protect(groups: pd.DataFrame, count: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split groups into (shown, hidden) by their number of people (module doc)."""
    groups = groups[groups[count] > 0].sort_values(count)
    small = groups[count] < MIN_GROUP
    hidden = int(small.sum())
    if hidden and groups[count][small].sum() < MIN_GROUP:
        hidden += 1
    return groups.iloc[hidden:], groups.iloc[:hidden]


def enps_by(cells: pd.DataFrame, dimension: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(shown, hidden) groups of `dimension` with their counts and eNPS."""
    groups = cells.groupby(dimension, as_index=False)[["respondent_count", *CATEGORIES]].sum()
    groups["enps"] = enps(groups)
    shown, hidden = protect(groups, "respondent_count")
    return _ordered(shown, dimension, "enps"), hidden


def driver_scores(cells: pd.DataFrame) -> pd.DataFrame:
    """Average and number of answers per driver question; no average for small groups."""
    rows = []
    for q, label in DRIVERS.items():
        n = int(cells[f"n_{q}"].sum())
        total = (cells[f"avg_{q}"].fillna(0) * cells[f"n_{q}"]).sum()
        score = total / n if n >= MIN_GROUP else float("nan")
        rows.append({"question": q.upper(), "driver": label, "score": score, "answers": n})
    return pd.DataFrame(rows)


def attrition_by(cells: pd.DataFrame, dimension: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(shown, hidden) groups of `dimension` with headcount, leavers and attrition rates."""
    groups = cells.groupby(dimension, as_index=False)[["headcount", *LEAVERS]].sum()
    for column in LEAVERS:
        groups[_rate(column)] = groups[column] / groups["headcount"]
    groups["total_rate"] = groups[[_rate(c) for c in LEAVERS]].sum(axis=1)
    shown, hidden = protect(groups, "headcount")
    return _ordered(shown, dimension, "total_rate", ascending=False), hidden


def grouped_comments(found: pd.DataFrame, everything: pd.DataFrame) -> pd.DataFrame:
    """Identical texts per question together, the most frequent first.

    `score` is the average over the whole wave (`everything`), whatever the filters: two filtered
    averages could be subtracted to get the score of one comment. No average below `MIN_GROUP`.
    """
    text = ["question_id", "comment_text"]
    scores = everything.groupby(text)["numeric_score"].agg(["mean", "count"])
    scores = scores["mean"].where(scores["count"] >= MIN_GROUP).rename("score").reset_index()
    out = found.groupby(text, as_index=False).agg(times=("comment_text", "size"))
    return out.merge(scores, on=text, how="left").sort_values(
        ["times", "question_id", "comment_text"], ascending=[False, True, True], ignore_index=True
    )


def unmatched(comments: pd.DataFrame, filters: dict[str, str]) -> int:
    """Comments that may belong to the filters, but a filtered attribute is hidden (NULL)."""
    possible = pd.Series(True, index=comments.index)
    for column, value in filters.items():
        possible &= comments[column].isna() | (comments[column] == value)
    return int((possible & comments[list(filters)].isna().any(axis=1)).sum())


def _rate(column: str) -> str:
    return column.replace("terminations", "rate")


def _ordered(groups: pd.DataFrame, dimension: str, value: str, ascending=True) -> pd.DataFrame:
    if dimension not in ORDER:
        return groups.sort_values(
            [value, dimension], ascending=[ascending, True], ignore_index=True
        )
    rank = {name: i for i, name in enumerate(ORDER[dimension])}
    position = groups[dimension].map(rank).fillna(len(rank))
    return groups.assign(_pos=position).sort_values("_pos", ignore_index=True).drop(columns="_pos")


def _signed(value: float) -> str:
    return f"{value:+.1f}".replace("-", "−")


def _label(dimension: str, value: str) -> str:
    return BUCKET_LABELS.get(value, value) if dimension == "compa_ratio_bucket" else str(value)


def _layout(fig: go.Figure, height: int, **kwargs) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=0, r=16, t=32, b=0),
        legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, traceorder="normal"),
        **kwargs,
    )
    return fig


def _enps_chart(groups: pd.DataFrame, dimension: str) -> go.Figure:
    fig = go.Figure()
    for column, (name, color) in CATEGORIES.items():
        fig.add_bar(
            x=groups[column] / groups["respondent_count"],
            y=groups[dimension],
            orientation="h",
            name=name,
            marker_color=color,
            customdata=groups[[column, "respondent_count"]],
            hovertemplate="%{y}: %{customdata[0]:,} of %{customdata[1]:,} people (%{x:.0%})",
        )
    for row in groups.itertuples():
        fig.add_annotation(
            x=1.01,
            xref="paper",  # on the data axis, Plotly drops labels outside its range
            y=getattr(row, dimension),
            text=f"<b>{_signed(row.enps)}</b> · {row.respondent_count:,} people",
            showarrow=False,
            xanchor="left",
        )
    _layout(fig, 90 + 38 * len(groups), barmode="stack", bargap=0.35)
    fig.update_layout(margin_r=130)
    fig.update_xaxes(tickformat=".0%", range=[0, 1], title="Share of respondents")
    fig.update_yaxes(autorange="reversed")
    return fig


def _driver_chart(selected: pd.DataFrame, company: pd.DataFrame | None) -> go.Figure:
    labels = selected["question"] + " " + selected["driver"]
    fig = go.Figure()
    if company is not None:
        fig.add_scatter(
            x=company.set_index("question").loc[selected["question"], "score"],
            y=labels,
            mode="markers",
            name="Whole company",
            marker=dict(size=13, color="#a6a6a6", symbol="diamond"),
            hovertemplate="%{y}: %{x:.2f}",
        )
    fig.add_scatter(
        x=selected["score"],
        y=labels,
        mode="markers+text",
        name="Selection" if company is not None else "Average score",
        marker=dict(size=13, color="#257de0"),
        text=[f"{score:.2f}" for score in selected["score"]],
        textposition="top center",
        customdata=selected["answers"],
        hovertemplate="%{y}: %{x:.2f} from %{customdata:,} answers",
    )
    _layout(fig, 90 + 40 * len(selected), showlegend=company is not None)
    fig.add_vline(x=3, line_width=1, line_color="#8c8c8c", layer="below")
    fig.update_xaxes(range=[1, 5], dtick=1, title="Average answer (1 = disagree, 5 = agree)")
    fig.update_yaxes(autorange="reversed")
    return fig


def _attrition_chart(groups: pd.DataFrame, dimension: str, limit: float) -> go.Figure:
    fig = go.Figure()
    labels = [_label(dimension, value) for value in groups[dimension]]
    for column, (name, color) in LEAVERS.items():
        fig.add_bar(
            x=groups[_rate(column)],
            y=labels,
            orientation="h",
            name=name,
            marker_color=color,
            customdata=groups[[column, "headcount"]],
            hovertemplate="%{y}: %{customdata[0]:,} of %{customdata[1]:,} people (%{x:.1%})",
        )
    for label, total, people in zip(labels, groups["total_rate"], groups["headcount"]):
        fig.add_annotation(
            x=total,
            y=label,
            text=f"<b>{total:.1%}</b> of {people:,}",
            showarrow=False,
            xanchor="left",
        )
    _layout(fig, 90 + 38 * len(groups), barmode="stack", bargap=0.4)
    fig.update_xaxes(tickformat=".0%", range=[0, limit], nticks=5)
    fig.update_yaxes(autorange="reversed", type="category")
    return fig


@st.cache_data(ttl=60, show_spinner=False)
def _load(table: str) -> pd.DataFrame:
    """Every click reruns the whole app, so keep the tables for a minute."""
    return query_delta("SELECT * EXCLUDE (_gold_updated_at) FROM {t}", t=table)


def _pick(column, label: str, values: pd.Series, key: str, order: list[str] | None = None) -> str:
    known = set(values.dropna())
    options = [v for v in order or [] if v in known] + sorted(known - set(order or []))
    return column.selectbox(label, [ALL, *options], key=key)


def _hidden_note(hidden: pd.DataFrame, dimension: str) -> None:
    if not hidden.empty:
        names = ", ".join(sorted(_label(dimension, value) for value in hidden[dimension]))
        st.caption(
            f"Not shown: {names}. Groups of fewer than {MIN_GROUP} people are hidden, and one more "
            "group if their result could otherwise be calculated from the total."
        )


def _tiles(cells: pd.DataFrame, previous: pd.DataFrame) -> None:
    total = cells[["respondent_count", "headcount", *CATEGORIES, *LEAVERS]].sum().to_frame().T
    people, headcount = int(total["respondent_count"].iloc[0]), int(total["headcount"].iloc[0])
    delta = None
    if people >= MIN_GROUP and previous["respondent_count"].sum() >= MIN_GROUP:
        before = previous[["respondent_count", *CATEGORIES]].sum().to_frame().T
        change = round(enps(total).iloc[0] - enps(before).iloc[0], 1)
        # A plain minus: Streamlit reads the sign for the arrow.
        delta = f"{change:+.1f}" if change else "0.0"
    tiles = [*st.columns(3), *st.columns(3)]
    tiles[0].metric(
        "eNPS",
        _signed(enps(total).iloc[0]) if people >= MIN_GROUP else "–",
        delta,
        delta_color="off" if delta == "0.0" else "normal",
        help="% promoters − % detractors, from −100 to +100. Passives count as respondents. "
        "The small number is the change since the previous wave.",
    )
    tiles[1].metric(
        "Respondents",
        f"{people:,}" if people >= MIN_GROUP else f"< {MIN_GROUP}",
        help="Employees with a valid eNPS answer in this wave.",
    )
    tiles[2].metric(
        "Response rate",
        f"{people / headcount:.0%}" if people >= MIN_GROUP and headcount else "–",
        help="Respondents ÷ headcount.",
    )
    tiles[3].metric(
        "Headcount", f"{headcount:,}", help="Active employees on the first day of the wave."
    )
    so_far = "" if cells["attrition_window_complete"].all() else " so far"
    for tile, (column, (name, _)) in zip(tiles[4:], LEAVERS.items()):
        tile.metric(
            f"{name} attrition{so_far}",
            f"{total[column].iloc[0] / headcount:.1%}" if headcount >= MIN_GROUP else "–",
            help=f"{name} leavers within 90 days of the first survey day ÷ headcount.",
        )


def _enps_section(cells: pd.DataFrame, filtered: bool) -> None:
    st.markdown("#### eNPS by group")
    names = ["department", "work_mode"] + ([] if filtered else ["seniority_level"])
    dimension = st.radio(
        "Group by", names, format_func=DIMENSIONS.get, horizontal=True, key="hr_enps_by"
    )
    if filtered:
        st.caption("Seniority is only available without filters, to protect small groups.")
    shown, hidden = enps_by(cells, dimension)
    if shown.empty:
        st.info(f"No group has at least {MIN_GROUP} respondents for this selection.")
    else:
        st.plotly_chart(_enps_chart(shown, dimension), key="hr_enps_chart")
    _hidden_note(hidden, dimension)
    with st.expander("eNPS numbers"):
        st.dataframe(shown.round({"enps": 1}), hide_index=True)


def _driver_section(cells: pd.DataFrame, company: pd.DataFrame, filtered: bool) -> None:
    st.markdown("#### What drives the score (Q02–Q10)")
    scores = driver_scores(cells).sort_values(["score", "question"], ignore_index=True)
    st.caption("Lowest score first. The line marks the neutral answer (3).")
    visible = scores.dropna(subset="score")
    if visible.empty:
        st.info(f"Fewer than {MIN_GROUP} answers for this selection.")
    else:
        benchmark = driver_scores(company) if filtered else None
        st.plotly_chart(_driver_chart(visible, benchmark), key="hr_driver_chart")
    with st.expander("Driver numbers"):
        st.dataframe(visible.round({"score": 2}), hide_index=True)


def _attrition_section(wave: int, department: str, mode: str) -> None:
    st.markdown("#### Attrition within 90 days of the survey")
    if not tables_ready(ATTRITION):
        return
    cells = _select(_load(ATTRITION), wave, department, mode)
    if cells.empty:
        st.info("No employees match these filters.")
        return
    if cells["headcount"].sum() < MIN_GROUP:  # before any message that depends on the leavers
        st.info(f"Fewer than {MIN_GROUP} people in this selection.")
        return
    if not cells["attrition_window_complete"].all():
        end = pd.Timestamp(cells["attrition_window_end"].max()).date()
        st.warning(
            f"Not final yet: the 90 days end on {end}, and the loaded data does not reach that "
            "day. The rates can still go up."
        )
    if not cells[list(LEAVERS)].to_numpy().sum():
        st.info("Nobody in this selection has left in the days loaded so far.")
    dimensions = ["department", "work_mode"] + (["compa_ratio_bucket"] if mode == ALL else [])
    results = {d: attrition_by(cells, d) for d in dimensions}
    # One scale for the three charts, so that bars can be compared between them.
    limit = max([shown["total_rate"].max() for shown, _ in results.values() if len(shown)] + [0.05])
    for column, (dimension, (shown, hidden)) in zip(st.columns(len(results)), results.items()):
        with column:
            st.markdown(f"**{DIMENSIONS[dimension]}**")
            if not shown.empty:
                fig = _attrition_chart(shown, dimension, limit * 1.6)  # room for the labels
                st.plotly_chart(fig, key=f"hr_attrition_{dimension}")
            _hidden_note(hidden, dimension)
    st.caption(
        "Compa-ratio = hourly rate ÷ median rate of colleagues in the same department and "
        "seniority, on the first survey day. 1.00 is the median."
        if mode == ALL
        else "Compa-ratio is only available for all work modes, to protect small groups."
    )
    with st.expander("Attrition numbers"):
        for dimension, (shown, _) in results.items():
            st.dataframe(shown.round(4), hide_index=True, key=f"hr_attrition_table_{dimension}")


def _comments_section(wave: int, department: str, mode: str) -> None:
    st.markdown("#### What employees wrote")
    if not tables_ready(COMMENTS):
        return
    everything = _load(COMMENTS)
    everything = everything[everything["survey_wave"] == wave]
    columns = st.columns([2, 1, 1, 2])
    topic = columns[0].selectbox(
        "Topic", [ALL, *TOPICS], format_func=lambda q: TOPICS.get(q, q), key="hr_topic"
    )
    category = _pick(
        columns[1],
        "eNPS group",
        everything["enps_category"],
        "hr_category",
        ["Promoter", "Passive", "Detractor"],
    )
    seniority = _pick(
        columns[2],
        "Seniority",
        everything["seniority_level"],
        "hr_seniority",
        ORDER["seniority_level"],
    )
    search = columns[3].text_input("Search in the text", key="hr_search").strip()

    filters = {
        "department": department,
        "work_mode": mode,
        "question_id": topic,
        "enps_category": category,
        "seniority_level": seniority,
    }
    filters = {column: value for column, value in filters.items() if value != ALL}
    found = everything
    for column, value in filters.items():
        found = found[found[column] == value]
    if search:
        found = found[found["comment_text"].str.contains(search, case=False, regex=False)]

    note = f"{len(found):,} of {len(everything):,} comments in this wave."
    if unknown := unmatched(everything, filters):
        note += (
            f" {unknown:,} comments cannot be matched to these filters, because the group was too "
            "small to show or the eNPS answer was not valid."
        )
    st.caption(note)
    if found.empty:
        st.info("No comments match these filters.")
        return
    table = grouped_comments(found, everything)
    scale = table["question_id"].isin(TEN_POINT).map({True: 10, False: 5})
    table["score"] = [
        "–" if pd.isna(score) else f"{score:.1f} of {top}"
        for score, top in zip(table["score"], scale)
    ]
    table["question_id"] = table["question_id"].map(TOPICS).fillna(table["question_id"])
    st.dataframe(
        table[["times", "question_id", "comment_text", "score"]],
        hide_index=True,
        row_height=70,  # tall enough that Streamlit wraps long comments
        column_config={
            "times": st.column_config.NumberColumn("Written", format="%d ×", width="small"),
            "question_id": st.column_config.TextColumn("Topic", width="medium"),
            "comment_text": st.column_config.TextColumn("Comment", width="large"),
            "score": st.column_config.TextColumn(
                "Avg. score",
                width="small",
                help="Average of everyone who wrote this text in the wave, also when filters are "
                "set. Q02–Q10 go from 1 to 5, Q01 and the overall comment from 0 to 10. No score "
                f"for texts written fewer than {MIN_GROUP} times.",
            ),
        },
    )


def _select(cells: pd.DataFrame, wave: int, department: str, mode: str) -> pd.DataFrame:
    cells = cells[cells["survey_wave"] == wave]
    if department != ALL:
        cells = cells[cells["department"] == department]
    return cells if mode == ALL else cells[cells["work_mode"] == mode]


def render() -> None:
    st.subheader("HR, Attrition & eNPS Pulse")
    if not tables_ready(ANALYTICS):
        return
    everything = _load(ANALYTICS)
    if everything.empty:
        st.info("There are no survey results yet.")
        return

    windows = everything.groupby("survey_wave")[["wave_start", "wave_end"]].first()
    names = {
        wave: f"Wave {wave} ({str(row.wave_start)[:10]} to {str(row.wave_end)[:10]})"
        for wave, row in windows.iterrows()
    }
    columns = st.columns(3)
    wave = columns[0].selectbox(
        "Survey wave", sorted(names, reverse=True), format_func=names.get, key="hr_wave"
    )
    department = _pick(columns[1], "Department", everything["department"], "hr_department")
    mode = _pick(columns[2], "Work mode", everything["work_mode"], "hr_mode")

    cells = _select(everything, wave, department, mode)
    if cells.empty:
        st.info("No results match these filters.")
        return
    _tiles(cells, _select(everything, wave - 1, department, mode))
    company = everything[everything["survey_wave"] == wave]
    filtered = (department, mode) != (ALL, ALL)
    if filtered and company["respondent_count"].sum() >= MIN_GROUP:
        total = company[["respondent_count", *CATEGORIES]].sum().to_frame().T
        st.caption(f"Whole company: eNPS {_signed(enps(total).iloc[0])}.")
    _enps_section(cells, filtered)
    _driver_section(cells, company, filtered)
    _attrition_section(wave, department, mode)
    _comments_section(wave, department, mode)
