"""Tests for dashboard view 2 on small hand-computable Gold tables (no Spark needed)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
import pandas as pd  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting.views import hr_enps  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")


def cell(dept, level, mode, wave, votes, head=0, left=(0, 0), q02=None):
    """`votes` = (promoters, passives, detractors); `q02` = (average, answers)."""
    promoters, passives, detractors = votes
    day = {1: "2026-01-09", 2: "2026-02-20"}[wave]
    avg, n = q02 or (float("nan"), 0)
    row = dict(
        department=dept,
        seniority_level=level,
        work_mode=mode,
        survey_wave=wave,
        wave_start=pd.Timestamp(day),
        wave_end=pd.Timestamp(day) + pd.Timedelta(days=7),
        respondent_count=sum(votes),
        promoter_count=promoters,
        passive_count=passives,
        detractor_count=detractors,
        headcount=head,
        voluntary_terminations=left[0],
        involuntary_terminations=left[1],
        attrition_window_complete=wave == 1,
    )
    for q in hr_enps.DRIVERS:
        row[f"avg_{q}"], row[f"n_{q}"] = (avg, n) if q == "q02" else (float("nan"), 0)
    return row


ANALYTICS = pd.DataFrame(
    [
        cell("Data", "Mid", "Remote", 1, (6, 2, 2), head=20, left=(2, 1), q02=(4.0, 10)),
        cell("Data", "Lead", "Onsite", 1, (0, 1, 2), head=10, q02=(1.0, 5)),
        cell("Sales", "Mid", "Remote", 1, (1, 2, 4), head=10, left=(1, 0), q02=(2.0, 5)),
        cell("Finance", "Mid", "Onsite", 1, (0, 0, 2), head=4),
        cell("Data", "Mid", "Remote", 2, (8, 2, 0), head=20),
    ]
)


def bucket(dept, mode, name, wave, head, left=(0, 0)):
    return dict(
        department=dept,
        work_mode=mode,
        compa_ratio_bucket=name,
        survey_wave=wave,
        headcount=head,
        voluntary_terminations=left[0],
        involuntary_terminations=left[1],
        attrition_window_end=pd.Timestamp("2026-04-08" if wave == 1 else "2026-05-20"),
        attrition_window_complete=wave == 1,
    )


ATTRITION = pd.DataFrame(
    [
        bucket("Data", "Remote", "above_1.10", 1, 10),
        bucket("Data", "Remote", "below_0.90", 1, 10, (2, 1)),
        bucket("Data", "Onsite", "0.90-1.10", 1, 10),
        bucket("Sales", "Remote", "0.90-1.10", 1, 10, (1, 0)),
        bucket("Finance", "Onsite", "0.90-1.10", 1, 4),
        bucket("Data", "Remote", "0.90-1.10", 2, 20),
    ]
)

COMMENTS = pd.DataFrame(
    [
        (1, "Data", "Mid", "Remote", "Q02", 4, "Promoter", "Great (balance)"),
        (1, "Data", "Mid", "Remote", "Q02", 2, "Detractor", "Great (balance)"),
        (1, "Data", None, None, "Q03", 1, "Detractor", "Pay is low"),
        (1, "Sales", None, None, "Q04", 3, None, "Other team"),
        (1, None, None, None, "OVERALL", None, None, "Only me"),
        (2, "Data", "Mid", "Remote", "Q02", 5, "Promoter", "Later wave"),
    ],
    columns=[
        "survey_wave",
        "department",
        "seniority_level",
        "work_mode",
        "question_id",
        "numeric_score",
        "enps_category",
        "comment_text",
    ],
)
TABLES = {
    hr_enps.ANALYTICS: ANALYTICS,
    hr_enps.ATTRITION: ATTRITION,
    hr_enps.COMMENTS: COMMENTS,
}
WAVE_1 = ANALYTICS[ANALYTICS["survey_wave"] == 1]


def test_enps_is_rolled_up_from_counts() -> None:
    shown, hidden = hr_enps.enps_by(WAVE_1, "work_mode")
    # Remote: 7 promoters, 6 detractors of 17. Onsite: 0 and 4 of 5.
    assert shown["work_mode"].tolist() == ["Onsite", "Remote"]
    assert shown["enps"].round(2).tolist() == [-80.0, 5.88]
    assert hidden.empty


def test_small_groups_are_hidden_also_from_subtraction() -> None:
    # Finance has 2 respondents. Alone it could be calculated as total minus the others, so the
    # next smallest department goes too.
    shown, hidden = hr_enps.enps_by(WAVE_1, "department")
    assert shown["department"].tolist() == ["Data"]
    assert set(hidden["department"]) == {"Finance", "Sales"}
    # Two small groups with 5 people together cannot be told apart, so nothing else is hidden.
    groups = pd.DataFrame({"g": list("abc"), "n": [2, 3, 9]})
    shown, hidden = hr_enps.protect(groups, "n")
    assert (shown["g"].tolist(), hidden["g"].tolist()) == (["c"], ["a", "b"])
    # Nobody answered: there is nothing to hide, and nothing to show.
    shown, hidden = hr_enps.protect(pd.DataFrame({"g": list("ab"), "n": [0, 9]}), "n")
    assert (shown["g"].tolist(), len(hidden)) == (["b"], 0)


def test_driver_average_is_weighted_by_answers() -> None:
    scores = hr_enps.driver_scores(WAVE_1).set_index("question")
    assert scores.loc["Q02", ["score", "answers"]].tolist() == [2.75, 20]  # (40 + 5 + 10) / 20
    assert pd.isna(scores.loc["Q03", "score"])
    one_small = WAVE_1.assign(n_q02=1)
    assert hr_enps.driver_scores(one_small)["score"].isna().all()  # 4 answers


def test_attrition_rates_and_bucket_order() -> None:
    cells = ATTRITION[ATTRITION["survey_wave"] == 1]
    shown, hidden = hr_enps.attrition_by(cells, "compa_ratio_bucket")
    assert shown["compa_ratio_bucket"].tolist() == ["below_0.90", "0.90-1.10", "above_1.10"]
    assert shown["voluntary_rate"].round(4).tolist() == [0.2, 0.0417, 0.0]
    assert shown["total_rate"].round(4).tolist() == [0.3, 0.0417, 0.0]
    assert hidden.empty


def test_identical_comments_are_counted() -> None:
    wave = COMMENTS[COMMENTS["survey_wave"] == 1]
    table = hr_enps.grouped_comments(wave, wave)
    assert len(table) == 4
    assert table.loc[0, "times"] == 2
    assert table["score"].isna().all()  # written fewer than 5 times
    often = pd.concat([COMMENTS.iloc[:2]] * 3)
    table = hr_enps.grouped_comments(often, often)
    assert table[["times", "score"]].values.tolist() == [[6, 3.0]]
    # A filter changes the count, not the score: 6 x 3.0 minus 5 x 2.8 would give the last one.
    table = hr_enps.grouped_comments(often.iloc[1:], often)
    assert table[["times", "score"]].values.tolist() == [[5, 3.0]]


def test_attrition_hides_small_groups() -> None:
    cells = ATTRITION[ATTRITION["survey_wave"] == 1]
    shown, hidden = hr_enps.attrition_by(cells, "department")
    # Finance has 4 people, so the next smallest department is hidden too.
    assert (shown["department"].tolist(), shown["headcount"].tolist()) == (["Data"], [30])
    assert set(hidden["department"]) == {"Finance", "Sales"}


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    return _open(tmp_path, monkeypatch, TABLES)


def _open(root: Path, monkeypatch: pytest.MonkeyPatch, tables: dict) -> AppTest:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(root))
    hr_enps._load.clear()
    monkeypatch.setattr(hr_enps, "tables_ready", lambda *paths: True)
    monkeypatch.setattr(hr_enps, "query_delta", lambda sql, t: tables[t].copy())
    return AppTest.from_file(APP, default_timeout=60).run()


def _tiles(app: AppTest) -> dict[str, str]:
    assert not app.exception and not app.error
    return {m.label: m.value for m in app.tabs[2].metric}


def _texts(app: AppTest, kind: str) -> str:
    return " ".join(e.value for e in getattr(app.tabs[2], kind))


def test_latest_wave_is_shown_first_with_the_change(app: AppTest) -> None:
    assert _tiles(app) == {
        "eNPS": "+80.0",
        "Respondents": "10",
        "Response rate": "50%",
        "Headcount": "20",
        "Voluntary attrition so far": "0.0%",
        "Involuntary attrition so far": "0.0%",
    }
    # Wave 1: 7 promoters, 10 detractors of 22 = -13.6.
    assert app.tabs[2].metric[0].delta == "+93.6"
    assert "the 90 days end on 2026-05-20" in _texts(app, "warning")
    assert "Nobody in this selection has left" in _texts(app, "info")
    # The groups are still shown, with their headcount.
    assert _table(app, "compa_ratio_bucket")["headcount"].tolist() == [20]
    assert "Whole company" not in _texts(app, "caption")  # it is the whole company


def test_filters(app: AppTest) -> None:
    app.selectbox(key="hr_wave").set_value(1).run()
    tiles = _tiles(app)
    assert (tiles["eNPS"], tiles["Respondents"]) == ("−13.6", "22")
    assert (tiles["Voluntary attrition"], tiles["Involuntary attrition"]) == ("6.8%", "2.3%")
    assert not app.tabs[2].metric[0].delta  # no wave before it
    assert not app.tabs[2].warning

    app.selectbox(key="hr_department").set_value("Data")
    app.selectbox(key="hr_mode").set_value("Remote").run()
    assert (_tiles(app)["eNPS"], _tiles(app)["Headcount"]) == ("+40.0", "20")
    assert "Whole company: eNPS −13.6." in _texts(app, "caption")
    assert "2 of 5 comments" in _texts(app, "caption")
    # The Sales comment has no work mode, but cannot be from Data.
    assert "2 comments cannot be matched" in _texts(app, "caption")


def test_a_small_selection_shows_no_score(app: AppTest) -> None:
    app.selectbox(key="hr_wave").set_value(1)
    app.selectbox(key="hr_department").set_value("Finance").run()
    tiles = _tiles(app)
    assert (tiles["eNPS"], tiles["Respondents"], tiles["Voluntary attrition"]) == ("–", "< 5", "–")
    assert tiles["Response rate"] == "–"  # with the headcount it would give the number of people
    assert "No group has at least 5 respondents" in _texts(app, "info")
    # Neither message may depend on whether one of the 4 people left.
    assert "Fewer than 5 people in this selection." in _texts(app, "info")
    assert "has left" not in _texts(app, "info")


def _table(app: AppTest, column: str) -> pd.DataFrame | None:
    """The table of the view that is grouped by `column`, if there is one."""
    tables = [t.value for t in app.tabs[2].dataframe if column in t.value.columns]
    return tables[0] if tables else None


def test_filters_do_not_reveal_a_hidden_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Finance, Mid, Onsite: 4 detractors. Too small to show, but all work modes minus Hybrid minus
    # Remote would give them, so the page must not offer those three results. Same for pay groups.
    modes = {"Hybrid": (4, 3, 3), "Remote": (2, 2, 2), "Onsite": (0, 0, 4)}
    analytics = [
        cell("Finance", level, mode, 1, votes, head=sum(votes))
        for mode, mid in modes.items()
        for level, votes in {"Mid": mid, "Senior": (5, 5, 5)}.items()
    ]
    attrition = [
        bucket("Finance", mode, name, 1, head, (1, 0))
        for mode, votes in modes.items()
        for name, head in {"above_1.10": sum(votes), "below_0.90": 15}.items()
    ]
    tables = {hr_enps.ANALYTICS: analytics, hr_enps.ATTRITION: attrition}
    tables = {path: pd.DataFrame(rows) for path, rows in tables.items()}
    app = _open(tmp_path, monkeypatch, {**TABLES, **tables})

    app.radio(key="hr_enps_by").set_value("seniority_level").run()
    assert _table(app, "seniority_level")["respondent_count"].tolist() == [20, 45]
    assert _table(app, "compa_ratio_bucket")["headcount"].tolist() == [45, 20]
    for department in ("All", "Finance"):
        for mode in ("All", *modes):
            app.selectbox(key="hr_department").set_value(department)
            app.selectbox(key="hr_mode").set_value(mode).run()
            _tiles(app)  # no error, although the chosen group is gone
            filtered = (department, mode) != ("All", "All")
            assert ("Seniority" in app.radio(key="hr_enps_by").options) == (not filtered)
            assert not filtered or _table(app, "seniority_level") is None
            assert (_table(app, "compa_ratio_bucket") is None) == (mode != "All")


def _all_tables(app: AppTest) -> str:
    return " ".join(table.value.to_string() for table in app.tabs[2].dataframe)


def test_hidden_groups_are_named_but_not_in_any_table(app: AppTest) -> None:
    app.selectbox(key="hr_wave").set_value(1).run()
    assert _texts(app, "caption").count("Not shown: Finance, Sales.") == 2  # eNPS and attrition
    assert "total_rate" in _all_tables(app)  # the attrition tables are drawn
    assert "Finance" not in _all_tables(app) and "Sales" not in _all_tables(app)


def test_drivers_are_compared_with_the_whole_company(
    app: AppTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    charts = []
    real = hr_enps._driver_chart
    monkeypatch.setattr(hr_enps, "_driver_chart", lambda *a: charts.append(a) or real(*a))
    app.selectbox(key="hr_wave").set_value(1).run()
    assert charts[-1][1] is None  # nothing selected, so no comparison
    app.selectbox(key="hr_department").set_value("Data").run()
    selected, company = (df.set_index("question").loc["Q02", "score"] for df in charts[-1])
    assert (selected, company) == (3.0, 2.75)  # (40 + 5) / 15 and (40 + 5 + 10) / 20


def _two_waves(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *cells: dict) -> AppTest:
    return _open(tmp_path, monkeypatch, {**TABLES, hr_enps.ANALYTICS: pd.DataFrame(cells)})


def test_change_since_the_previous_wave(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = _two_waves(
        tmp_path,
        monkeypatch,
        cell("Data", "Mid", "Remote", 1, (5, 0, 5), head=10),
        cell("Sales", "Mid", "Remote", 1, (0, 0, 10), head=10),
        cell("Finance", "Mid", "Remote", 1, (0, 0, 4), head=10),
        cell("Data", "Mid", "Remote", 2, (6, 0, 4), head=10),
        cell("Sales", "Mid", "Remote", 2, (0, 0, 10), head=10),
        cell("Finance", "Mid", "Remote", 2, (10, 0, 0), head=10),
    )

    def delta(department: str) -> str:
        app.selectbox(key="hr_department").set_value(department).run()
        _tiles(app)
        return app.tabs[2].metric[0].delta

    assert delta("Data") == "+20.0"  # only its own earlier result counts
    assert delta("Sales") == "0.0"
    assert not delta("Finance")  # 4 respondents before: a change would reveal their score


def test_comment_filters(app: AppTest) -> None:
    app.selectbox(key="hr_wave").set_value(1)
    app.text_input(key="hr_search").set_value("(BAL").run()  # plain text, not a regex
    assert "2 of 5 comments" in _texts(app, "caption")
    assert app.tabs[2].dataframe[-1].value["times"].tolist() == [2]
    app.selectbox(key="hr_category").set_value("Promoter").run()
    assert "1 of 5 comments" in _texts(app, "caption")
    assert app.tabs[2].dataframe[-1].value["score"].tolist() == ["–"]  # written once
    app.selectbox(key="hr_topic").set_value("Q03").run()
    assert "No comments match these filters." in _texts(app, "info")
    assert not app.error


def test_an_empty_table_is_not_an_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = _open(tmp_path, monkeypatch, {k: v.iloc[:0] for k, v in TABLES.items()})
    assert _tiles(app) == {}
    assert "There are no survey results yet." in _texts(app, "info")


def test_comment_scores_keep_their_own_scale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [(1, "Data", "Mid", "Remote", "OVERALL", 9, "Promoter", "Good place")] * 5
    rows += [(1, "Data", "Mid", "Remote", "Q02", 4, "Promoter", "Good balance")] * 6
    comments = pd.DataFrame(rows, columns=COMMENTS.columns)
    app = _open(tmp_path, monkeypatch, {**TABLES, hr_enps.COMMENTS: comments})
    app.selectbox(key="hr_wave").set_value(1).run()
    assert not app.error
    table = app.tabs[2].dataframe[-1].value.set_index("comment_text")
    assert table["score"].to_dict() == {"Good balance": "4.0 of 5", "Good place": "9.0 of 10"}
