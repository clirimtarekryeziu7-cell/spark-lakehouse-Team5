"""Tests for the churn model script, on made-up employees (no course data)."""

from __future__ import annotations

from datetime import date

import pytest

pytest.importorskip("sklearn")  # not in the Spark image

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from ml import train_churn_model as churn  # noqa: E402

FAST = {"shuffles": 2}


def snapshot(cutoff: str, label_end: str, seed: int, n: int = 300) -> pd.DataFrame:
    """Employees whose risk depends only on the time since promotion; the rest is noise."""
    rng = np.random.default_rng(seed)
    months = rng.uniform(0, 60, n)
    rows = pd.DataFrame(
        {
            "emp_id": [f"E{i:04d}" for i in range(n)],
            "cutoff_date": date.fromisoformat(cutoff),
            "label_horizon_end": date.fromisoformat(label_end),
            "months_since_promotion": months,
            "distance_km": rng.uniform(1, 40, n),
            "compa_ratio": rng.normal(1, 0.1, n),
            "tenure_years": rng.uniform(0, 10, n),
            "avg_daily_hours": rng.normal(8, 0.5, n),
            "days_worked": rng.integers(0, 12, n),  # 0: no timesheets
            "weekend_days_worked": 0,
            "responded_wave": rng.random(n) < 0.8,
            "department": rng.choice(["Data", "Sales"], n),
            "seniority_level": rng.choice(["Mid", "Senior"], n),
            "work_mode": rng.choice(["Remote", "Onsite"], n),
            "churned_within_quarter": (months + rng.normal(0, 8, n) > 50).astype(int),
        }
    )
    for column in ["enps_score", *[f"q{i:02d}_score" for i in range(2, 11)]]:
        rows[column] = np.where(rows["responded_wave"], rng.integers(1, 6, n), np.nan)
    return rows


@pytest.fixture(scope="module")
def train() -> pd.DataFrame:
    return snapshot("2026-01-17", "2026-04-16", seed=1)


@pytest.fixture(scope="module")
def test() -> pd.DataFrame:
    return snapshot("2026-04-21", "2026-07-19", seed=2)


@pytest.fixture(scope="module")
def result(train, test):
    return churn.evaluate(train, test, **FAST)


def test_the_three_supervised_models_find_the_real_signal(result) -> None:
    metrics, importance = result
    assert list(metrics["model"]) == [
        "logistic_regression",
        "random_forest",
        "gradient_boosting",
        "isolation_forest",
    ]
    assert list(metrics["uses_labels"]) == [True, True, True, False]
    supervised = metrics[metrics["uses_labels"]]
    assert (supervised["test_roc_auc"] > 0.85).all()
    assert (metrics["test_roc_auc_low"] <= metrics["test_roc_auc"]).all()
    assert (metrics["test_roc_auc"] <= metrics["test_roc_auc_high"]).all()
    top = importance[importance["model"] != "isolation_forest"]
    assert set(top.loc[top["rank"] == 1, "feature"]) == {"months_since_promotion"}
    weights = importance[importance["model"] == "logistic_regression"].set_index("feature")
    assert weights.loc["months_since_promotion", "coefficient"] > 0  # waiting longer, more risk


def test_auc_interval_matches_drawing_people_one_by_one() -> None:
    rng = np.random.default_rng(5)
    labels = np.repeat([0, 1], [200, 30])
    scores = np.round(rng.normal(labels, 1.2), 1)  # with ties
    low, high = churn.auc_interval(labels, scores)
    values = []
    for _ in range(1000):
        people = [rng.choice(np.flatnonzero(labels == v), n) for v, n in ((0, 200), (1, 30))]
        drawn = np.concatenate(people)
        values.append(churn.roc_auc_score(labels[drawn], scores[drawn]))
    assert (low, high) == pytest.approx(np.percentile(values, [2.5, 97.5]), abs=0.02)


def test_output_has_no_employees(result) -> None:
    for table in result:
        assert "emp_id" not in table.columns
        assert not table.astype(str).apply(lambda c: c.str.match(r"E\d{4}$")).any().any()


def test_models_learn_only_from_the_training_snapshot(train, test, result) -> None:
    """Flipping every test label must mirror each test ROC-AUC: the models never saw them."""
    flipped = test.assign(churned_within_quarter=1 - test["churned_within_quarter"])
    metrics, _ = churn.evaluate(train, flipped, **FAST)
    sums = metrics["test_roc_auc"] + result[0]["test_roc_auc"]
    assert sums.round(9).eq(1).all()


def test_isolation_forest_ignores_the_training_labels(train, test, result) -> None:
    flipped = train.assign(churned_within_quarter=1 - train["churned_within_quarter"])
    metrics, _ = churn.evaluate(flipped, test, **FAST)
    forest = metrics["model"] == "isolation_forest"
    assert (
        metrics.loc[forest, "test_roc_auc"].item() == result[0].loc[forest, "test_roc_auc"].item()
    )


def test_an_empty_feature_does_not_shift_the_coefficients(train, test) -> None:
    empty = [rows.assign(compa_ratio=np.nan) for rows in (train, test)]
    _, importance = churn.evaluate(*empty, **FAST)
    weights = importance[importance["model"] == "logistic_regression"].set_index("feature")
    assert weights["coefficient"].abs().idxmax() == "months_since_promotion"
    assert weights.loc["compa_ratio", "coefficient"] == 0


def test_row_order_does_not_matter(train, test, result) -> None:
    shuffled = churn.evaluate(train.sample(frac=1, random_state=3), test, **FAST)
    for before, after in zip(result, shuffled):
        pd.testing.assert_frame_equal(before, after)


def test_stops_when_the_comparison_would_be_wrong(train, test) -> None:
    unknown = test.assign(
        churned_within_quarter=test["churned_within_quarter"].where(test.index > 5)
    )
    with pytest.raises(SystemExit, match="test labels are not complete"):
        churn.evaluate(train, unknown)
    with pytest.raises(SystemExit, match="Not out-of-time"):
        churn.evaluate(train, test.assign(cutoff_date=date(2026, 4, 16)))
    with pytest.raises(SystemExit, match="test snapshot has no rows"):
        churn.evaluate(train, test.iloc[:0])
    with pytest.raises(SystemExit, match="fewer than 10 leavers"):
        churn.evaluate(train.assign(churned_within_quarter=0), test)


def test_missing_table_is_explained(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    with pytest.raises(SystemExit, match="does not exist yet"):
        churn.load_snapshots("2026-04-21")


def test_exploration_uses_totals_only(train) -> None:
    from ml.explore_churn_features import explore

    tables = explore(train.assign(churn_type="voluntary"))
    overview = tables["overview"].iloc[0]
    assert overview["leavers"] == train["churned_within_quarter"].sum()
    top = tables["features"].iloc[0]
    assert top["feature"] == "months_since_promotion" and top["auc_alone"] > 0.8
    assert tables["groups"]["employees"].sum() == 3 * len(train)  # three groupings
    for table in tables.values():
        assert "emp_id" not in table.columns
