"""Bonus: train and test churn models on the Gold feature table (owner: Hnin).

- **Training data:** `gold_employee_churn_features`, survey wave 1 (cut-off 2026-01-17).
- **Test data:** a later snapshot from `gold_employee_churn_features_eval` (default cut-off
  2026-04-21). It starts after the last training label is known, so this is an out-of-time test.
- **Models:** logistic regression (linear), random forest and gradient boosting (non-linear), all
  with fixed settings and compared on the test. Isolation Forest is an extra comparison: it never
  sees a label and only scores how unusual an employee is.
- **No random cross-validation and no tuning:** churn is a question of time, so models are only
  compared out-of-time. A time-based validation period would have to end before the test starts on
  2026-04-21, and only about 40 employees leave before then (the first on 2026-02-24): too few to
  tune or choose a model on. So nothing is chosen; all four results are reported.
- **Feature importance:** how much the test ROC-AUC drops when one feature is shuffled.

Only totals are written, to `<lakehouse>/ml/churn_model/test_cutoff=<date>/` (`metrics.csv`,
`feature_importance.csv`): the features contain survey answers, so no score per employee is stored.

    uv run python -m ml.train_churn_model --lakehouse-root lakehouse/full200
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import numpy as np
import pandas as pd
import sklearn
from sklearn.compose import make_column_transformer
from sklearn.ensemble import GradientBoostingClassifier, IsolationForest, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from reporting.db import query_delta

TRAIN_TABLE = "gold/gold_employee_churn_features"
TEST_TABLE = "gold/gold_employee_churn_features_eval"
TRAIN_WAVE = 1
LABEL = "churned_within_quarter"
SEED = 42
MIN_LEAVERS = 10  # below this a ROC-AUC says almost nothing

# Not used: `emp_id` and `manager_id` (names, not properties), `hourly_rate_eur` (already in
# `compa_ratio`), and the counts `days_worked`, `total_hours` and `weekend_days_worked`: they grow
# with the length of the snapshot's history, so they are not comparable between two cut-offs.
NUMERIC = [
    "distance_km",
    "compa_ratio",
    "tenure_years",
    "months_since_promotion",
    "avg_daily_hours",
    "weekend_share",  # weekend days worked / days worked
    "responded_wave",
    "enps_score",
    *[f"q{i:02d}_score" for i in range(2, 11)],
]
CATEGORICAL = ["department", "seniority_level", "work_mode"]
FEATURES = NUMERIC + CATEGORICAL


def models() -> dict[str, Pipeline]:
    """The four models. Missing survey answers get the median of the training data."""
    classifiers = {
        "logistic_regression": LogisticRegression(C=0.1, max_iter=2000),
        "random_forest": RandomForestClassifier(300, min_samples_leaf=10, random_state=SEED),
        "gradient_boosting": GradientBoostingClassifier(
            n_estimators=100, learning_rate=0.05, max_depth=2, subsample=0.8, random_state=SEED
        ),
        # Unsupervised: learns what a usual employee looks like, never who left.
        "isolation_forest": IsolationForest(n_estimators=300, random_state=SEED),
    }
    return {
        name: make_pipeline(
            make_column_transformer(
                (
                    make_pipeline(
                        SimpleImputer(strategy="median", keep_empty_features=True), StandardScaler()
                    ),
                    NUMERIC,
                ),
                (OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
            ),
            classifier,
        )
        for name, classifier in classifiers.items()
    }


def prepare(rows: pd.DataFrame) -> pd.DataFrame:
    """Model columns of a snapshot, in a fixed order so that every run gives the same result."""
    rows = rows.sort_values("emp_id", ignore_index=True)
    days = rows["days_worked"].where(rows["days_worked"] > 0)
    out = rows.assign(weekend_share=rows["weekend_days_worked"] / days)
    out[NUMERIC] = out[NUMERIC].astype("float64")
    return out


def check_snapshots(train: pd.DataFrame, test: pd.DataFrame) -> None:
    """Stop if a label is not known yet, or if the test overlaps the training period."""
    for name, rows in (("training", train), ("test", test)):
        if rows.empty:
            raise SystemExit(
                f"The {name} snapshot has no rows. Build it first (runbook section 8)."
            )
        if rows[LABEL].isna().any():
            raise SystemExit(f"The {name} labels are not complete: the data ends too early.")
        if rows[LABEL].sum() < MIN_LEAVERS:
            raise SystemExit(f"The {name} snapshot has fewer than {MIN_LEAVERS} leavers.")
    known, cutoff = train["label_horizon_end"].max(), test["cutoff_date"].min()
    if pd.Timestamp(cutoff) <= pd.Timestamp(known):
        raise SystemExit(f"Not out-of-time: test starts {cutoff}, training labels end {known}.")


def risk(model: Pipeline, rows: pd.DataFrame) -> np.ndarray:
    """Higher = more likely to leave. For Isolation Forest: how unusual the employee is."""
    if hasattr(model[-1], "predict_proba"):
        return model.predict_proba(rows)[:, 1]
    return -model.score_samples(rows)


def test_auc(model: Pipeline, rows: pd.DataFrame, labels: np.ndarray) -> float:
    return roc_auc_score(labels, risk(model, rows))


def auc_interval(labels: np.ndarray, scores: np.ndarray, rounds: int = 2000) -> tuple[float, float]:
    """95% bootstrap interval of the ROC-AUC, drawn within leavers and stayers."""
    rng = np.random.default_rng(SEED)
    leavers, stayers = scores[labels == 1], scores[labels == 0]
    # ROC-AUC = share of (leaver, stayer) pairs in which the leaver has the higher score.
    wins = np.sign(leavers[:, None] - stayers[None, :]) / 2 + 0.5
    # How often each person is drawn, one row per round.
    drawn = [rng.multinomial(n, [1 / n] * n, size=rounds) / n for n in wins.shape]
    values = ((drawn[0] @ wins) * drawn[1]).sum(axis=1)
    low, high = np.percentile(values, [2.5, 97.5])
    return float(low), float(high)


def evaluate(
    train: pd.DataFrame, test: pd.DataFrame, shuffles: int = 20
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(metrics per model, importance per model and feature)."""
    check_snapshots(train, test)
    train, test = prepare(train), prepare(test)
    y_train, y_test = (rows[LABEL].to_numpy(dtype=int) for rows in (train, test))

    metrics, importances = [], []
    for name, model in models().items():
        model.fit(train[FEATURES], y_train)  # Isolation Forest ignores the labels
        scores = risk(model, test[FEATURES])
        low, high = auc_interval(y_test, scores)
        top = np.argsort(-scores, kind="stable")[: max(1, len(scores) // 10)]
        metrics.append(
            {
                "model": name,
                "uses_labels": name != "isolation_forest",
                "test_roc_auc": roc_auc_score(y_test, scores),
                "test_roc_auc_low": low,
                "test_roc_auc_high": high,
                "test_average_precision": average_precision_score(y_test, scores),
                # Of all leavers, the share among the 10% highest scores (recall).
                "share_of_leavers_in_top_10_percent": y_test[top].sum() / y_test.sum(),
                # Of the 10% highest scores, the share that left (precision).
                "leaver_rate_in_top_10_percent": y_test[top].mean(),
            }
        )
        drop = permutation_importance(
            model, test[FEATURES], y_test, scoring=test_auc, n_repeats=shuffles, random_state=SEED
        )
        importance = pd.DataFrame(
            {
                "model": name,
                "feature": FEATURES,
                "auc_drop": drop.importances_mean,
                "auc_drop_sd": drop.importances_std,
            }
        ).sort_values("auc_drop", ascending=False, ignore_index=True)
        importance.insert(1, "rank", importance.index + 1)
        if name == "logistic_regression":  # > 0: higher values mean more leavers
            weights = dict(zip(NUMERIC, model[-1].coef_[0]))
            importance["coefficient"] = importance["feature"].map(weights)
        importances.append(importance)

    result = pd.DataFrame(metrics)
    for name, rows, labels in (("train", train, y_train), ("test", test, y_test)):
        result[f"{name}_cutoff"] = str(rows["cutoff_date"].iloc[0])[:10]
        result[f"{name}_label_end"] = str(rows["label_horizon_end"].iloc[0])[:10]
        result[f"{name}_employees"], result[f"{name}_leavers"] = len(labels), labels.sum()
    result["scikit_learn"] = sklearn.__version__  # other versions may give slightly other numbers
    return result, pd.concat(importances, ignore_index=True)


def load_snapshots(test_cutoff: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    train = query_delta("SELECT * FROM {t} WHERE snapshot_wave = ?", [TRAIN_WAVE], t=TRAIN_TABLE)
    test = query_delta(
        "SELECT * FROM {t} WHERE cutoff_date = CAST(? AS DATE)", [test_cutoff], t=TEST_TABLE
    )
    for rows, table in ((train, TRAIN_TABLE), (test, TEST_TABLE)):
        if rows is None:
            raise SystemExit(f"{table} does not exist yet. Build it first (runbook section 8).")
    return train, test


def main() -> None:
    parser = argparse.ArgumentParser(description="Train and test the churn models.")
    parser.add_argument("--lakehouse-root", default=None, help="Local lakehouse folder.")
    parser.add_argument("--test-cutoff", default="2026-04-21", help="Cut-off of the test snapshot.")
    args = parser.parse_args()
    if args.lakehouse_root:
        os.environ["LAKEHOUSE_ROOT"] = args.lakehouse_root
    root = Path(os.getenv("LAKEHOUSE_ROOT", "./lakehouse"))

    metrics, importance = evaluate(*load_snapshots(args.test_cutoff))
    out = root / "ml" / "churn_model" / f"test_cutoff={args.test_cutoff}"
    out.mkdir(parents=True, exist_ok=True)
    metrics.to_csv(out / "metrics.csv", index=False)
    importance.to_csv(out / "feature_importance.csv", index=False)

    with pd.option_context("display.width", 200, "display.max_columns", None):
        print(metrics.round(3).T.to_string(header=False))
        for name in metrics["model"]:
            print(f"\nTop features of {name}:")
            top = importance[importance["model"] == name].head(
                10 if name == "logistic_regression" else 5
            )
            print(top.dropna(axis=1, how="all").round(4).to_string(index=False))
    print(f"\nWritten to {out}")


if __name__ == "__main__":
    main()
