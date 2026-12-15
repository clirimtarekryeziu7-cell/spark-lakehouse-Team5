"""Exploratory look at the churn training data (owner: Hnin).

Reads only the training snapshot (wave 1 of `gold_employee_churn_features`), never the test
snapshot, so looking at the data cannot influence the test. Writes totals only, to
`<lakehouse>/ml/churn_model/eda/`:

- `overview.csv`: employees, leavers, survey response rate.
- `features.csv`: per model input, the share of missing values, the average for leavers and
  stayers, and the ROC-AUC of that input alone (0.5 = no signal, below 0.5 = lower values leave).
- `groups.csv`: leavers per department, seniority and work mode.
- `correlations.csv`: pairs of numeric inputs with |r| >= 0.5.

    uv run python -m ml.explore_churn_features --lakehouse-root lakehouse/full200
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import pandas as pd
from sklearn.metrics import roc_auc_score

from ml.train_churn_model import CATEGORICAL, LABEL, NUMERIC, TRAIN_TABLE, TRAIN_WAVE, prepare
from reporting.db import query_delta


def explore(train: pd.DataFrame) -> dict[str, pd.DataFrame]:
    rows = prepare(train)
    y = rows[LABEL]
    if y.isna().any():
        raise SystemExit("The training labels are not complete: the data ends too early.")
    leavers, stayers = rows[y == 1], rows[y == 0]
    overview = pd.DataFrame(
        {
            "employees": [len(rows)],
            "leavers": [int(y.sum())],
            "leaver_share": [y.mean()],
            "voluntary_leavers": [int((leavers["churn_type"] == "voluntary").sum())],
            "survey_response_share": [rows["responded_wave"].mean()],
        }
    )
    features = []
    for column in NUMERIC:
        known = rows[column].notna()
        features.append(
            {
                "feature": column,
                "missing_share": 1 - known.mean(),
                "mean_leavers": leavers[column].mean(),
                "mean_stayers": stayers[column].mean(),
                "auc_alone": roc_auc_score(y[known], rows.loc[known, column])
                if y[known].nunique() == 2
                else None,
            }
        )
    features = pd.DataFrame(features).sort_values(
        "auc_alone", key=lambda a: (a - 0.5).abs(), ascending=False, ignore_index=True
    )
    groups = pd.concat(
        [
            rows.groupby(column, dropna=False)[LABEL]
            .agg(employees="size", leavers="sum")
            .reset_index()
            .rename(columns={column: "value"})
            .assign(group=column)
            for column in CATEGORICAL
        ],
        ignore_index=True,
    )
    groups["leaver_share"] = groups["leavers"] / groups["employees"]
    corr = rows[NUMERIC].corr()
    pairs = [
        {"feature_a": a, "feature_b": b, "r": corr.loc[a, b]}
        for i, a in enumerate(NUMERIC)
        for b in NUMERIC[i + 1 :]
        if abs(corr.loc[a, b]) >= 0.5
    ]
    correlations = pd.DataFrame(pairs, columns=["feature_a", "feature_b", "r"])
    correlations = correlations.sort_values("r", key=abs, ascending=False, ignore_index=True)
    return {
        "overview": overview,
        "features": features,
        "groups": groups[["group", "value", "employees", "leavers", "leaver_share"]],
        "correlations": correlations,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Explore the churn training data.")
    parser.add_argument("--lakehouse-root", default=None, help="Local lakehouse folder.")
    args = parser.parse_args()
    if args.lakehouse_root:
        os.environ["LAKEHOUSE_ROOT"] = args.lakehouse_root
    train = query_delta("SELECT * FROM {t} WHERE snapshot_wave = ?", [TRAIN_WAVE], t=TRAIN_TABLE)
    if train is None:
        raise SystemExit(f"{TRAIN_TABLE} does not exist yet. Build it first (runbook section 8).")
    out = Path(os.getenv("LAKEHOUSE_ROOT", "./lakehouse")) / "ml" / "churn_model" / "eda"
    out.mkdir(parents=True, exist_ok=True)
    with pd.option_context("display.width", 200, "display.max_columns", None):
        for name, table in explore(train).items():
            table.to_csv(out / f"{name}.csv", index=False)
            print(f"\n{name}\n{table.round(3).to_string(index=False)}")
    print(f"\nWritten to {out}")


if __name__ == "__main__":
    main()
