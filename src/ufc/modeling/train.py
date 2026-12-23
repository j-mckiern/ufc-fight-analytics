"""Model training: pick a candidate, score it honestly, archive the old bundle.

The holdout never influences the choice. Candidates are compared by log loss on
walk-forward folds that all end before the holdout starts; the holdout is then
scored once for reporting. Every saved model is a SymmetricClassifier, so
prediction never has to know which estimator won or how to scale inputs.
"""

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from ufc import config
from ufc.features.build import TrainingData
from ufc.features.transform import PrepParams
from ufc.modeling.evaluate import calibration_table, score, walk_forward_windows
from ufc.modeling.symmetric import SymmetricClassifier

# Used when there is too little data for a single walk-forward fold.
DEFAULT_MODEL = "logistic_regression"


def candidate_models(seed: int = config.SEED) -> dict[str, SymmetricClassifier]:
    estimators = {
        "logistic_regression": Pipeline([
            ("scaler", StandardScaler()),
            ("model", LogisticRegression(max_iter=1000)),
        ]),
        "random_forest": RandomForestClassifier(
            n_estimators=300, min_samples_leaf=20, n_jobs=4, random_state=seed
        ),
        "gradient_boosting": HistGradientBoostingClassifier(
            max_iter=150, learning_rate=0.03, max_leaf_nodes=8,
            min_samples_leaf=40, random_state=seed,
        ),
    }
    return {name: SymmetricClassifier(est) for name, est in estimators.items()}


def archive_current(
    current_dir: Path | None = None, archive_dir: Path | None = None
) -> Path | None:
    """Move the current model bundle into the archive. Returns the new path."""
    current_dir = current_dir if current_dir is not None else config.CURRENT_MODEL_DIR
    archive_dir = archive_dir if archive_dir is not None else config.ARCHIVE_MODEL_DIR
    if not (current_dir / "model.joblib").exists():
        return None

    trained_at = "unknown"
    meta_path = current_dir / "metadata.json"
    if meta_path.exists():
        with open(meta_path) as f:
            trained_at = json.load(f).get("trained_at", "unknown")

    dest = archive_dir / trained_at.replace(":", "-")
    archive_dir.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir()
    for item in list(current_dir.iterdir()):
        shutil.move(str(item), dest / item.name)
    return dest


def _predict_fold(
    name: str, frame: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp, seed: int
) -> np.ndarray:
    """Win probabilities for one window from a model that saw only earlier fights."""
    past = frame[frame["event_date"] < start]
    window = frame[(frame["event_date"] >= start) & (frame["event_date"] < end)]
    params = PrepParams.fit(past, cutoff=str(start.date()), seed=seed)
    model = candidate_models(seed)[name].fit(params.transform(past), past["target"])
    return model.predict_proba(params.transform(window))[:, 1]


def walk_forward(
    frame: pd.DataFrame,
    end: str | pd.Timestamp,
    seed: int = config.SEED,
    folds: int = config.WALK_FORWARD_FOLDS,
    min_train: int = config.WALK_FORWARD_MIN_TRAIN,
) -> dict:
    """Score every candidate on successive one-year windows before `end`.

    Imputation values are refitted for each window. Returns {"folds": [...],
    "pooled": {candidate: metrics}}; both are empty when there is too little data.
    """
    windows = walk_forward_windows(frame["event_date"], end, folds, min_train)
    if not windows:
        return {"folds": [], "pooled": {}}
    names = list(candidate_models(seed))
    probs = joblib.Parallel(n_jobs=min(4, os.cpu_count() or 1))(
        joblib.delayed(_predict_fold)(name, frame, lo, hi, seed)
        for name in names
        for lo, hi in windows
    )
    by_model = {
        name: probs[i * len(windows):(i + 1) * len(windows)]
        for i, name in enumerate(names)
    }
    dates = frame["event_date"]
    targets = [
        frame.loc[(dates >= lo) & (dates < hi), "target"].to_numpy() for lo, hi in windows
    ]
    return {
        "folds": [
            {
                "start": str(lo.date()),
                "end": str(hi.date()),
                "n": len(y),
                "metrics": {name: score(y, by_model[name][i]) for name in names},
            }
            for i, ((lo, hi), y) in enumerate(zip(windows, targets))
        ],
        "pooled": {
            name: score(np.concatenate(targets), np.concatenate(by_model[name]))
            for name in names
        },
    }


def train_and_save(
    data: TrainingData,
    model_dir: Path | None = None,
    archive_dir: Path | None = None,
    seed: int = config.SEED,
) -> dict:
    """Choose a candidate on pre-holdout folds, fit it, and save the bundle.

    Returns the metadata dict. `metrics` holds holdout scores for every
    candidate, for reporting only.
    """
    model_dir = model_dir if model_dir is not None else config.CURRENT_MODEL_DIR

    folds = walk_forward(data.train, data.params.cutoff, seed)
    pooled = folds["pooled"]
    best_name = (
        min(pooled, key=lambda name: pooled[name]["log_loss"]) if pooled else DEFAULT_MODEL
    )

    feature_cols = data.params.feature_cols
    X_train, y_train = data.train[feature_cols], data.train["target"]
    X_test, y_test = data.test[feature_cols], data.test["target"]

    metrics: dict[str, dict] = {}
    calibration: list[dict] = []
    for name, model in candidate_models(seed).items():
        model.fit(X_train, y_train)
        y_prob = model.predict_proba(X_test)[:, 1]
        metrics[name] = score(y_test, y_prob)
        if name == best_name:
            best_model = model
            calibration = calibration_table(y_test, y_prob)

    metadata = {
        "trained_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%S"),
        "model_name": best_name,
        "selected_by": "walk-forward log loss before the holdout",
        "metrics": metrics,
        "calibration": calibration,
        "walk_forward": folds,
        "train_rows": len(data.train),
        "test_rows": len(data.test),
        "cutoff": data.params.cutoff,
        "prep_params": data.params.to_dict(),
    }

    archive_current(model_dir, archive_dir)
    model_dir.mkdir(parents=True, exist_ok=True)
    joblib.dump(best_model, model_dir / "model.joblib")
    with open(model_dir / "metadata.json", "w") as f:
        json.dump(metadata, f, indent=2)

    return metadata
