"""Retraining: train a candidate and promote it only if it holds up.

The gate scores the current model and the candidate on the same recent fights,
none of which either was trained on. Every decision is appended to
models/retrain_log.jsonl.
"""

import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sklearn.metrics import accuracy_score, log_loss, roc_auc_score

from ufc import config
from ufc.features.build import (
    TrainingData,
    build_training_data,
    save_prepared,
)
from ufc.modeling.registry import ModelBundle, load_model_bundle
from ufc.modeling.train import archive_current, train_and_save

MIN_GATE_FIGHTS = 100
RETRAIN_LOG = "retrain_log.jsonl"


class NotComparableError(Exception):
    """The two models cannot be scored on equal terms."""


def load_retrain_log(models_dir: Path | None = None) -> list[dict]:
    path = (models_dir if models_dir is not None else config.MODELS_DIR) / RETRAIN_LOG
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def _score(bundle: ModelBundle, fights: pd.DataFrame) -> dict:
    """Score a model on raw fight rows, using its own fitted preprocessing."""
    X = bundle.params.transform(fights)
    prob = bundle.pipeline.predict_proba(X)[:, 1]
    y = fights["target"]
    return {
        "log_loss": float(log_loss(y, prob, labels=[0, 1])),
        "accuracy": float(accuracy_score(y, prob > 0.5)),
        "auc": float(roc_auc_score(y, prob)) if y.nunique() == 2 else None,
    }


def compare_models(
    old: ModelBundle,
    new: ModelBundle,
    data: TrainingData,
    min_fights: int = MIN_GATE_FIGHTS,
) -> dict:
    """Score both models on fights on or after the later of their two cutoffs.

    Lower log loss decides, because the site shows and prices probabilities.
    Raises NotComparableError when there is no fair comparison.
    """
    start = max(pd.Timestamp(old.params.cutoff), pd.Timestamp(new.params.cutoff))
    # transform() adds the feature columns, so start from the inputs alone.
    fights = data.dataset[data.dataset.columns.difference(data.params.feature_cols)]
    fights = fights[fights["event_date"] >= start]
    if len(fights) < min_fights:
        raise NotComparableError(
            f"only {len(fights)} fights since {start.date()} are unseen by both "
            f"models (need {min_fights})")
    old_score, new_score = _score(old, fights), _score(new, fights)
    return {"since": str(start.date()), "fights": len(fights),
            "old": old_score, "new": new_score,
            "passed": new_score["log_loss"] <= old_score["log_loss"]}


def approve_and_retrain(
    raw_dir: Path | None = None,
    model_dir: Path | None = None,
    archive_dir: Path | None = None,
    min_fights: int = MIN_GATE_FIGHTS,
) -> dict:
    """Train on everything in data/raw; replace the current model if it passes.

    Returns {"old", "new": metadata, "promoted": bool, "reason": str,
    "comparison": dict | None}. With no current model, the candidate is
    promoted. If the two cannot be compared fairly, the current model stays.
    """
    model_dir = model_dir if model_dir is not None else config.CURRENT_MODEL_DIR
    old = load_model_bundle(model_dir) if (model_dir / "model.joblib").exists() else None

    data = build_training_data(raw_dir=raw_dir)
    if raw_dir is None:
        save_prepared(data)

    model_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=model_dir.parent, prefix=".candidate-") as tmp:
        candidate = Path(tmp) / "bundle"
        new_metadata = train_and_save(data, model_dir=candidate, archive_dir=Path(tmp))
        comparison = None
        if old is None:
            promoted, reason = True, "No current model to compare with."
        else:
            try:
                comparison = compare_models(
                    old, load_model_bundle(candidate), data, min_fights)
            except NotComparableError as exc:
                promoted, reason = False, f"Kept the current model: {exc}."
            else:
                promoted = comparison["passed"]
                reason = (
                    f"{'Replaced' if promoted else 'Kept'} the current model: log loss "
                    f"{comparison['new']['log_loss']:.4f} new vs "
                    f"{comparison['old']['log_loss']:.4f} current on "
                    f"{comparison['fights']} fights since {comparison['since']}.")
        if promoted:
            archive_current(model_dir, archive_dir)
            model_dir.mkdir(parents=True, exist_ok=True)
            for item in candidate.iterdir():
                item.replace(model_dir / item.name)

    old_metadata = old.metadata if old else None
    entry = {
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "promoted": promoted,
        "reason": reason,
        "old_version": old.model_version if old else None,
        "new_version": new_metadata["trained_at"],
        "comparison": comparison,
    }
    with open(model_dir.parent / RETRAIN_LOG, "a") as f:
        f.write(json.dumps(entry) + "\n")
    return {"old": old_metadata, "new": new_metadata, "promoted": promoted,
            "reason": reason, "comparison": comparison}
