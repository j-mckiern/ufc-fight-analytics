"""Honest evaluation: probability metrics, calibration, and walk-forward folds."""

import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, brier_score_loss, log_loss, roc_auc_score

CALIBRATION_BINS = 10


def _bin_index(prob: np.ndarray) -> np.ndarray:
    return np.minimum((prob * CALIBRATION_BINS).astype(int), CALIBRATION_BINS - 1)


def calibration_table(y, prob) -> list[dict]:
    """Predicted vs actual win rate per probability bin; empty bins are omitted.

    Each fight counts from both corners, so the table doesn't depend on which
    fighter happened to be listed first.
    """
    y, prob = np.asarray(y, dtype=float), np.asarray(prob, dtype=float)
    y, prob = np.concatenate([y, 1 - y]), np.concatenate([prob, 1 - prob])
    bins = _bin_index(prob)
    return [
        {
            "bin_low": k / CALIBRATION_BINS,
            "bin_high": (k + 1) / CALIBRATION_BINS,
            "predicted": float(prob[bins == k].mean()),
            "actual": float(y[bins == k].mean()),
            "n": int((bins == k).sum()),
        }
        for k in np.unique(bins)
    ]


def score(y, prob) -> dict[str, float]:
    """Accuracy, AUC, log loss, Brier, and expected calibration error."""
    y, prob = np.asarray(y), np.asarray(prob, dtype=float)
    table = calibration_table(y, prob)
    total = sum(r["n"] for r in table)
    return {
        "accuracy": float(accuracy_score(y, prob > 0.5)),
        "auc": float(roc_auc_score(y, prob)) if len(np.unique(y)) > 1 else float("nan"),
        "log_loss": float(log_loss(y, prob, labels=[0, 1])),
        "brier": float(brier_score_loss(y, prob, labels=[0, 1])),
        "ece": sum(r["n"] * abs(r["predicted"] - r["actual"]) for r in table) / total,
    }


def walk_forward_windows(
    dates: pd.Series, end: str | pd.Timestamp, folds: int, min_train: int
) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Consecutive one-year test windows ending at `end`, oldest first.

    Windows with no fights, or fewer than min_train fights before them, are
    dropped.
    """
    end = pd.Timestamp(end)
    windows = [
        (end - pd.DateOffset(years=k), end - pd.DateOffset(years=k - 1))
        for k in range(folds, 0, -1)
    ]
    return [
        (lo, hi)
        for lo, hi in windows
        if (dates < lo).sum() >= min_train and ((dates >= lo) & (dates < hi)).any()
    ]
