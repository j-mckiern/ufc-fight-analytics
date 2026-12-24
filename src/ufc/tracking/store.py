"""Durable predictions store: data/predictions.csv.

One row per predicted bout. status lifecycle:
  pending       -> prediction saved, result unknown yet
  reconciled    -> matched to a scraped result (correct filled in)
  no_result     -> matched to a draw/NC (excluded from accuracy)
  skipped_debut -> bout involved a fighter with no data; recorded for review
"""

import uuid
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from ufc import config

COLUMNS = [
    "prediction_id", "created_at", "model_version",
    "event_id", "event_name", "event_date",
    "fighter_a_id", "fighter_a_name", "fighter_b_id", "fighter_b_name",
    "weight_class", "prob_a", "predicted_winner_id",
    "status", "actual_winner_id", "actual_method", "correct", "reconciled_at",
]


def load_predictions(path: Path | None = None) -> pd.DataFrame:
    path = path if path is not None else config.PREDICTIONS_CSV
    if not path.exists():
        return pd.DataFrame(columns=COLUMNS)
    return pd.read_csv(path, dtype={"correct": "boolean"})


def save_predictions(df: pd.DataFrame, path: Path | None = None) -> None:
    path = path if path is not None else config.PREDICTIONS_CSV
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".csv.tmp")
    df[COLUMNS].to_csv(tmp, index=False)
    tmp.replace(path)


def _pair_key(a_id, b_id) -> tuple:
    return tuple(sorted([str(a_id), str(b_id)]))


def _pick(r: dict, event: dict, now: str) -> dict:
    """The columns that a refresh may change, in the bout's own A/B order."""
    return {
        "created_at": now,
        "model_version": r.get("model_version"),
        "event_name": event.get("name"),
        "event_date": event.get("date"),
        "weight_class": r.get("weight_class"),
        "prob_a": r.get("prob_a"),
        "predicted_winner_id": r.get("predicted_winner_id"),
        "status": "pending" if r.get("status") == "ok" else "skipped_debut",
    }


def save_card(
    results: list[dict],
    event: dict,
    path: Path | None = None,
    today: str | None = None,
) -> dict[str, int]:
    """Record predict_card() output for an event: {added, updated, removed}.

    Before event day, saved picks follow the current card and model, and bouts
    that left the card are dropped. From event day on, saved picks never change,
    so the track record holds only picks made in advance.
    """
    today = today if today is not None else date.today().isoformat()
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    saved = load_predictions(path).astype(object)
    ours = saved[saved["event_id"] == event["event_id"]]
    index = {_pair_key(r["fighter_a_id"], r["fighter_b_id"]): i for i, r in ours.iterrows()}
    # Both dates must be ahead, in case the event moved after picks were locked.
    is_open = str(event.get("date")) > today and all(ours["event_date"].astype(str) > today)

    added, updated, on_card = [], 0, set()
    for r in results:
        pair = _pair_key(r["fighter_a_id"], r["fighter_b_id"])
        if pair in on_card:
            continue
        on_card.add(pair)
        new = _pick(r, event, now)
        if pair not in index:
            added.append({
                **dict.fromkeys(COLUMNS), **new,
                "prediction_id": uuid.uuid4().hex[:12],
                "event_id": event["event_id"],
                "fighter_a_id": r["fighter_a_id"],
                "fighter_a_name": r.get("fighter_a_name"),
                "fighter_b_id": r["fighter_b_id"],
                "fighter_b_name": r.get("fighter_b_name"),
            })
            continue
        row = saved.loc[index[pair]]
        if not is_open or row["status"] not in ("pending", "skipped_debut"):
            continue
        # Saved odds are in the row's A/B order, so keep it if the card swapped them.
        if new["prob_a"] is not None and str(row["fighter_a_id"]) != str(r["fighter_a_id"]):
            new["prob_a"] = 1 - new["prob_a"]
        changed = any(
            not (row[c] == v or (pd.isna(row[c]) and pd.isna(v)))
            for c, v in new.items() if c not in ("created_at", "prob_a")
        ) or not np.isclose(
            float(row["prob_a"]), np.nan if new["prob_a"] is None else new["prob_a"],
            equal_nan=True)
        if changed:
            saved.loc[index[pair], list(new)] = list(new.values())
            updated += 1

    gone = [i for pair, i in index.items() if pair not in on_card]
    # A card that lost most of its bouts at once is more likely a bad page.
    if not is_open or len(results) < len(ours) / 2:
        gone = []
    if added or updated or gone:
        combined = saved.drop(index=gone)
        if added:
            combined = pd.concat(
                [combined, pd.DataFrame(added, columns=COLUMNS, dtype=object)],
                ignore_index=True)
        save_predictions(combined, path)
    return {"added": len(added), "updated": updated, "removed": len(gone)}


def upcoming_rows(predictions: pd.DataFrame, today: str) -> pd.DataFrame:
    """Saved rows for events on or after today (YYYY-MM-DD), soonest first."""
    return predictions[
        predictions["status"].isin(["pending", "skipped_debut"])
        & (predictions["event_date"].astype(str) >= today)
    ].sort_values("event_date", kind="stable")


def next_event_rows(predictions: pd.DataFrame, today: str) -> pd.DataFrame:
    """Saved rows for the soonest event on or after today (YYYY-MM-DD)."""
    upcoming = upcoming_rows(predictions, today)
    if len(upcoming) == 0:
        return upcoming
    return upcoming[upcoming["event_id"] == upcoming.iloc[0]["event_id"]]
