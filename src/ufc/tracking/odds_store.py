"""Durable odds snapshots: data/odds.csv.

One row per upcoming bout, sportsbook and capture. Rows are keyed on
prediction_id and stored in that prediction's A/B order, so nothing downstream
needs to match fighter names again. Snapshots are only ever appended.
"""

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from ufc import config
from ufc.modeling.value import match_odds_to_predictions

COLUMNS = ["captured_at", "prediction_id", "book", "book_name", "odds_a", "odds_b"]
EVENT_DATE_TOLERANCE_DAYS = 1  # the feeds can disagree by a day across time zones


def odds_path(path: Path | None = None) -> Path:
    return path if path is not None else config.DATA_DIR / "odds.csv"


def load_odds(path: Path | None = None) -> pd.DataFrame:
    path = odds_path(path)
    if not path.exists():
        return pd.DataFrame(columns=COLUMNS)
    return pd.read_csv(path)


def find_odds_event(events: list[dict], event_date: str) -> dict | None:
    """The odds feed's event nearest to a date, within the tolerance."""
    def gap(event):
        return abs((pd.Timestamp(event["date"]) - pd.Timestamp(event_date)).days)

    nearest = min(events, key=gap, default=None)
    if nearest is None or gap(nearest) > EVENT_DATE_TOLERANCE_DAYS:
        return None
    return nearest


def append_odds(
    event_rows: pd.DataFrame, odds: dict, path: Path | None = None
) -> int:
    """Save every book's price for the predicted bouts. Returns rows added.

    event_rows: rows of predictions.csv; odds: output of fetch_event_odds().
    """
    path = odds_path(path)
    pending = event_rows[event_rows["status"] == "pending"]
    predictions = [
        {**row, "status": "ok", "prob_b": 1 - row["prob_a"]}
        for row in pending.to_dict("records")
    ]
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = []
    for book in odds["sportsbooks"]:
        matched = match_odds_to_predictions(predictions, odds["fights"], book["slug"])
        for prediction, match in zip(predictions, matched, strict=True):
            if match["odds_status"] != "ok":
                continue
            rows.append({
                "captured_at": now,
                "prediction_id": prediction["prediction_id"],
                "book": book["slug"],
                "book_name": book["short_name"],
                "odds_a": match["eval_a"]["odds"],
                "odds_b": match["eval_b"]["odds"],
            })
    if rows:
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows, columns=COLUMNS).to_csv(
            path, mode="a", header=not path.exists(), index=False
        )
    return len(rows)
