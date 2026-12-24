"""Where each saved bout sits on its card: data/card_sections.csv.

Kept apart from predictions.csv because the split is often announced, or
changed, after the predictions are saved.
"""

from pathlib import Path

import pandas as pd
import requests

from ufc import config
from ufc.scraping.card_sections import fetch_event_pages, find_sections, search_event_pages

COLUMNS = ["prediction_id", "section"]


def sections_path(path: Path | None = None) -> Path:
    return path if path is not None else config.DATA_DIR / "card_sections.csv"


def load_sections(path: Path | None = None) -> dict[str, str]:
    path = sections_path(path)
    if not path.exists():
        return {}
    return pd.read_csv(path, dtype=str).set_index("prediction_id")["section"].to_dict()


def update_sections(
    predictions: pd.DataFrame, session: requests.Session, today: str,
    path: Path | None = None,
) -> int:
    """Look up upcoming cards and past ones with no sections. Returns bouts placed."""
    path = sections_path(path)
    known = load_sections(path)
    placed = 0
    wanted = {
        str(event_id): rows
        for event_id, rows in predictions.groupby("event_id", sort=False)
        if str(rows.iloc[0]["event_date"]) >= today
        or not any(str(i) in known for i in rows["prediction_id"])
    }
    pages = fetch_event_pages(session, list(wanted))
    for event_id, rows in wanted.items():
        if event_id.startswith("wiki-"):
            candidates = pages.get(event_id, [])
        else:
            candidates = search_event_pages(session, str(rows.iloc[0]["event_name"]))
        found = find_sections(
            candidates, list(zip(rows["fighter_a_name"], rows["fighter_b_name"], strict=True)))
        new = {str(i): s for i, s in zip(rows["prediction_id"], found, strict=True) if s}
        known |= new
        placed += len(new)
    if placed:
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(known.items(), columns=COLUMNS).to_csv(path, index=False)
    return placed
