"""Bring data/raw up to date from the results source.

scrape_new() adds the events that events.csv does not list yet: their fights and
stat rows, plus profiles for fighters we have not seen. An event with a problem
(a result not published yet, a fighter who cannot be matched) is reported, not
written and not marked done, so a later run retries it. Safe to re-run any time.
"""

import csv
import logging
from datetime import date
from pathlib import Path

import pandas as pd

from ufc import config
from ufc.scraping.fighter_match import FighterMatcher, division_for_weights, load_aliases
from ufc.scraping.fighters import FIGHTER_FIELDS
from ufc.scraping.http import make_session
from ufc.scraping.open_dataset import OpenDatasetResults
from ufc.scraping.sources import ResultsSource

logger = logging.getLogger(__name__)

RESULTS_SOURCE: ResultsSource = OpenDatasetResults()

# The UFC rarely goes three weeks without an event, so a longer gap suggests
# that the source has stopped updating.
STALE_AFTER_DAYS = 21

PROFILE_FIELDS = ["nickname", "height_in", "weight_lb", "reach_in", "stance", "dob"]

EVENTS_FIELDS = ["event_id", "name", "date"]
FIGHTS_FIELDS = ["fight_id", "event_date", "weight_class", "method", "round"]
STATS_FIELDS = [
    "fight_id", "fighter_id", "result", "sig_strikes", "sig_attempted",
    "td", "td_attempted", "sub_attempts", "control_time",
]


def load_existing_ids(filepath: Path, id_column: str) -> set[str]:
    ids: set[str] = set()
    if filepath.exists():
        with open(filepath, newline="") as f:
            for row in csv.DictReader(f):
                ids.add(row[id_column])
    return ids


def _append_rows(filepath: Path, fieldnames: list[str], rows: list[dict]) -> None:
    exists = filepath.exists() and filepath.stat().st_size > 0
    with open(filepath, "a" if exists else "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerows(rows)


def _max_fight_date(fights_path: Path) -> str:
    latest = ""
    if fights_path.exists():
        with open(fights_path, newline="") as f:
            for row in csv.DictReader(f):
                latest = max(latest, row["event_date"])
    return latest


def _backfill_events(events_path: Path, events: list[dict], fights_path: Path) -> None:
    """First run against a legacy data dir: mark already-scraped events done.

    Every event strictly older than the newest fight date is assumed present
    in fights.csv; events on the boundary date get (re-)scraped, which is
    harmless thanks to fight_id dedupe.
    """
    latest = _max_fight_date(fights_path)
    if not latest:
        return
    done = [e for e in events if e["date"] < latest]
    _append_rows(events_path, EVENTS_FIELDS, done)
    logger.info("Backfilled events.csv with %d pre-%s events", len(done), latest)


def missing_fighter_ids(raw_dir: Path) -> set[str]:
    """Fighters appearing in fight_stats.csv without a profile in fighters.csv."""
    return load_existing_ids(raw_dir / "fight_stats.csv", "fighter_id") - (
        load_existing_ids(raw_dir / "fighters.csv", "fighter_id")
    )


def _age_on(dob: str, today: date) -> int:
    born = date.fromisoformat(dob)
    return today.year - born.year - ((today.month, today.day) < (born.month, born.day))


def update_profiles(
    fighters_path: Path, profiles: list[dict], needed: set[str], today: date
) -> tuple[int, int]:
    """Add missing fighters and fill gaps in known ones. Returns (added, filled).

    ``needed`` are the ids that must have a row. Stored values are never
    overwritten: the source has no win/loss records or career averages.
    """
    existing = (
        pd.read_csv(fighters_path, dtype={"fighter_id": str})
        if fighters_path.exists() else pd.DataFrame(columns=FIGHTER_FIELDS)
    )
    known = existing.reindex(columns=FIGHTER_FIELDS).astype(object)
    known = known.where(known.notna(), None)
    rows = {row["fighter_id"]: row for row in known.to_dict("records")}
    stored = set(rows)

    added = filled = 0
    for profile in profiles:
        fid = profile["fighter_id"]
        row = rows.get(fid)
        if row is None:
            if fid not in needed:
                continue
            row = rows[fid] = {
                **dict.fromkeys(FIGHTER_FIELDS), "fighter_id": fid, "name": profile["name"],
            }
            added += 1
        changed = False
        for field in PROFILE_FIELDS:
            if row[field] is None and profile[field] is not None:
                row[field] = profile[field]
                changed = True
                if field == "dob":
                    row["age"] = _age_on(profile[field], today)
        filled += changed and fid in stored

    if added or filled:
        tmp = fighters_path.with_suffix(".csv.tmp")
        pd.DataFrame(rows.values(), columns=FIGHTER_FIELDS).to_csv(tmp, index=False)
        tmp.replace(fighters_path)
    return added, filled


def _resolve_event(event: dict, matcher: FighterMatcher, weights: dict) -> tuple[list, list]:
    """Turn a source event into (fight rows, stat rows). Raises ValueError."""
    fight_rows, stat_rows = [], []
    for fight in event["fights"]:
        ids = []
        for corner in fight["corners"]:
            match = matcher.match(corner["name"], fight["weight_class"])
            if match.fighter_id is None:
                hint = f", maybe {match.similar_to}" if match.similar_to else ""
                raise ValueError(
                    f"{match.reason} fighter '{corner['name']}' ({fight['weight_class']})"
                    f"{hint}; add a row to fighter_aliases.csv"
                )
            ids.append(match.fighter_id)
        if ids[0] == ids[1]:
            raise ValueError(f"both corners of {fight['bout']} matched the same fighter")

        weight_class = fight["weight_class"] or division_for_weights(
            [weights.get(fid) for fid in ids]
        )
        if weight_class is None:
            raise ValueError(f"no weight class for {fight['bout']}")
        fight_rows.append({**fight, "weight_class": weight_class, "event_date": event["date"]})
        stat_rows += [
            {**corner, "fight_id": fight["fight_id"], "fighter_id": fid}
            for fid, corner in zip(ids, fight["corners"], strict=True)
        ]
    return fight_rows, stat_rows


def scrape_new(raw_dir: Path | None = None, progress=print) -> dict:
    """Add new completed events to data/raw. Raises SourceError if none can be read."""
    raw_dir = raw_dir if raw_dir is not None else config.RAW_DIR
    raw_dir.mkdir(parents=True, exist_ok=True)
    events_path = raw_dir / "events.csv"
    fights_path = raw_dir / "fights.csv"
    stats_path = raw_dir / "fight_stats.csv"
    fighters_path = raw_dir / "fighters.csv"
    today = date.today()

    progress(f"Fetching results from {RESULTS_SOURCE.name}...")
    done_ids = load_existing_ids(events_path, "event_id")
    results = RESULTS_SOURCE.fetch(make_session(), done_ids)
    if not events_path.exists():
        _backfill_events(events_path, results.events, fights_path)
        done_ids = load_existing_ids(events_path, "event_id")
    new_events = sorted(
        (e for e in results.events
         if e["event_id"] not in done_ids and e["date"] < today.isoformat()),
        key=lambda e: e["date"],
    )
    progress(f"{len(new_events)} new events.")

    known_fighters: list[dict] = []
    if fighters_path.exists():
        with open(fighters_path, newline="") as f:
            known_fighters = list(csv.DictReader(f))
    matcher = FighterMatcher(
        known_fighters + results.profiles, load_aliases(raw_dir.parent / "fighter_aliases.csv")
    )
    weights = {
        p["fighter_id"]: p["weight_lb"]
        for p in results.profiles + known_fighters if p["weight_lb"]
    }

    existing_fight_ids = load_existing_ids(fights_path, "fight_id")
    existing_stat_ids = load_existing_ids(stats_path, "fight_id")
    done_events, fight_rows, stat_rows, problems = [], [], [], []
    for event in new_events:
        try:
            if event["problem"]:
                raise ValueError(event["problem"])
            fights, stats = _resolve_event(event, matcher, weights)
        except ValueError as exc:
            problems.append(f"{event['date']} {event['name']}: {exc}")
            continue
        fight_rows += [f for f in fights if f["fight_id"] not in existing_fight_ids]
        stat_rows += [s for s in stats if s["fight_id"] not in existing_stat_ids]
        done_events.append(event)

    # events.csv goes last: if a write fails before it, the next run retries.
    needed = {s["fighter_id"] for s in stat_rows} | missing_fighter_ids(raw_dir)
    added, filled = update_profiles(fighters_path, results.profiles, needed, today)
    _append_rows(fights_path, FIGHTS_FIELDS, fight_rows)
    _append_rows(stats_path, STATS_FIELDS, stat_rows)
    _append_rows(events_path, EVENTS_FIELDS, done_events)

    for problem in problems:
        progress(f"WARNING: skipped {problem}")
    latest = _max_fight_date(fights_path)
    if latest and (today - date.fromisoformat(latest)).days > STALE_AFTER_DAYS:
        progress(f"WARNING: the newest stored fight is from {latest}. "
                 "The results source may have stopped updating.")

    summary = {
        "new_events": len(done_events),
        "failed_events": len(problems),
        "new_fights": len(fight_rows),
        "new_stat_rows": len(stat_rows),
        "fighters_added": added,
        "fighters_filled": filled,
        "fighters_missing_profile": len(missing_fighter_ids(raw_dir)),
    }
    progress(f"Done: {summary}")
    return summary
