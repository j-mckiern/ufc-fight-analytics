"""Results source: the public CSV files of github.com/Greco1899/scrape_ufc_stats.

The files are a volunteer's copy of ufcstats.com and keep its fight and fighter
ids. We only download the published files; this code never contacts ufcstats.com.
The project is licensed GPL-3.0.
"""

import csv
import io
from collections import Counter, defaultdict
from datetime import datetime

import requests

from ufc.scraping.fight_details import parse_control_time, parse_x_of_y
from ufc.scraping.fighter_match import name_key, name_words
from ufc.scraping.fighters import _parse_height, _parse_reach, _parse_weight
from ufc.scraping.sources import Results, SourceFormatError, get

BASE_URL = "https://raw.githubusercontent.com/Greco1899/scrape_ufc_stats/HEAD"

FILES = {
    "ufc_event_details": {"EVENT", "URL", "DATE"},
    "ufc_fight_details": {"EVENT", "BOUT", "URL"},
    "ufc_fight_results": {
        "EVENT", "BOUT", "OUTCOME", "WEIGHTCLASS", "METHOD", "ROUND", "URL",
    },
    "ufc_fight_stats": {
        "EVENT", "BOUT", "ROUND", "FIGHTER", "SIG.STR.", "TD", "SUB.ATT", "CTRL",
    },
    "ufc_fighter_details": {"FIRST", "LAST", "NICKNAME", "URL"},
    "ufc_fighter_tott": {
        "FIGHTER", "HEIGHT", "WEIGHT", "REACH", "STANCE", "DOB", "URL",
    },
}

METHODS = {
    "Decision - Unanimous": "U-DEC",
    "Decision - Split": "S-DEC",
    "Decision - Majority": "M-DEC",
    "KO/TKO": "KO/TKO",
    "TKO - Doctor's Stoppage": "KO/TKO",
    "Submission": "SUB",
    "Could Not Continue": "CNC",
    "Overturned": "Overturned",
    "DQ": "DQ",
    "Other": "Other",
}

# Longest first, so "Light Heavyweight" is not read as "Heavyweight".
WEIGHT_CLASSES = sorted(
    [
        "Strawweight", "Flyweight", "Bantamweight", "Featherweight", "Lightweight",
        "Welterweight", "Middleweight", "Light Heavyweight", "Heavyweight",
        "Super Heavyweight", "Catch Weight", "Open Weight",
    ],
    key=len,
    reverse=True,
)

STAT_COLUMNS = [
    "sig_strikes", "sig_attempted", "td", "td_attempted", "sub_attempts", "control_time",
]


def _squash(text: str) -> str:
    return " ".join(text.split())


def _id(url: str) -> str:
    return url.strip().rstrip("/").split("/")[-1]


def parse_weight_class(text: str) -> str | None:
    """'UFC Women's Flyweight Title Bout' -> "Women's Flyweight"."""
    found = next((wc for wc in WEIGHT_CLASSES if wc in text), None)
    return f"Women's {found}" if found and "Women's" in text else found


def _parse_dob(text: str) -> str | None:
    try:
        return datetime.strptime(text.strip(), "%b %d, %Y").date().isoformat()
    except ValueError:
        return None


def _add_up_rounds(rows: list[dict]) -> dict:
    total = dict.fromkeys(STAT_COLUMNS, 0)
    for row in rows:
        sig, sig_att = parse_x_of_y(row["SIG.STR."])
        td, td_att = parse_x_of_y(row["TD"])
        subs = row["SUB.ATT"].strip().removesuffix(".0")
        values = [sig, sig_att, td, td_att, int(subs) if subs.isdigit() else 0,
                  parse_control_time(row["CTRL"])]
        for column, value in zip(STAT_COLUMNS, values, strict=True):
            total[column] += value
    return total


def _parse_fight(result: dict, stat_rows: list[dict]) -> dict:
    """One fight. Raises ValueError with a readable reason if it is unusable."""
    bout = _squash(result["BOUT"])
    names = bout.split(" vs. ")
    outcomes = result["OUTCOME"].strip().split("/")
    if len(names) != 2 or len(outcomes) != 2:
        raise ValueError(f"cannot read the bout '{bout}'")

    method = METHODS.get(_squash(result["METHOD"]))
    if method is None:
        raise ValueError(f"unknown method '{result['METHOD']}' in {bout}")

    by_name = defaultdict(list)
    for row in stat_rows:
        if row["ROUND"].strip():
            by_name[name_key(row["FIGHTER"])].append(row)
    if any(not by_name.get(name_key(name)) for name in names):
        raise ValueError(f"no fight stats yet for {bout}")

    return {
        "fight_id": _id(result["URL"]),
        "bout": bout,
        "weight_class": parse_weight_class(result["WEIGHTCLASS"]),
        "method": method,
        "round": result["ROUND"].strip(),
        "corners": [
            {"name": name, "result": outcome, **_add_up_rounds(by_name[name_key(name)])}
            for name, outcome in zip(names, outcomes, strict=True)
        ],
    }


def _parse_profile(row: dict, measured: dict | None) -> dict:
    """Combine a fighter's name with their row in the measurements file.

    A few measurement rows sit under another fighter's id. The two files often
    spell a name differently, but if no word is shared the row is not trusted.
    """
    name = _squash(f"{row['FIRST']} {row['LAST']}")
    if measured and not set(name_words(name)) & set(name_words(measured["FIGHTER"])):
        measured = None
    measured = measured or {}
    return {
        "fighter_id": _id(row["URL"]),
        "name": name,
        "nickname": row["NICKNAME"].strip() or None,
        "height_in": _parse_height(measured.get("HEIGHT")),
        "weight_lb": _parse_weight(measured.get("WEIGHT")),
        "reach_in": _parse_reach(measured.get("REACH")),
        "stance": measured.get("STANCE", "").strip() or None,
        "dob": _parse_dob(measured.get("DOB", "")),
    }


def parse_results(tables: dict[str, list[dict]], done_ids: set[str] = frozenset()) -> Results:
    """Build Results from the raw tables, skipping events in ``done_ids``."""
    listed, results, stats = defaultdict(set), defaultdict(list), defaultdict(list)
    for row in tables["ufc_fight_details"]:
        listed[_squash(row["EVENT"])].add(_id(row["URL"]))
    for row in tables["ufc_fight_results"]:
        results[_squash(row["EVENT"])].append(row)
    for row in tables["ufc_fight_stats"]:
        stats[_squash(row["EVENT"]), _squash(row["BOUT"])].append(row)
    names = Counter(_squash(row["EVENT"]) for row in tables["ufc_event_details"])

    events = []
    for row in tables["ufc_event_details"]:
        event_id = _id(row["URL"])
        if event_id in done_ids:
            continue
        name = _squash(row["EVENT"])
        try:
            date = datetime.strptime(row["DATE"].strip(), "%B %d, %Y").date().isoformat()
        except ValueError as exc:
            raise SourceFormatError(
                f"The results dataset has an unreadable date for {name}: {row['DATE']!r}."
            ) from exc
        event = {"event_id": event_id, "name": name, "date": date,
                 "fights": [], "problem": None}
        events.append(event)

        # Fights are joined to events by name, so the name must be unique.
        if names[name] > 1:
            event["problem"] = "another event has the same name"
        elif not results[name] or listed[name] - {_id(r["URL"]) for r in results[name]}:
            event["problem"] = "results are incomplete"
        else:
            try:
                event["fights"] = [
                    _parse_fight(r, stats[name, _squash(r["BOUT"])])
                    for r in results[name]
                ]
            except ValueError as exc:
                event["problem"] = str(exc)

    measurements = {_id(r["URL"]): r for r in tables["ufc_fighter_tott"]}
    profiles = [
        _parse_profile(row, measurements.get(_id(row["URL"])))
        for row in tables["ufc_fighter_details"]
    ]
    return Results(events, profiles)


class OpenDatasetResults:
    name = "the open UFC results dataset on GitHub"

    def fetch(self, session: requests.Session, done_ids: set[str] = frozenset()) -> Results:
        tables = {}
        for file, columns in FILES.items():
            resp = get(session, f"{BASE_URL}/{file}.csv", self.name)
            reader = csv.DictReader(io.StringIO(resp.content.decode("utf-8-sig")))
            missing = columns - set(reader.fieldnames or [])
            if missing:
                raise SourceFormatError(
                    f"{file}.csv from {self.name} is missing columns: "
                    f"{', '.join(sorted(missing))}. Its layout may have changed."
                )
            tables[file] = list(reader)
            if not tables[file]:
                raise SourceFormatError(f"{file}.csv from {self.name} is empty.")
        return parse_results(tables, done_ids)
