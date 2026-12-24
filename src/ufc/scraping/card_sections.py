"""Which part of the card each bout is on, from Wikipedia's event pages.

ufcstats.com does not say. Wikipedia text is licensed CC BY-SA 4.0, so credit
it wherever the sections are shown.
"""

import re
import unicodedata

import requests

API_URL = "https://en.wikipedia.org/w/api.php"
MAIN, PRELIMS, EARLY_PRELIMS = "main", "prelims", "early_prelims"

_IGNORED = re.compile(r"<!--.*?-->|<ref[^>]*/>|<ref.*?</ref>", re.S)
_LINK = re.compile(r"\[\[(?:[^\]|]+\|)?([^\]]+)\]\]")
_ENTRY = re.compile(r"\{\{MMAevent (card|bout)\s*\|(.*?)\}\}", re.S | re.I)


def _section(heading: str) -> str | None:
    heading = heading.lower()
    if "early" in heading:
        return EARLY_PRELIMS
    if "prelim" in heading:
        return PRELIMS
    return MAIN if "main card" in heading else None  # "Fight card" is not split up yet


def parse_sections(wikitext: str) -> list[dict]:
    """Bouts on an event page that sit under a named part of the card."""
    # A bar inside [[page|name]] is not a field separator.
    text = _LINK.sub(r"\1", _IGNORED.sub("", wikitext))
    section, bouts = None, []
    for kind, body in _ENTRY.findall(text):
        fields = [f.strip() for f in body.split("|")]
        if kind.lower() == "card":
            section = _section(fields[0])
        elif section and len(fields) >= 4:
            bouts.append({"section": section, "names": (fields[1], fields[3])})
    return bouts


def _plain(name: str) -> str:
    name = re.sub(r"\((?:c|ic)\)\s*$", "", name.strip(), flags=re.I)
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return " ".join(re.sub(r"[^a-z ]", "", name.lower().replace("-", " ")).split())


def _same_bout(ours: tuple, theirs: tuple) -> bool:
    """One full name in common, or both surnames ("Zach" and "Zachary" Reese)."""
    ours, theirs = [_plain(n) for n in ours], [_plain(n) for n in theirs]
    if set(ours) & set(theirs):
        return True
    return sorted(n.split(" ")[-1] for n in ours) == sorted(n.split(" ")[-1] for n in theirs)


def match_sections(bouts: list[tuple], listed: list[dict]) -> list[str | None]:
    """The section of each (name, name) bout, or None where the page has no such bout."""
    return [
        next((x["section"] for x in listed if _same_bout(bout, x["names"])), None)
        for bout in bouts
    ]


def _pages(session: requests.Session, **which) -> list[dict]:
    resp = session.get(API_URL, timeout=30, params={
        "action": "query", "format": "json", "formatversion": 2,
        "prop": "revisions", "rvprop": "content", "rvslots": "main", **which,
    })
    resp.raise_for_status()
    return [p for p in resp.json().get("query", {}).get("pages", []) if "revisions" in p]


def fetch_event_pages(session: requests.Session, event_ids: list[str]) -> dict[str, list[dict]]:
    """The pages of events that came from Wikipedia, in one request per 50."""
    ids = [i.removeprefix("wiki-") for i in event_ids if i.startswith("wiki-")]
    found = {}
    for start in range(0, len(ids), 50):
        for page in _pages(session, pageids="|".join(ids[start:start + 50])):
            found[f"wiki-{page['pageid']}"] = [page]
    return found


def search_event_pages(session: requests.Session, event_name: str) -> list[dict]:
    """Pages that may be about an event we only know by name."""
    return _pages(session, generator="search", gsrsearch=event_name, gsrlimit=5)


def find_sections(pages: list[dict], bouts: list[tuple]) -> list[str | None]:
    """Each bout's section, all None if no page covers most of the card."""
    best: list[str | None] = [None] * len(bouts)
    for page in pages:
        found = match_sections(
            bouts, parse_sections(page["revisions"][0]["slots"]["main"]["content"]))
        # Other events share a fighter or two, so ask for most of the card.
        if sum(map(bool, found)) > max(sum(map(bool, best)), len(bouts) / 2):
            best = found
    return best
