"""Card source: upcoming UFC events and fight cards from Wikipedia's API.

Wikipedia text is licensed CC BY-SA 4.0, so credit it wherever cards are shown.
"""

import re
from datetime import date, datetime

import requests

from ufc.scraping.sources import SourceError, SourceFormatError, get

API_URL = "https://en.wikipedia.org/w/api.php"
SCHEDULE_PAGE = "List of UFC events"
_PAGE_URL = "https://en.wikipedia.org/?curid="

_COMMENT = re.compile(r"<!--.*?-->", re.S)
_REF = re.compile(r"<ref[^>]*/>|<ref.*?</ref>", re.S)
_TAG = re.compile(r"<[^>]+>")
_LINK = re.compile(r"\[\[([^\]|]+)(?:\|([^\]]+))?\]\]")
_TEMPLATE = re.compile(r"\{\{[^{}]*\}\}")
_DATE = re.compile(r"\{\{dts\|(\d{4})\|([^|}]+)\|(\d{1,2})[^}]*\}\}", re.I)
_BOUT = re.compile(r"\{\{MMAevent bout\s*\|(.*?)\n\}\}", re.S | re.I)
_ANNOUNCED = re.compile(r"^\*\s*(.+?) bout:\s*(.+?)\s+vs\.?\s+(.+)$", re.M)
_UNDECIDED = {"", "tba", "tbd", "to be announced", "to be determined"}


def _clean(text: str) -> str:
    """Wikitext to plain text."""
    text = _LINK.sub(lambda m: m.group(2) or m.group(1), text)
    text = _TAG.sub("", _TEMPLATE.sub("", text)).replace("&nbsp;", " ")
    return " ".join(text.replace("'''", "").replace("''", "").split())


def _fighter(text: str) -> str:
    """Plain name without the champion marks '(c)' and '(ic)'."""
    return re.sub(r"\s*\((?:c|ic)\)\s*$", "", _clean(text), flags=re.I)


def _weight_class(text: str) -> str:
    """Wikipedia's division name in the spelling used in fights.csv."""
    text = _clean(text)
    if text.lower().replace(" ", "").startswith("catchweight"):
        return "Catch Weight"
    # Only the first letter of each word: str.title() would give "Women'S".
    return " ".join(word[:1].upper() + word[1:].lower() for word in text.split())


def _iso_date(year: str, month: str, day: str) -> str | None:
    for fmt in ("%Y %m %d", "%Y %b %d", "%Y %B %d"):
        try:
            return datetime.strptime(f"{year} {month.strip()} {day}", fmt).date().isoformat()
        except ValueError:
            continue
    return None


def parse_schedule(wikitext: str) -> list[dict]:
    """Rows of the 'Scheduled events' table that have a date and a page link."""
    section = re.search(r"==\s*Scheduled events\s*==(.*?)\n==[^=]", wikitext, re.S)
    if not section:
        raise SourceFormatError("Wikipedia's UFC events page has no scheduled events table.")
    events = []
    for row in re.split(r"\n\|-", _COMMENT.sub("", section.group(1)))[1:]:
        cells = row.strip().split("\n|")
        link = _LINK.search(cells[0])
        when = _DATE.search(row)
        iso = _iso_date(*when.groups()) if when else None
        if link and iso:
            events.append({"title": link.group(1).split("#")[0].strip(),
                           "label": link.group(2), "date": iso})
    return events


def parse_card(wikitext: str) -> list[dict]:
    """Bouts in an event page's fight card, then its list of announced bouts."""
    text = _REF.sub("", _COMMENT.sub("", wikitext))
    found = []
    for match in _BOUT.finditer(text):
        # A bar inside [[page|name]] is not a field separator.
        body = _LINK.sub(lambda m: m.group(2) or m.group(1), match.group(1))
        fields = _TEMPLATE.sub("", body).split("|")
        if len(fields) >= 4:
            found.append((fields[0], fields[1], fields[3]))
    announced = re.search(r"==+\s*Announced bouts\s*==+(.*?)(?:\n==|\Z)", text, re.S)
    if announced:
        found += _ANNOUNCED.findall(announced.group(1))

    bouts = []
    for weight_class, a, b in found:
        a, b = _fighter(a), _fighter(b)
        if a.lower() in _UNDECIDED or b.lower() in _UNDECIDED:
            continue
        bouts.append({"fighter_a_name": a, "fighter_b_name": b,
                      "weight_class": _weight_class(weight_class)})
    return bouts


class WikipediaCards:
    name = "Wikipedia"

    def __init__(self):
        # Event pages by id, as of the last upcoming_events() call. Asking for
        # them one by one makes Wikipedia refuse the later ones.
        self._texts: dict[str, str] = {}

    def _query(self, session: requests.Session, **params) -> dict:
        resp = get(session, API_URL, self.name,
                   params={"format": "json", "formatversion": 2, "redirects": 1, **params})
        try:
            data = resp.json()
        except ValueError as exc:
            raise SourceFormatError("Wikipedia's reply was not JSON.") from exc
        if "error" in data:
            raise SourceError(f"Wikipedia: {data['error'].get('info', 'unknown error')}")
        return data

    def upcoming_events(self, session: requests.Session) -> list[dict]:
        page = self._query(session, action="parse", page=SCHEDULE_PAGE, prop="wikitext")
        today = date.today().isoformat()
        listed = [e for e in parse_schedule(page["parse"]["wikitext"]) if e["date"] >= today]
        if not listed:
            return []

        query = self._query(session, action="query", prop="revisions",
                            rvprop="content", rvslots="main",
                            titles="|".join(e["title"] for e in listed[:50]))["query"]
        moved = {m["from"]: m["to"]
                 for step in ("normalized", "redirects") for m in query.get(step, [])}
        pages = {p["title"]: p["pageid"] for p in query["pages"] if "pageid" in p}
        self._texts = {
            str(p["pageid"]): p["revisions"][0]["slots"]["main"]["content"]
            for p in query["pages"] if p.get("revisions")
        }
        events = []
        for event in listed:
            title = event["title"]
            for _ in range(2):  # a title can be normalized and then redirected
                title = moved.get(title, title)
            # Events without a page of their own redirect to "2027 in UFC".
            if title not in pages or re.fullmatch(r"\d{4} in UFC", title):
                continue
            # The page id stays the same when the main event, and so the title, changes.
            events.append({
                "event_id": f"wiki-{pages[title]}",
                "url": f"{_PAGE_URL}{pages[title]}",
                "name": event["label"] or title,
                "date": event["date"],
            })
        return sorted(events, key=lambda e: e["date"])

    def card(self, event_url: str, session: requests.Session) -> list[dict]:
        if not event_url.startswith(_PAGE_URL):
            raise SourceError(f"Not a Wikipedia event address: {event_url}")
        page_id = event_url.removeprefix(_PAGE_URL)
        if page_id not in self._texts:
            page = self._query(session, action="parse", prop="wikitext", pageid=page_id)
            self._texts[page_id] = page["parse"]["wikitext"]
        return parse_card(self._texts[page_id])
