"""Upcoming events and their fight cards (no results yet, just matchups)."""

import logging
from pathlib import Path

import requests
from bs4 import BeautifulSoup

from ufc.scraping.fighter_match import load_matcher
from ufc.scraping.sources import CardSource
from ufc.scraping.wikipedia import WikipediaCards

logger = logging.getLogger(__name__)

CARD_SOURCE: CardSource = WikipediaCards()


def scrape_upcoming_events(session: requests.Session) -> list[dict]:
    """Upcoming events, soonest first: {event_id, url, name, date}."""
    return CARD_SOURCE.upcoming_events(session)


def scrape_upcoming_card(
    event_url: str, session: requests.Session, raw_dir: Path | None = None
) -> list[dict]:
    """An event's bouts, with ufcstats fighter ids looked up by name.

    A fighter we cannot identify gets an id like "unknown:jane doe" (usually a
    debut), which predict_card() reports as skipped. See fighter_match.Match.
    """
    matcher = load_matcher(
        raw_dir, raw_dir.parent / "fighter_aliases.csv" if raw_dir is not None else None
    )
    bouts = []
    for bout in CARD_SOURCE.card(event_url, session):
        row = {"weight_class": bout["weight_class"]}
        for side in ("a", "b"):
            name = bout[f"fighter_{side}_name"]
            match = matcher.match(name, bout["weight_class"])
            if match.reason == "similar":
                logger.warning("%s is not in our data but may be %s. If so, add them to "
                               "fighter_aliases.csv.", name, match.similar_to)
            elif match.reason == "ambiguous":
                logger.warning("%s matches more than one fighter, or one in a distant "
                               "weight class. Add them to fighter_aliases.csv.", name)
            row[f"fighter_{side}_id"] = match.fighter_id or f"{match.reason}:{name.lower()}"
            row[f"fighter_{side}_name"] = name
        row["fight_id"] = f"{row['fighter_a_id']}-{row['fighter_b_id']}"
        bouts.append(row)
    return bouts


def parse_upcoming_card(soup: BeautifulSoup) -> list[dict]:
    """Parse an upcoming event page of ufcstats.com into bout dicts.

    Each bout: fight_id, fighter_a_id/name, fighter_b_id/name, weight_class.
    Fighter order matches the page (first listed is A).
    """
    table = soup.find("table", class_="b-fight-details__table")
    if not table:
        return []
    tbody = table.find("tbody")
    if not tbody:
        return []

    bouts: list[dict] = []
    for row in tbody.find_all("tr"):
        fight_url = row.get("data-link", "").strip()
        if not fight_url:
            continue
        cells = row.find_all("td")
        if len(cells) < 7:
            continue

        fighter_links = cells[1].find_all("a", href=True)
        if len(fighter_links) != 2:
            continue

        def _fighter(link) -> tuple[str, str]:
            return (
                link["href"].strip().rstrip("/").split("/")[-1],
                link.get_text(strip=True),
            )

        a_id, a_name = _fighter(fighter_links[0])
        b_id, b_name = _fighter(fighter_links[1])
        weight_ps = cells[6].find_all("p")
        weight_class = (
            weight_ps[0].get_text(strip=True) if weight_ps else
            cells[6].get_text(strip=True)
        )

        bouts.append({
            "fight_id": fight_url.rstrip("/").split("/")[-1],
            "fighter_a_id": a_id,
            "fighter_a_name": a_name,
            "fighter_b_id": b_id,
            "fighter_b_name": b_name,
            "weight_class": weight_class,
        })
    return bouts
