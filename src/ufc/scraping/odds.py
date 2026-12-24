"""Moneyline odds for upcoming UFC events, from several US sportsbooks.

The odds feed covers all MMA and does not say which fights are the UFC's, so
fights are picked out by matching names and dates to the upcoming card.
"""

import logging
from datetime import date, datetime, timedelta

import requests

from ufc.scraping.fighter_match import name_key, name_words
from ufc.scraping.sources import OddsSource
from ufc.scraping.the_odds_api import TheOddsApi
from ufc.scraping.upcoming import CARD_SOURCE

logger = logging.getLogger(__name__)

ODDS_SOURCE: OddsSource = TheOddsApi()


def fetch_upcoming_odds_events(session: requests.Session, today: str) -> list[dict]:
    """UFC events on or after ``today`` (YYYY-MM-DD), soonest first: {pk, name, date, url}.

    Uses no odds credits. Listed events may not have any odds yet.
    """
    return [
        {"pk": e["event_id"], "name": e["name"], "date": e["date"], "url": e["url"]}
        for e in CARD_SOURCE.upcoming_events(session) if e["date"] >= today
    ]


def _same_person(card_name: str, feed_name: str) -> bool:
    """Same name, or one spelling with extra words ('Lance Gibson' / '... Jr.')."""
    if name_key(card_name) == name_key(feed_name):
        return True
    a, b = set(name_words(card_name)), set(name_words(feed_name))
    return min(len(a), len(b)) >= 2 and (a <= b or b <= a)


def _find_offers(bout: dict, event_date: str, feed: list[dict]) -> dict | None:
    """The feed's offers for a bout, with odds1 for fighter A and odds2 for B."""
    a, b = bout["fighter_a_name"], bout["fighter_b_name"]
    for fight in feed:
        # Start times are in UTC, which can be the day after the card's local date.
        starts = datetime.fromisoformat(fight["commence_time"]).date()
        if abs(starts - date.fromisoformat(event_date)) > timedelta(days=1):
            continue
        one, two = fight["fighter1_name"], fight["fighter2_name"]
        if _same_person(a, one) and _same_person(b, two):
            return fight["offers"]
        if _same_person(a, two) and _same_person(b, one):
            return {
                slug: {**offer, "odds1": offer["odds2"], "odds2": offer["odds1"]}
                for slug, offer in fight["offers"].items()
            }
    return None


def fetch_feed(session: requests.Session) -> list[dict]:
    """Every upcoming MMA fight's odds, for fetch_event_odds. Costs 1 credit."""
    return ODDS_SOURCE.moneylines(session)


def fetch_event_odds(session: requests.Session, event_pk: str) -> dict:
    """One event's odds, as in event_odds(). Costs 1 credit."""
    event = next(
        (e for e in fetch_upcoming_odds_events(session, "") if e["pk"] == event_pk), None
    )
    if event is None:
        return {"sportsbooks": [], "fights": []}
    return event_odds(session, event, fetch_feed(session))


def event_odds(session: requests.Session, event: dict, feed: list[dict]) -> dict:
    """The feed's odds for one of fetch_upcoming_odds_events()'s events.

    Returns ``{sportsbooks: [{slug, short_name}], fights: [...]}`` where each
    fight has fighter1_name, fighter2_name (spelled as on the card), best_odds1,
    best_odds2, is_cancelled and ``offers``: {book_slug: {odds1, odds2}}. Odds
    are American, and None when the book has no price. Bouts without odds are
    left out.
    """
    bouts = CARD_SOURCE.card(event["url"], session)
    books: dict[str, str] = {}
    fights = []
    for bout in bouts:
        offers = _find_offers(bout, event["date"], feed)
        if not offers:
            logger.info("No odds for %s vs %s", bout["fighter_a_name"], bout["fighter_b_name"])
            continue
        books.update({slug: offer["name"] for slug, offer in offers.items()})
        fights.append({
            "fighter1_name": bout["fighter_a_name"],
            "fighter2_name": bout["fighter_b_name"],
            "best_odds1": max((o["odds1"] for o in offers.values()
                               if o["odds1"] is not None), default=None),
            "best_odds2": max((o["odds2"] for o in offers.values()
                               if o["odds2"] is not None), default=None),
            "is_cancelled": False,
            "offers": {slug: {"odds1": o["odds1"], "odds2": o["odds2"]}
                       for slug, o in offers.items()},
        })
    return {
        "sportsbooks": [{"slug": s, "short_name": n}
                        for s, n in sorted(books.items(), key=lambda kv: kv[1])],
        "fights": fights,
    }
