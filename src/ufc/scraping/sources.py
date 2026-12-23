"""What a data source must provide, and the errors it may raise.

Each kind of data has one source, chosen where it is used: results in
``pipeline.py``, cards in ``upcoming.py`` and odds in ``odds.py``. To replace a
source, write another class with the same methods and change that one line.
"""

from dataclasses import dataclass
from typing import Protocol

import requests

USER_AGENT = "ufc-stats-client/1.0 (python-requests)"
TIMEOUT = 60


class SourceError(RuntimeError):
    """A data source could not give us usable data. The message is for people."""


class SourceBlockedError(SourceError):
    """The site refuses automated access. Do not retry or work around it."""


class SourceFormatError(SourceError):
    """The source answered, but not in the shape we expect."""


class MissingKeyError(SourceError):
    """The source needs an API key that is not set."""


@dataclass
class Results:
    """Completed events, as published by a results source.

    events:   {event_id, name, date, fights}. ``fights`` is a list of
              {fight_id, weight_class, method, round, corners}, and each of the
              two corners is {name, result} plus the fight_stats.csv numbers.
              ``problem`` says why an event cannot be used yet, else None.
    profiles: {fighter_id, name, nickname, height_in, weight_lb, reach_in,
              stance, dob}.
    """

    events: list[dict]
    profiles: list[dict]


class ResultsSource(Protocol):
    name: str

    def fetch(self, session: requests.Session, done_ids: set[str]) -> Results:
        """Everything except the events in ``done_ids``."""


class CardSource(Protocol):
    name: str

    def upcoming_events(self, session: requests.Session) -> list[dict]:
        """Soonest first: {event_id, url, name, date}."""

    def card(self, event_url: str, session: requests.Session) -> list[dict]:
        """Bouts: {fighter_a_name, fighter_b_name, weight_class}."""


class OddsSource(Protocol):
    name: str

    def moneylines(self, session: requests.Session) -> list[dict]:
        """Upcoming fights: {fighter1_name, fighter2_name, commence_time, offers}.

        ``offers`` maps a book slug to {name, odds1, odds2} in American odds.
        """


def get(session: requests.Session, url: str, source: str, **kwargs) -> requests.Response:
    """GET a URL, turning network and HTTP failures into a SourceError."""
    headers = {"User-Agent": USER_AGENT, **kwargs.pop("headers", {})}
    try:
        resp = session.get(url, headers=headers, timeout=TIMEOUT, **kwargs)
    except requests.RequestException as exc:
        raise SourceError(f"Could not reach {source} ({type(exc).__name__}).") from exc
    if resp.status_code == 403:
        raise SourceBlockedError(f"{source} refused the request (HTTP 403).")
    if resp.status_code == 429:
        raise SourceError(f"{source} asked us to slow down. Try again in a few minutes.")
    if resp.status_code != 200:
        raise SourceError(f"{source} returned HTTP {resp.status_code}.")
    return resp
