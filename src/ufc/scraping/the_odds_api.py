"""Odds source: The Odds API (the-odds-api.com), free plan.

One call costs 1 of the plan's 500 monthly credits and returns every upcoming
MMA fight, not only the UFC's. The key is read from ODDS_API_KEY and sent as a
header, so it never appears in an address or an error message. The terms allow
storing and displaying the odds but not offering them as downloadable files.
"""

import os
from datetime import datetime, timezone

import requests

from ufc.scraping.sources import (
    TIMEOUT,
    USER_AGENT,
    MissingKeyError,
    SourceError,
    SourceFormatError,
)

API_URL = "https://api.the-odds-api.com/v4/sports/mma_mixed_martial_arts/odds"
KEY_VARIABLE = "ODDS_API_KEY"

_ERRORS = {
    "INVALID_KEY": f"the key in {KEY_VARIABLE} is not valid",
    "DEACTIVATED_KEY": f"the key in {KEY_VARIABLE} has been deactivated",
    "OUT_OF_USAGE_CREDITS": "this month's credits are used up",
    "EXCEEDED_FREQ_LIMIT": "too many requests at once; try again in a minute",
}


def _error_code(resp: requests.Response) -> str:
    try:
        return str(resp.json().get("error_code", ""))
    except (ValueError, AttributeError):
        return ""


def parse_moneylines(events: list[dict], now: datetime) -> list[dict]:
    """Fights that have not started, each with every book's two prices."""
    fights = []
    try:
        for event in events:
            starts = datetime.fromisoformat(event["commence_time"])
            if starts <= now:
                continue  # prices during a fight are not comparable
            one, two = event["home_team"], event["away_team"]
            offers = {}
            for book in event["bookmakers"]:
                market = next((m for m in book["markets"] if m["key"] == "h2h"), None)
                if market is None:
                    continue
                prices = {o["name"]: o["price"] for o in market["outcomes"]}
                offers[book["key"]] = {
                    "name": book["title"], "odds1": prices.get(one), "odds2": prices.get(two),
                }
            fights.append({"fighter1_name": one, "fighter2_name": two,
                           "commence_time": event["commence_time"], "offers": offers})
    except (KeyError, TypeError, ValueError) as exc:
        raise SourceFormatError("The Odds API's reply was not in the expected format.") from exc
    return fights


class TheOddsApi:
    name = "The Odds API"

    def moneylines(self, session: requests.Session) -> list[dict]:
        key = os.environ.get(KEY_VARIABLE, "").strip()
        if not key:
            raise MissingKeyError(
                f"Betting odds need a free key from the-odds-api.com. "
                f"Set it as the environment variable {KEY_VARIABLE}."
            )
        try:
            resp = session.get(
                API_URL,
                params={"regions": "us", "markets": "h2h", "oddsFormat": "american"},
                headers={"User-Agent": USER_AGENT, "x-api-key": key},
                timeout=TIMEOUT,
            )
        except requests.RequestException as exc:
            raise SourceError(f"Could not reach {self.name} ({type(exc).__name__}).") from exc
        if resp.status_code != 200:
            code = _error_code(resp)
            reason = _ERRORS.get(code, f"HTTP {resp.status_code} {code}".strip())
            raise SourceError(f"{self.name} did not return odds: {reason}.")
        try:
            events = resp.json()
        except ValueError as exc:
            raise SourceFormatError(f"{self.name}'s reply was not JSON.") from exc
        return parse_moneylines(events, datetime.now(timezone.utc))
