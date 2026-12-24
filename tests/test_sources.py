"""Data sources, fighter matching and the update pipeline. No network."""

import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
import requests

from ufc.scraping import odds, pipeline, upcoming
from ufc.scraping.events import parse_events_list
from ufc.scraping.fighter_match import FighterMatcher, division_for_weights
from ufc.scraping.http import get_html
from ufc.scraping.open_dataset import FILES, OpenDatasetResults, parse_results, parse_weight_class
from ufc.scraping.sources import (
    MissingKeyError,
    SourceBlockedError,
    SourceError,
    SourceFormatError,
    get,
)
from ufc.scraping.the_odds_api import TheOddsApi, parse_moneylines
from ufc.scraping.wikipedia import WikipediaCards, parse_card, parse_schedule

FIXTURES = Path(__file__).parent / "fixtures"
OLIVEIRA, LOPES = "07225ba28ae309b6", "f166e93d04a8c274"
BULLDOG, BLINDADO = "294aa73dbf37d281", "12ebd7d157e91701"


class FakeResponse:
    def __init__(self, body=b"", status=200):
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.text = self.content.decode()
        self.status_code = status

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        pass


class FakeSession:
    """Answers every GET with ``reply(url, params)`` and records the calls."""

    def __init__(self, reply):
        self.reply, self.calls = reply, []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, params, headers))
        return self.reply(url, params)


def _tables():
    return {
        name: list(csv.DictReader(open(FIXTURES / "open_dataset" / f"{name}.csv")))
        for name in FILES
    }


# ---- fighter matching --------------------------------------------------------
BRUNOS = [
    {"fighter_id": BULLDOG, "name": "Bruno Silva", "weight_lb": "125.0"},
    {"fighter_id": BLINDADO, "name": "Bruno Silva", "weight_lb": "185.0"},
]


def _match(fighter, name, weight_class=None, aliases=()):
    return FighterMatcher([{"fighter_id": "x", "weight_lb": "155", "name": fighter}],
                          aliases).match(name, weight_class)


def test_namesakes_are_told_apart_by_weight_only():
    matcher = FighterMatcher(BRUNOS)
    assert matcher.match("Bruno Silva", "Flyweight").fighter_id == BULLDOG
    assert matcher.match("Bruno Silva", "Middleweight").fighter_id == BLINDADO
    assert matcher.match("Bruno Silva").reason == "ambiguous"


def test_single_namesake_in_a_distant_division_is_not_matched():
    assert FighterMatcher(BRUNOS[:1]).match("Bruno Silva", "Middleweight").fighter_id is None


@pytest.mark.parametrize("ours, theirs", [
    ("Jan Blachowicz", "Jan Błachowicz"),
    ("Benoit Saint Denis", "Benoît Saint-Denis"),
    ("Sean O'Malley", "Sean OMalley"),
    ("JooSang Yoo", "Yoo Joo-sang"),
])
def test_spelling_variants_match(ours, theirs):
    assert _match(ours, theirs, "Lightweight").fighter_id == "x"


def test_likely_matches_are_suggested_not_used():
    for ours, theirs in [("Cam Nelson", "Cameron Nelson"),
                         ("Diego Ferreira", "Carlos Diego Ferreira")]:
        match = _match(ours, theirs, "Lightweight")
        assert (match.fighter_id, match.reason) == (None, "similar")
        assert ours in match.similar_to
    assert _match("Cam Nelson", "Jane Doe").reason == "unknown"


def test_alias_applies_to_its_weight_class():
    alias = [{"name": "Bruno Silva", "weight_class": "Bantamweight", "fighter_id": "other"}]
    matcher = FighterMatcher(BRUNOS, alias)
    assert matcher.match("Bruno Silva", "Bantamweight").fighter_id == "other"
    assert matcher.match("Bruno Silva", "Middleweight").fighter_id == BLINDADO


def test_division_for_weights_uses_the_heavier_fighter():
    assert division_for_weights([155, "145.0"]) == "Lightweight"
    assert division_for_weights([155, None]) is None


def test_shipped_aliases_are_well_formed():
    rows = list(csv.DictReader(open(Path(__file__).parents[1] / "data/fighter_aliases.csv")))
    assert rows and all(r["name"] and len(r["fighter_id"]) == 16 for r in rows)


# ---- results dataset ---------------------------------------------------------
def test_parse_weight_class():
    assert parse_weight_class("UFC Women's Flyweight Title Bout") == "Women's Flyweight"
    assert parse_weight_class("Light Heavyweight Bout") == "Light Heavyweight"
    assert parse_weight_class("UFC BMF Title Bout") is None


def test_parse_results_adds_up_rounds():
    event = parse_results(_tables()).events[0]
    assert (event["date"], event["problem"]) == ("2026-12-12", None)
    pereira = next(f for f in event["fights"] if "Pereira" in f["bout"])
    assert (pereira["method"], pereira["round"]) == ("KO/TKO", "2")

    rounds = [r for r in _tables()["ufc_fight_stats"] if r["FIGHTER"] == "Alex Pereira"]
    assert len(rounds) == 2
    corner = pereira["corners"][0]
    assert corner["result"] == "W"
    assert corner["sig_strikes"] == sum(int(r["SIG.STR."].split(" of ")[0]) for r in rounds)


def test_measurements_filed_under_the_wrong_fighter_are_ignored():
    profiles = {p["fighter_id"]: p for p in parse_results(_tables()).profiles}
    montanha = profiles["1f8cd7634e8286ff"]
    assert montanha["name"] == "Jose Montanha"
    assert montanha["dob"] is None and montanha["weight_lb"] is None
    assert profiles[OLIVEIRA]["dob"] == "1989-10-17"


@pytest.mark.parametrize("table, expected", [
    ("ufc_fight_results", "incomplete"),
    ("ufc_fight_stats", "no fight stats yet"),
])
def test_half_published_event_is_a_problem(table, expected):
    tables = _tables()
    tables[table] = tables[table][:1]
    event = parse_results(tables).events[0]
    assert expected in event["problem"]
    assert event["fights"] == []


def test_dataset_layout_change_is_reported():
    session = FakeSession(lambda url, params: FakeResponse(b"A,B\n1,2\n"))
    with pytest.raises(SourceFormatError, match="missing columns"):
        OpenDatasetResults().fetch(session, set())


# ---- update pipeline ---------------------------------------------------------
@pytest.fixture
def source(monkeypatch):
    """Point the pipeline at the fixture tables; tests may edit them first."""
    class Source:
        name = "fixture"
        tables = _tables()

        def fetch(self, session, done_ids):
            return parse_results(self.tables, done_ids)

    fake = Source()
    monkeypatch.setattr(pipeline, "RESULTS_SOURCE", fake)
    return fake


def test_scrape_new_adds_an_event_once(source, raw_dir):
    (raw_dir / "events.csv").write_text("event_id,name,date\n")
    before = len(pd.read_csv(raw_dir / "fights.csv"))
    first = pipeline.scrape_new(raw_dir, progress=lambda *a: None)
    assert (first["new_events"], first["new_fights"], first["new_stat_rows"]) == (1, 2, 4)

    fights = pd.read_csv(raw_dir / "fights.csv")
    assert len(fights) == before + 2
    bmf = fights[fights["fight_id"] == "fc11508eb5ae83b0"].iloc[0]
    assert bmf["weight_class"] == "Lightweight"  # published only as "BMF Title"
    stats = pd.read_csv(raw_dir / "fight_stats.csv")
    results = stats[stats["fight_id"] == "fc11508eb5ae83b0"].set_index("fighter_id")["result"]
    assert results.to_dict() == {OLIVEIRA: "L", LOPES: "W"}

    second = pipeline.scrape_new(raw_dir, progress=lambda *a: None)
    assert (second["new_events"], second["new_fights"]) == (0, 0)
    assert len(pd.read_csv(raw_dir / "fight_stats.csv")) == len(stats)


def test_unmatched_fighter_skips_the_event_until_an_alias_exists(source, raw_dir):
    (raw_dir / "events.csv").write_text("event_id,name,date\n")
    for row in source.tables["ufc_fighter_details"]:
        if row["LAST"] == "Pavlovich":
            row["LAST"] = "Somebody"
    before = (raw_dir / "fights.csv").read_text()
    messages = []
    summary = pipeline.scrape_new(raw_dir, progress=lambda m="", **k: messages.append(m))
    assert (summary["new_events"], summary["failed_events"]) == (0, 1)
    assert any("Sergei Pavlovich" in m and "fighter_aliases.csv" in m for m in messages)
    assert (raw_dir / "fights.csv").read_text() == before

    (raw_dir.parent / "fighter_aliases.csv").write_text(
        "name,weight_class,fighter_id\nSergei Pavlovich,,f14cf73e51b29254\n"
    )
    assert pipeline.scrape_new(raw_dir, progress=lambda *a: None)["new_events"] == 1


def test_update_profiles_fills_gaps_without_overwriting(tmp_path):
    path = tmp_path / "fighters.csv"
    pd.DataFrame([{"fighter_id": "a", "name": "A", "wins": 9, "height_in": 70, "age": 40}]
                 ).to_csv(path, index=False)
    profile = {"fighter_id": "a", "name": "Other", "nickname": None, "height_in": 60,
               "weight_lb": 155, "reach_in": None, "stance": None, "dob": "2000-06-01"}
    others = [{**profile, "fighter_id": "b"}, {**profile, "fighter_id": "c"}]
    assert pipeline.update_profiles(
        path, [profile, *others], {"b"}, date(2026, 5, 1)) == (1, 1)
    df = pd.read_csv(path).set_index("fighter_id")
    assert list(df.index) == ["a", "b"]  # "c" was not needed
    row = df.loc["a"]
    assert (row["name"], row["wins"], row["height_in"]) == ("A", 9, 70)
    assert (row["weight_lb"], row["dob"], row["age"]) == (155, "2000-06-01", 25)


# ---- upcoming cards ----------------------------------------------------------
def test_parse_schedule_needs_a_page_and_a_full_date():
    events = parse_schedule((FIXTURES / "wikipedia_schedule.txt").read_text())
    assert events == [
        {"title": "UFC Fight Night 303", "label": None, "date": "2027-03-28"},
        {"title": "UFC 337", "label": "UFC 337: Strickland vs. Imavov 2",
         "date": "2027-02-20"},
    ]
    with pytest.raises(SourceFormatError):
        parse_schedule("nothing here")


def test_parse_card():
    bouts = parse_card((FIXTURES / "wikipedia_card.txt").read_text())
    assert len(bouts) == 11
    assert bouts[0] == {"fighter_a_name": "Joshua Van", "fighter_b_name": "Manel Kape",
                        "weight_class": "Flyweight"}  # "(c)" removed
    assert bouts[1]["fighter_b_name"] == "Michael Morales"  # shown name of a piped link
    assert bouts[-1]["weight_class"] == "Women's Strawweight"  # from "Announced bouts"


def test_undecided_opponents_are_left_out():
    assert parse_card("{{MMAevent bout\n|Lightweight\n|A B\n|vs.\n|TBA\n|\n}}") == []


def _wikipedia(url, params):
    if params["action"] == "query":
        return FakeResponse({"query": {
            "redirects": [{"from": "UFC Fight Night 303", "to": "2027 in UFC"}],
            "pages": [{"title": "2027 in UFC", "pageid": 1}, {"title": "UFC 337", "pageid": 2}],
        }})
    name = "wikipedia_schedule.txt" if "page" in params else "wikipedia_card.txt"
    return FakeResponse({"parse": {"wikitext": (FIXTURES / name).read_text()}})


@pytest.fixture
def fixed_today(monkeypatch):
    class Today(date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 23)
    monkeypatch.setattr("ufc.scraping.wikipedia.date", Today)


def test_upcoming_events_skip_those_without_their_own_page(fixed_today):
    events = WikipediaCards().upcoming_events(FakeSession(_wikipedia))
    assert [(e["event_id"], e["name"]) for e in events] == [
        ("wiki-2", "UFC 337: Strickland vs. Imavov 2")]


def test_listing_events_also_loads_their_cards(fixed_today):
    calls = []

    def answer(url, params):
        calls.append(params)
        if params["action"] == "parse":
            return _wikipedia(url, params)
        text = (FIXTURES / "wikipedia_card.txt").read_text()
        return FakeResponse({"query": {"pages": [
            {"title": "UFC 337", "pageid": 2,
             "revisions": [{"slots": {"main": {"content": text}}}]}]}})

    source, session = WikipediaCards(), FakeSession(answer)
    [event] = source.upcoming_events(session)
    assert len(source.card(event["url"], session)) > 1
    assert len(calls) == 2


def test_upcoming_card_marks_unidentified_fighters(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "fighters.csv").write_text(
        "fighter_id,name,weight_lb\nid1,Joshua Van,125\nid2,Manel Kape,125\n")
    session = FakeSession(_wikipedia)
    bouts = upcoming.scrape_upcoming_card("https://en.wikipedia.org/?curid=2", session, raw)
    assert (bouts[0]["fighter_a_id"], bouts[0]["fighter_b_id"]) == ("id1", "id2")
    assert bouts[1]["fighter_a_id"] == "unknown:carlos prates"


# ---- odds --------------------------------------------------------------------
NOW = datetime(2026, 12, 23, tzinfo=timezone.utc)


def _feed():
    return json.loads((FIXTURES / "the_odds_api.json").read_text())


def test_parse_moneylines_skips_started_fights():
    fights = parse_moneylines(_feed(), NOW)
    assert "Early Starter" not in {f["fighter1_name"] for f in fights}
    van = fights[0]
    assert van["offers"]["draftkings"] == {"name": "DraftKings", "odds1": 130, "odds2": -155}
    with pytest.raises(SourceFormatError):
        parse_moneylines([{"id": "x"}], NOW)


@pytest.fixture
def odds_sources(monkeypatch):
    class Cards:
        def upcoming_events(self, session):
            return [{"event_id": "wiki-9", "url": "u", "name": "UFC 336", "date": "2027-01-30"}]

        def card(self, url, session):
            return parse_card((FIXTURES / "wikipedia_card.txt").read_text())

    class Odds:
        def moneylines(self, session):
            return parse_moneylines(_feed(), NOW)

    monkeypatch.setattr(odds, "CARD_SOURCE", Cards())
    monkeypatch.setattr(odds, "ODDS_SOURCE", Odds())


def test_event_odds_keep_only_card_fights_in_card_order(odds_sources):
    result = odds.fetch_event_odds(None, "wiki-9")
    # Left out: another promotion's fight, a replaced opponent, a rematch months away.
    assert [f["fighter1_name"] for f in result["fights"]] == ["Joshua Van", "Lance Gibson Jr."]
    van, gibson = result["fights"]
    # The feed lists Kape first, so its prices are swapped to follow the card.
    assert van["offers"]["draftkings"] == {"odds1": -155, "odds2": 130}
    assert (van["best_odds1"], van["best_odds2"]) == (-150, 130)
    assert gibson["offers"]["fanduel"] == {"odds1": 200, "odds2": None}
    assert result["sportsbooks"] == [
        {"slug": "draftkings", "short_name": "DraftKings"},
        {"slug": "fanduel", "short_name": "FanDuel"},
    ]


def test_odds_events(odds_sources):
    assert odds.fetch_upcoming_odds_events(None, "2027-01-30") == [
        {"pk": "wiki-9", "name": "UFC 336", "date": "2027-01-30", "url": "u"}]
    assert odds.fetch_upcoming_odds_events(None, "2027-01-31") == []
    assert odds.fetch_event_odds(None, "gone") == {"sportsbooks": [], "fights": []}


def test_odds_key_is_required_and_never_in_the_address(monkeypatch):
    monkeypatch.delenv("ODDS_API_KEY", raising=False)
    with pytest.raises(MissingKeyError, match="ODDS_API_KEY"):
        TheOddsApi().moneylines(None)

    monkeypatch.setenv("ODDS_API_KEY", "test-key")
    session = FakeSession(lambda u, p: FakeResponse({"error_code": "OUT_OF_USAGE_CREDITS"}, 401))
    with pytest.raises(SourceError, match="credits are used up") as err:
        TheOddsApi().moneylines(session)
    url, params, headers = session.calls[0]
    assert headers["x-api-key"] == "test-key"
    assert "test-key" not in f"{url} {params} {err.value}"


# ---- clear errors ------------------------------------------------------------
def test_http_failures_become_source_errors():
    with pytest.raises(SourceBlockedError):
        get(FakeSession(lambda u, p: FakeResponse(status=403)), "u", "Example")
    with pytest.raises(SourceError, match="slow down"):
        get(FakeSession(lambda u, p: FakeResponse(status=429)), "u", "Example")

    def offline(url, params):
        raise requests.ConnectionError
    with pytest.raises(SourceError, match="Could not reach Example"):
        get(FakeSession(offline), "u", "Example")


def test_ufcstats_block_page_and_missing_table_are_explained():
    from bs4 import BeautifulSoup

    page = FakeSession(lambda u, p: FakeResponse(b"<title>Checking your browser</title>"))
    with pytest.raises(SourceBlockedError, match="blocking automated access"):
        get_html("http://ufcstats.com", page)
    with pytest.raises(SourceFormatError, match="no events table"):
        parse_events_list(BeautifulSoup("<html></html>", "html.parser"))
