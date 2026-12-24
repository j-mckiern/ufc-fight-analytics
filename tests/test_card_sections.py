from pathlib import Path

import pandas as pd

from ufc.scraping.card_sections import match_sections, parse_sections
from ufc.tracking.section_store import load_sections, update_sections

PAGE = (Path(__file__).parent / "fixtures" / "wikipedia_sections.txt").read_text()


class Session:
    """Answers every request with the given wikitext pages."""

    def __init__(self, *pages):
        self.pages, self.calls = pages, []

    def get(self, url, params, timeout):
        self.calls.append(params)
        return self

    def raise_for_status(self):
        pass

    def json(self):
        return {"query": {"pages": [
            {"revisions": [{"slots": {"main": {"content": p}}}]} for p in self.pages]}}


def rows(*names, date="2026-07-11"):
    return pd.DataFrame([
        {"prediction_id": f"p{i}", "event_id": "e1", "event_name": "UFC 329: A vs. B",
         "event_date": date, "fighter_a_name": a, "fighter_b_name": b}
        for i, (a, b) in enumerate(names)])


def test_parse_real_page():
    sections = [b["section"] for b in parse_sections(PAGE)]
    assert sections == ["main"] * 5 + ["prelims"] * 4 + ["early_prelims"] * 5


def test_names_match_across_spellings():
    ours = [("Cody Garbrandt", "Adrian Yanez"), ("Ryan Gandra", "Zach Reese"),
            ("Conor McGregor", "Late Replacement"), ("Nobody Known", "Someone Else")]
    assert match_sections(ours, parse_sections(PAGE)) == [
        "prelims", "early_prelims", "main", None]


def test_card_not_split_yet_has_no_sections():
    page = PAGE.replace("Main card", "Fight card").split("{{MMAevent card|Prelim")[0]
    assert parse_sections(page) == []


def test_sections_are_saved_and_past_cards_looked_up_once(tmp_path):
    path = tmp_path / "card_sections.csv"
    card = rows(("Conor McGregor", "Max Holloway"), ("Cody Garbrandt", "Adrian Yanez"))
    session = Session("another page", PAGE)
    assert update_sections(card, session, "2026-12-01", path) == 2
    assert load_sections(path) == {"p0": "main", "p1": "prelims"}
    assert update_sections(card, session, "2026-12-01", path) == 0
    assert len(session.calls) == 1
    # An upcoming card can still be reshuffled, so it is looked up again.
    update_sections(card, session, "2026-07-01", path)
    assert len(session.calls) == 2


def test_a_page_with_few_of_the_fights_is_ignored(tmp_path):
    path = tmp_path / "card_sections.csv"
    card = rows(("Conor McGregor", "Max Holloway"), ("X Y", "Z W"), ("Q R", "S T"))
    assert update_sections(card, Session(PAGE), "2026-12-01", path) == 0
    assert not path.exists()


def test_wikipedia_events_share_one_request(tmp_path):
    class Pages(Session):
        def json(self):
            return {"query": {"pages": [
                {"pageid": n, "revisions": [{"slots": {"main": {"content": PAGE}}}]}
                for n in (1, 2)]}}

    card = rows(("Conor McGregor", "Max Holloway"), ("Cody Garbrandt", "Adrian Yanez"))
    both = pd.concat([card.assign(event_id=f"wiki-{n}", prediction_id=[f"{n}a", f"{n}b"])
                      for n in (1, 2)])
    session = Pages()
    assert update_sections(both, session, "2026-07-01", tmp_path / "s.csv") == 4
    assert [c["pageids"] for c in session.calls] == ["1|2"]
