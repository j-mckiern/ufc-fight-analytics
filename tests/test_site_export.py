import json
import subprocess
import sys

import pandas as pd
import pytest
from jsonschema import ValidationError

from conftest import write_raw_dir
from ufc.features.build import build_training_data, load_fighter_features, save_prepared
from ufc.modeling.predict import FighterNotFoundError, predict_card
from ufc.modeling.registry import load_model_bundle
from ufc.modeling.train import train_and_save
from ufc.site.export import StaleDataError, _evaluation, export_site, validate
from ufc.site.matchup import matchup_response, shared_weight_class
from ufc.tracking.odds_store import append_odds, find_odds_event, load_odds
from ufc.tracking.reconcile import reconcile
from ufc.tracking.store import (
    save_card,
    load_predictions,
    next_event_rows,
    save_predictions,
)

TODAY = "2025-02-01"
PAST = {"event_id": "past", "name": "Past Night", "date": "2025-01-01"}
NEXT = {"event_id": "next", "name": "Next Night", "date": "2025-02-08"}
LATER = {"event_id": "later", "name": "Later Night", "date": "2025-03-08"}


def _bout(a, name_a, b, name_b, wc="Lightweight"):
    return {"fighter_a_id": a, "fighter_a_name": name_a,
            "fighter_b_id": b, "fighter_b_name": name_b, "weight_class": wc}


@pytest.fixture(scope="module")
def store(tmp_path_factory):
    root = tmp_path_factory.mktemp("site")
    data_dir, model_dir = root / "data", root / "models" / "current"
    raw = write_raw_dir(data_dir / "raw")
    data = build_training_data(raw_dir=raw, cutoff="2024-01-01")
    save_prepared(data, data_dir / "prepared")
    train_and_save(data, model_dir=model_dir, archive_dir=root / "models" / "archive")

    bundle = load_model_bundle(model_dir)
    features = load_fighter_features(data_dir / "prepared")
    path = data_dir / "predictions.csv"
    cards = [
        (PAST, [_bout("f4", "Bruno Silva", "f6", "Delta Dog", "Middleweight")]),
        (LATER, [_bout("f3", "Bruno Silva", "f5", "Charlie Cat")]),
        (NEXT, [_bout("f1", "Alpha Ape", "f2", "Bravo Bear"),
                _bout("f_new", "New Guy", "f3", "Bruno Silva")]),
    ]
    for event, bouts in cards:
        save_card(
            predict_card(bundle, features, bouts, event["date"]), event, path, TODAY)
    save_predictions(reconcile(load_predictions(path), raw)[0], path)

    # The feed lists this fight in the opposite corner order.
    odds = {
        "sportsbooks": [{"slug": "dk", "short_name": "DraftKings"},
                        {"slug": "fd", "short_name": "FanDuel"}],
        "fights": [{"fighter1_name": "Bravo Bear", "fighter2_name": "Alpha Ape",
                    "is_cancelled": False,
                    "offers": {"dk": {"odds1": -220, "odds2": 180},
                               "fd": {"odds1": -200, "odds2": None}}}],
    }
    rows = next_event_rows(load_predictions(path), TODAY)
    assert append_odds(rows, odds, data_dir / "odds.csv") == 1
    return root, data_dir, model_dir


@pytest.fixture(scope="module")
def exported(store):
    root, data_dir, model_dir = store
    export_site(root / "out", data_dir, model_dir, today=TODAY)
    return root / "out"


def _read(out, name):
    return json.loads((out / "v1" / f"{name}.json").read_text())


def test_manifest_lists_every_file(exported):
    manifest = _read(exported, "manifest")
    on_disk = {p.name for p in (exported / "v1").iterdir()}
    assert set(manifest["files"]) | {"manifest.json"} == on_disk
    assert manifest["data_through"] == "2025-01-01"


def test_next_event_is_the_soonest_with_fight_detail(exported):
    event = _read(exported, "next_event")["event"]
    assert event["id"] == "next"
    known, debut = event["bouts"]
    assert known["status"] == "predicted" and 0 <= known["prob_a"] <= 1
    fights = known["fighter_a"]["recent_fights"]
    assert [f["date"] for f in fights] == sorted((f["date"] for f in fights), reverse=True)
    assert len(fights) == 4  # f1's four fights, including the draw
    assert {f["result"] for f in fights} == {"W", "D"}

    assert debut["status"] == "no_prediction" and debut["prob_a"] is None
    assert debut["fighter_a"]["name"] == "New Guy"
    assert debut["fighter_a"]["wins"] is None


def test_value_bets_keep_corner_orientation(exported):
    value = _read(exported, "value_bets")
    assert value["event"]["id"] == "next"
    assert value["books"] == [{"id": "dk", "name": "DraftKings"}]
    [bout] = value["bouts"]
    [offer] = bout["offers"]
    assert offer["side_a"]["odds"] == 180 and offer["side_b"]["odds"] == -220
    edge = bout["prob_a"] - 100 / 280
    assert offer["side_a"]["edge"] == pytest.approx(edge, abs=1e-3)
    if offer["value_side"]:
        assert offer[f"side_{offer['value_side']}"]["ev"] > 0


def test_latest_odds_capture_wins(store, tmp_path):
    root, data_dir, model_dir = store
    copy = tmp_path / "data"
    import shutil
    shutil.copytree(data_dir, copy)
    newer = load_odds(copy / "odds.csv").assign(
        captured_at="2099-01-01T00:00:00+00:00", odds_a=150)
    pd.concat([load_odds(copy / "odds.csv"), newer]).to_csv(
        copy / "odds.csv", index=False)
    export_site(tmp_path / "out", copy, model_dir, today=TODAY)
    [bout] = _read(tmp_path / "out", "value_bets")["bouts"]
    assert [o["side_a"]["odds"] for o in bout["offers"]] == [150]


def test_cards_cover_every_saved_event(exported):
    cards = _read(exported, "cards")["cards"]
    assert [c["id"] for c in cards] == ["later", "next", "past"]
    priced, debut = cards[1]["bouts"]
    assert priced["odds"] == [{"book": "DraftKings", "odds_a": 180, "odds_b": -220}]
    assert priced["result"] is None
    assert priced["section"] is None
    assert debut["status"] == "no_prediction" and debut["odds"] == []

    [finished] = cards[2]["bouts"]
    assert finished["status"] == "predicted" and finished["prob_a"] is not None
    assert finished["result"]["winner_id"] == "f6"
    # A past card shows only what was known going in, never its own result.
    for side in ("fighter_a", "fighter_b"):
        assert all(f["date"] < PAST["date"] for f in finished[side]["recent_fights"])


def test_model_evaluation_prefers_walk_forward():
    metrics = {"lr": {"accuracy": 0.7}}
    meta = {"model_name": "lr", "metrics": metrics, "test_rows": 80, "cutoff": "2025-01-01"}
    assert _evaluation(meta) == {"method": "holdout", "accuracy": 0.7, "fights": 80,
                                 "from": "2025-01-01", "to": None}
    meta["walk_forward"] = {
        "folds": [{"start": "2023-01-01", "end": "2024-01-01", "n": 30},
                  {"start": "2024-01-01", "end": "2025-01-01", "n": 40}],
        "pooled": {"lr": {"accuracy": 0.6}}}
    assert _evaluation(meta) == {"method": "walk_forward", "accuracy": 0.6, "fights": 70,
                                 "from": "2023-01-01", "to": "2025-01-01"}


def test_results_track_record(exported):
    results = _read(exported, "results")
    assert results["summary"]["scored"] == 1
    assert results["pending"] == 2
    [event] = results["events"]
    assert event["bouts"][0]["actual_winner_id"] == "f6"
    assert isinstance(event["bouts"][0]["correct"], bool)


def test_no_upcoming_event_is_null_not_an_error(store, tmp_path):
    _, data_dir, model_dir = store
    export_site(tmp_path, data_dir, model_dir, today="2026-01-01")
    assert _read(tmp_path, "next_event")["event"] is None
    assert _read(tmp_path, "value_bets") == {
        "schema_version": 1, "event": None, "captured_at": None,
        "books": [], "bouts": []}


def test_stale_data_stops_the_export(store, tmp_path):
    _, data_dir, model_dir = store
    with pytest.raises(StaleDataError):
        export_site(tmp_path / "out", data_dir, model_dir, today=TODAY,
                    max_data_age_days=30)
    assert not (tmp_path / "out").exists()


def test_contract_rejects_unknown_and_missing_fields(exported):
    document = _read(exported, "results")
    with pytest.raises(ValidationError):
        validate("results", {**document, "extra": 1})
    del document["pending"]
    with pytest.raises(ValidationError):
        validate("results", document)


def test_matchup_runtime_agrees_with_the_card(exported):
    runtime = exported / "matchup"
    bundle = load_model_bundle(runtime)
    features = pd.read_csv(runtime / "fighter_features.csv")
    card = _read(exported, "next_event")["event"]
    recent = json.loads((runtime / "recent_fights.json").read_text())
    response = matchup_response(
        bundle, features, "f1", "f2", "Lightweight", card["date"], recent)
    validate("matchup", response)
    assert response["prob_a"] == card["bouts"][0]["prob_a"]
    assert response["fighter_a"]["recent_fights"] == recent["f1"]
    assert "scikit-learn==" in (runtime / "requirements.txt").read_text()


def test_matchup_rejects_bad_requests(store):
    _, data_dir, model_dir = store
    bundle = load_model_bundle(model_dir)
    features = load_fighter_features(data_dir / "prepared")
    with pytest.raises(ValueError):
        matchup_response(bundle, features, "f1", "f1")
    with pytest.raises(ValueError):
        matchup_response(bundle, features, "f1", "f2", "Not A Class")
    with pytest.raises(FighterNotFoundError):
        matchup_response(bundle, features, "f1", "nobody")


def test_shared_weight_class(store):
    bundle = load_model_bundle(store[2])
    recent = {"a": [{"weight_class": "Lightweight"}], "b": [{"weight_class": "Lightweight"}],
              "c": [{"weight_class": "Middleweight"}]}
    assert shared_weight_class(bundle, recent, "a", "b") == "Lightweight"
    assert shared_weight_class(bundle, recent, "a", "c") is None
    assert shared_weight_class(bundle, recent, "a", "unknown") is None


def test_matchup_module_needs_only_runtime_packages():
    """The site's function does not install the package's other dependencies."""
    heavy = ["streamlit", "jupyter", "matplotlib", "seaborn", "bs4", "requests",
             "jsonschema"]
    code = ("import sys, ufc.site.matchup; "
            f"print([m for m in {heavy} if m in sys.modules])")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True,
                         text=True, check=True)
    assert out.stdout.strip() == "[]"


def test_find_odds_event_tolerates_one_day():
    events = [{"date": "2025-02-07"}, {"date": "2025-02-15"}]
    assert find_odds_event(events, "2025-02-08") == events[0]
    assert find_odds_event(events, "2025-02-11") is None
    assert find_odds_event([], "2025-02-08") is None


def test_save_odds_command(store, tmp_path, monkeypatch, capsys):
    """Offline run of the CLI glue: next saved event -> feed event -> odds.csv."""
    import datetime
    import shutil

    from ufc import cli, config
    from ufc.scraping import odds as feed

    class FixedDate(datetime.date):
        @classmethod
        def today(cls):
            return cls.fromisoformat(TODAY)

    data_dir = tmp_path / "data"
    shutil.copytree(store[1], data_dir)
    (data_dir / "odds.csv").unlink()
    monkeypatch.setattr(datetime, "date", FixedDate)
    monkeypatch.setattr(config, "DATA_DIR", data_dir)
    monkeypatch.setattr(config, "PREDICTIONS_CSV", data_dir / "predictions.csv")
    credits = []
    monkeypatch.setattr(feed, "fetch_feed", lambda session: credits.append(1) or [])
    monkeypatch.setattr(feed, "fetch_upcoming_odds_events", lambda session, today: [
        {"pk": 7, "name": "Next Night", "date": NEXT["date"]},
        {"pk": 8, "name": "Later Night", "date": LATER["date"]}])
    monkeypatch.setattr(feed, "event_odds", lambda session, event, feed: {
        "sportsbooks": [{"slug": "dk", "short_name": "DraftKings"}],
        "fights": [{"fighter1_name": "Alpha Ape", "fighter2_name": "Bravo Bear",
                    "is_cancelled": False,
                    "offers": {"dk": {"odds1": 120, "odds2": -140}}}]})
    cli.cmd_save_odds(None)
    out = capsys.readouterr().out
    assert "Saved 1 prices" in out and LATER["name"] in out
    assert len(credits) == 1
    [row] = load_odds(data_dir / "odds.csv").to_dict("records")
    assert (row["odds_a"], row["odds_b"]) == (120, -140)
