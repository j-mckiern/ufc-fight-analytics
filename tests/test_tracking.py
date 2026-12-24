import pandas as pd
import pytest

from ufc.tracking.reconcile import accuracy_summary, reconcile
from ufc.tracking.store import load_predictions, save_card, save_predictions

EVENT = {"event_id": "ev2025", "name": "UFC Test Night", "date": "2025-01-02"}


def _card_results():
    return [
        {  # f1 beat f8 at ft8 (2025-01-01) — pair matches within +/-3 days
            "status": "ok", "model_version": "v1",
            "fighter_a_id": "f8", "fighter_a_name": "Orphan Onyx",
            "fighter_b_id": "f1", "fighter_b_name": "Alpha Ape",
            "weight_class": "Lightweight", "prob_a": 0.30,
            "predicted_winner_id": "f1",
        },
        {  # f6 beat f4 at ft9 — predicted wrong
            "status": "ok", "model_version": "v1",
            "fighter_a_id": "f4", "fighter_a_name": "Bruno Silva",
            "fighter_b_id": "f6", "fighter_b_name": "Delta Dog",
            "weight_class": "Middleweight", "prob_a": 0.80,
            "predicted_winner_id": "f4",
        },
        {  # debut fighter — recorded as skipped
            "status": "skipped_debut", "reason": "No data for fighter 'f_new'",
            "fighter_a_id": "f_new", "fighter_a_name": "New Guy",
            "fighter_b_id": "f2", "fighter_b_name": "Bravo Bear",
            "weight_class": "Lightweight",
        },
    ]


@pytest.fixture
def store_path(tmp_path):
    return tmp_path / "predictions.csv"


def test_append_and_load_roundtrip(store_path):
    added = save_card(_card_results(), EVENT, store_path)
    assert added == {"added": 3, "updated": 0, "removed": 0}
    df = load_predictions(store_path)
    assert len(df) == 3
    assert set(df["status"]) == {"pending", "skipped_debut"}
    assert (df["event_id"] == "ev2025").all()
    assert df["prediction_id"].is_unique


def test_append_is_idempotent_per_pair(store_path):
    save_card(_card_results(), EVENT, store_path)
    added = save_card(_card_results(), EVENT, store_path)
    assert not any(added.values())
    # same pair with sides swapped is still a duplicate
    swapped = _card_results()[0].copy()
    swapped["fighter_a_id"], swapped["fighter_b_id"] = (
        swapped["fighter_b_id"], swapped["fighter_a_id"],
    )
    assert not any(save_card([swapped], EVENT, store_path).values())


def test_reconcile_unordered_pair_and_accuracy(store_path, raw_dir):
    save_card(_card_results(), EVENT, store_path)
    df = load_predictions(store_path)

    df, matched = reconcile(df, raw_dir)
    assert matched == 2

    hit = df[df["fighter_a_id"] == "f8"].iloc[0]
    assert hit["status"] == "reconciled"
    assert hit["actual_winner_id"] == "f1"
    assert bool(hit["correct"]) is True
    assert hit["actual_method"] == "U-DEC"

    miss = df[df["fighter_a_id"] == "f4"].iloc[0]
    assert miss["status"] == "reconciled"
    assert bool(miss["correct"]) is False

    # skipped rows untouched
    assert (df[df["fighter_a_id"] == "f_new"]["status"] == "skipped_debut").all()

    stats = accuracy_summary(df)
    assert stats["n"] == 2
    assert stats["accuracy"] == 0.5
    # brier: mean((0.30-0)^2, (0.80-0)^2)  [f8 lost, f4 lost]
    assert abs(stats["brier"] - ((0.30**2 + 0.80**2) / 2)) < 1e-12
    assert stats["by_model"]["v1"]["n"] == 2


def test_reconcile_is_idempotent(store_path, raw_dir):
    save_card(_card_results(), EVENT, store_path)
    df = load_predictions(store_path)
    df, m1 = reconcile(df, raw_dir)
    save_predictions(df, store_path)
    df2, m2 = reconcile(load_predictions(store_path), raw_dir)
    assert m2 == 0
    assert (df2["status"] == df["status"]).all()


def test_reconcile_draw_is_no_result(store_path, raw_dir):
    # rebuild the raw fixture so the draw fight (ft7) is a decided pair;
    # instead predict the actual draw pair f1 vs f4 on 2023-03-01
    draw_event = {"event_id": "evdraw", "name": "Draw Night", "date": "2023-03-01"}
    bout = [{
        "status": "ok", "model_version": "v1",
        "fighter_a_id": "f1", "fighter_a_name": "Alpha Ape",
        "fighter_b_id": "f4", "fighter_b_name": "Bruno Silva",
        "weight_class": "Catch Weight", "prob_a": 0.6,
        "predicted_winner_id": "f1",
    }]
    save_card(bout, draw_event, store_path)
    df, matched = reconcile(load_predictions(store_path), raw_dir)
    assert matched == 1
    row = df.iloc[0]
    assert row["status"] == "no_result"
    assert pd.isna(row["actual_winner_id"])
    assert accuracy_summary(df)["n"] == 0


def test_no_match_outside_date_window(store_path, raw_dir):
    far_event = {"event_id": "evfar", "name": "Far Night", "date": "2025-02-01"}
    bout = [{
        "status": "ok", "model_version": "v1",
        "fighter_a_id": "f8", "fighter_a_name": "Orphan Onyx",
        "fighter_b_id": "f1", "fighter_b_name": "Alpha Ape",
        "weight_class": "Lightweight", "prob_a": 0.3,
        "predicted_winner_id": "f1",
    }]
    save_card(bout, far_event, store_path)
    df, matched = reconcile(load_predictions(store_path), raw_dir)
    assert matched == 0
    assert (df["status"] == "pending").all()


def _saved(path):
    return load_predictions(path).set_index("fighter_a_id").to_dict("index")


def test_picks_refresh_before_event_day(store_path):
    save_card(_card_results(), EVENT, store_path, today="2024-12-01")
    before = _saved(store_path)

    card = _card_results()
    # The first bout is now listed the other way round, with a new probability.
    card[0] |= {"fighter_a_id": "f1", "fighter_a_name": "Alpha Ape",
                "fighter_b_id": "f8", "fighter_b_name": "Orphan Onyx",
                "prob_a": 0.60, "model_version": "v2"}
    card[2] |= {"status": "ok", "prob_a": 0.55, "predicted_winner_id": "f_new"}
    del card[1]
    counts = save_card(card, EVENT, store_path, today="2024-12-31")
    assert counts == {"added": 0, "updated": 2, "removed": 1}

    after = _saved(store_path)
    assert set(after) == {"f8", "f_new"}
    assert after["f8"]["prob_a"] == pytest.approx(0.40)  # still in the saved A/B order
    assert after["f8"]["model_version"] == "v2"
    assert after["f8"]["prediction_id"] == before["f8"]["prediction_id"]
    assert after["f_new"]["status"] == "pending"
    assert not any(save_card(card, EVENT, store_path, today="2024-12-31").values())


@pytest.mark.parametrize("today", ["2025-01-02", "2025-01-05"])
def test_picks_are_locked_from_event_day(store_path, today):
    save_card(_card_results(), EVENT, store_path, today="2024-12-01")
    before = store_path.read_bytes()
    card = _card_results()[:2]
    card[0]["prob_a"] = 0.9
    assert not any(save_card(card, EVENT, store_path, today=today).values())
    # Moving the date later does not reopen picks that were already locked.
    moved = {**EVENT, "date": "2025-02-01"}
    assert not any(save_card(card, moved, store_path, today=today).values())
    assert store_path.read_bytes() == before


def test_a_nearly_empty_card_page_removes_nothing(store_path):
    save_card(_card_results(), EVENT, store_path, today="2024-12-01")
    counts = save_card(_card_results()[:1], EVENT, store_path, today="2024-12-02")
    assert counts["removed"] == 0
    assert len(load_predictions(store_path)) == 3
