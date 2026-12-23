"""Prediction must build exactly the row training built for the same fight.

For every past event: hide it and everything later, build the prediction lookup
table from what's left, and compare the resulting row with the training row.
This fails if a feature uses the fight's own outcome or anything after it, if
prediction misses a fighter's most recent fight, or if the two paths differ.
"""

import pandas as pd
import pytest
from conftest import make_random_raw

from ufc.features.build import (
    build_fighter_features,
    build_matchup_frame,
    load_fighter_features,
)
from ufc.features.transform import PrepParams
from ufc.modeling.predict import build_feature_row, get_fighter_by_id
from ufc.modeling.registry import ModelBundle


def _replay(fighters, fights, fight_stats, dates, tmp_path):
    frame = build_matchup_frame(fighters, fights, fight_stats)
    params = PrepParams.fit(frame, cutoff="none", seed=0)
    bundle = ModelBundle(pipeline=None, params=params, metadata={})
    expected_all = params.transform(frame)

    compared = 0
    for date in dates:
        past = fights[fights["event_date"] < date]
        lookup = build_fighter_features(
            fighters, fight_stats[fight_stats["fight_id"].isin(past["fight_id"])], past
        )
        # through the CSV, as `ufc prepare` and the app do
        lookup.to_csv(tmp_path / "fighter_features.csv", index=False)
        lookup = load_fighter_features(tmp_path)
        for i, fight in frame[frame["event_date"] == date].iterrows():
            row = build_feature_row(
                get_fighter_by_id(lookup, fight["fighter_a_id"]),
                get_fighter_by_id(lookup, fight["fighter_b_id"]),
                fight["weight_class"], bundle, event_date=str(date.date()),
            )
            pd.testing.assert_frame_equal(
                row, expected_all.loc[[i]].reset_index(drop=True), rtol=1e-9, atol=1e-9
            )
            compared += 1
    return compared


def test_prediction_row_equals_training_row(tmp_path):
    fighters, fights, stats = make_random_raw(n_fighters=30, n_events=40)
    dates = sorted(fights["event_date"].unique())[1:]  # nothing precedes the first
    assert _replay(fighters, fights, stats, dates, tmp_path) > 200


def test_replay_detects_a_stale_lookup(tmp_path, monkeypatch):
    """The replay must notice if prediction drops each fighter's last fight."""
    import ufc.features.build as build

    def stale(fight_stats, fights):
        states = build_states(fight_stats, fights)
        return states.groupby("fighter_id").nth(-2)[["fighter_id", *STATE_COLS]]

    from ufc.features.history import STATE_COLS
    from ufc.features.history import compute_fighter_states as build_states

    monkeypatch.setattr(build, "latest_fighter_states", stale)
    fighters, fights, stats = make_random_raw(n_fighters=30, n_events=10)
    dates = sorted(fights["event_date"].unique())[1:]
    with pytest.raises(AssertionError):
        _replay(fighters, fights, stats, dates, tmp_path)
