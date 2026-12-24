import numpy as np
import pandas as pd

from ufc.features.history import (
    ELO_K,
    ELO_START,
    STATE_COLS,
    compute_fighter_history,
    latest_fighter_states,
)


def _row(hist, fighter_id, fight_id):
    return hist[(hist["fighter_id"] == fighter_id) & (hist["fight_id"] == fight_id)].iloc[0]


def test_debut_fight_has_zero_history(fights_df, fight_stats_df):
    first = _row(compute_fighter_history(fight_stats_df, fights_df), "f1", "ft1")
    assert first["hist_fights"] == 0
    assert first["hist_minutes"] == 0
    assert first["hist_elo"] == ELO_START
    assert pd.isna(first["hist_last_date"])


def test_history_counts_prior_fights_only(fights_df, fight_stats_df):
    # f1 before ft8: ft1 (W, decision), ft3 (W, submission in round 2), ft7 (draw)
    ft8 = _row(compute_fighter_history(fight_stats_df, fights_df), "f1", "ft8")
    assert ft8["hist_fights"] == 3
    assert ft8["hist_wins"] == 2
    assert ft8["hist_losses"] == 0
    assert ft8["hist_finish_wins"] == 1
    assert ft8["hist_sig"] == 50 + 40 + 33
    assert ft8["hist_sig_att"] == 100 + 80 + 70
    assert ft8["hist_minutes"] == 15 + 7.5 + 15
    assert ft8["hist_last_date"] == pd.Timestamp("2023-03-01")


def test_defensive_totals_come_from_opponents(fights_df, fight_stats_df):
    ft8 = _row(compute_fighter_history(fight_stats_df, fights_df), "f1", "ft8")
    assert ft8["hist_opp_sig"] == 30 + 25 + 31
    assert ft8["hist_opp_td_att"] == 2 + 1 + 1
    assert ft8["hist_opp_ctrl_min"] == (60 + 20 + 95) / 60


def test_elo_is_zero_sum_and_uses_pre_fight_ratings(fights_df, fight_stats_df):
    hist = compute_fighter_history(fight_stats_df, fights_df)
    # ft1 and ft2 are both between debutants, so each winner gains K/2
    assert _row(hist, "f1", "ft3")["hist_elo"] == ELO_START + ELO_K / 2
    assert _row(hist, "f3", "ft3")["hist_elo"] == ELO_START + ELO_K / 2

    latest = latest_fighter_states(fight_stats_df, fights_df)
    assert np.isclose(latest["hist_elo"].mean(), ELO_START)


def test_latest_state_includes_most_recent_fight(fights_df, fight_stats_df):
    latest = latest_fighter_states(fight_stats_df, fights_df).set_index("fighter_id")
    assert latest.loc["f1", "hist_fights"] == 4
    assert latest.loc["f1", "hist_wins"] == 3
    assert latest.loc["f1", "hist_last_date"] == pd.Timestamp("2025-01-01")


def test_same_day_fights_do_not_see_each_other():
    """One-night tournaments: the order of a day's fights is unknown."""
    fights = pd.DataFrame(
        {"fight_id": ["a", "b", "c"], "method": "SUB", "round": 1,
         "event_date": pd.to_datetime(["1994-01-01", "1994-01-01", "1995-01-01"])}
    )
    stats = pd.DataFrame(
        [["a", "x", "W"], ["a", "y", "L"], ["b", "x", "W"], ["b", "z", "L"],
         ["c", "x", "W"], ["c", "y", "L"]],
        columns=["fight_id", "fighter_id", "result"],
    ).assign(sig_strikes=1, sig_attempted=2, td=0, td_attempted=0,
             sub_attempts=0, control_time=0)
    hist = compute_fighter_history(stats, fights)
    assert _row(hist, "x", "a")["hist_fights"] == 0
    assert _row(hist, "x", "b")["hist_fights"] == 0
    assert _row(hist, "x", "c")["hist_fights"] == 2


def test_past_history_unchanged_by_future_fights(fights_df, fight_stats_df):
    full = compute_fighter_history(fight_stats_df, fights_df)
    past = fights_df[fights_df["event_date"] < "2024-01-01"]
    partial = compute_fighter_history(
        fight_stats_df[fight_stats_df["fight_id"].isin(past["fight_id"])], past
    )
    key = ["fighter_id", "fight_id"]
    expected = partial[key].merge(full, on=key)
    pd.testing.assert_frame_equal(partial[key + STATE_COLS], expected[key + STATE_COLS])
