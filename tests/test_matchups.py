import numpy as np
import pandas as pd

from ufc.features.build import build_matchup_frame
from ufc.features.cleaning import clean_fight_data
from ufc.features.matchups import assign_ab, build_matchups


def test_target_marks_winner(fights_df, fight_stats_df):
    fights_clean, stats_clean = clean_fight_data(fights_df, fight_stats_df)
    matchups = build_matchups(stats_clean, fights_clean)
    winners = dict(zip(matchups["fight_id"], matchups["winner_id"]))

    assigned = assign_ab(matchups, seed=0)
    for _, row in assigned.iterrows():
        expected = 1 if row["fighter_a_id"] == winners[row["fight_id"]] else 0
        assert row["target"] == expected
        assert {row["fighter_a_id"], row["fighter_b_id"]} >= {winners[row["fight_id"]]}


def test_frame_has_one_row_per_decisive_fight(fighters_df, fights_df, fight_stats_df):
    frame = build_matchup_frame(fighters_df, fights_df, fight_stats_df)
    # ft6 (DQ) and ft7 (draw) are not targets
    assert sorted(frame["fight_id"]) == ["ft1", "ft2", "ft3", "ft4", "ft5", "ft8", "ft9"]


def test_frame_has_no_scrape_time_career_stats(fighters_df, fights_df, fight_stats_df):
    """Changing every scrape-time profile stat must not change a training row."""
    altered = fighters_df.copy()
    leaky = ["wins", "losses", "weight_lb", "slpm", "str_acc_dec", "sapm",
             "str_def_dec", "td_avg", "td_acc_dec", "td_def_dec", "sub_avg"]
    altered[leaky] = np.arange(len(altered) * len(leaky)).reshape(-1, len(leaky))
    pd.testing.assert_frame_equal(
        build_matchup_frame(fighters_df, fights_df, fight_stats_df),
        build_matchup_frame(altered, fights_df, fight_stats_df),
    )
