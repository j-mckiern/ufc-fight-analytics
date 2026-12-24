"""Matchup table construction: A/B assignment and joining both fighters' data."""

import numpy as np
import pandas as pd

from ufc.config import SEED
from ufc.features.history import STATE_COLS

# Profile fields that don't change with results. The profile's career averages
# (slpm, td_avg, ...) and listed weight are scrape-time values: on a historical
# row they describe the fighter's future, so they must never become features.
PROFILE_COLS = ["height_in", "reach_in", "stance", "dob", "age"]

SIDE_COLS = PROFILE_COLS + STATE_COLS


def build_matchups(
    fight_stats_clean: pd.DataFrame, fights_clean: pd.DataFrame
) -> pd.DataFrame:
    """One row per fight with winner_id/loser_id, event_date, and weight_class."""
    winners = fight_stats_clean[fight_stats_clean["result"] == "W"][
        ["fight_id", "fighter_id"]
    ].rename(columns={"fighter_id": "winner_id"})
    losers = fight_stats_clean[fight_stats_clean["result"] == "L"][
        ["fight_id", "fighter_id"]
    ].rename(columns={"fighter_id": "loser_id"})
    return winners.merge(losers, on="fight_id").merge(
        fights_clean[["fight_id", "event_date", "weight_class"]], on="fight_id"
    )


def assign_ab(matchups: pd.DataFrame, seed: int = SEED) -> pd.DataFrame:
    """Randomly assign winner/loser to A/B positions to avoid positional bias.

    target = 1 if fighter A won, 0 if fighter B won (~0.5 balance).
    """
    matchups = matchups.copy()
    rng = np.random.default_rng(seed)
    swap = rng.random(len(matchups)) > 0.5

    matchups["fighter_a_id"] = np.where(swap, matchups["winner_id"], matchups["loser_id"])
    matchups["fighter_b_id"] = np.where(swap, matchups["loser_id"], matchups["winner_id"])
    matchups["target"] = np.where(matchups["fighter_a_id"] == matchups["winner_id"], 1, 0)
    return matchups.drop(columns=["winner_id", "loser_id"])


def merge_matchup_features(
    matchups: pd.DataFrame,
    fighters: pd.DataFrame,
    fighter_hist: pd.DataFrame,
) -> pd.DataFrame:
    """Attach each fighter's profile and pre-fight state as *_a / *_b columns."""
    profiles = fighters[["fighter_id", *PROFILE_COLS]]
    sides = fighter_hist.merge(profiles, on="fighter_id", how="left")
    dataset = matchups
    for s in ("a", "b"):
        dataset = dataset.merge(
            sides.rename(
                columns={"fighter_id": f"fighter_{s}_id"}
                | {c: f"{c}_{s}" for c in SIDE_COLS}
            ),
            on=["fight_id", f"fighter_{s}_id"],
            how="left",
            validate="one_to_one",
        )
    return dataset


def single_matchup(
    fighter_a: pd.Series, fighter_b: pd.Series, event_date, weight_class: str | None
) -> pd.DataFrame:
    """The same row shape as merge_matchup_features, from two lookup rows."""
    row = {"event_date": pd.Timestamp(event_date), "weight_class": weight_class or "Other"}
    for s, fighter in (("a", fighter_a), ("b", fighter_b)):
        row |= {f"{c}_{s}": fighter[c] for c in SIDE_COLS}
    return pd.DataFrame([row])
