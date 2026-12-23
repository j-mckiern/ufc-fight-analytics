"""Per-fighter career state computed from fights only, never from profiles.

`compute_fighter_states` is the single source of history: one row per fighter
per date fought, holding running totals *after* that date. Training reads the
state from before each fight (`compute_fighter_history`), prediction reads the
latest state, which includes the most recent fight (`latest_fighter_states`).
Because both come from the same table, the two can't drift apart.

States advance per date, not per fight: early events were one-night
tournaments, and the data doesn't say in which order a day's fights happened.
"""

import numpy as np
import pandas as pd

ELO_START = 1500.0
# Chosen from 20/40/80 on walk-forward folds that end before the April 2025 cutoff.
ELO_K = 80.0
ROUND_MINUTES = 5.0

FINISH_METHODS = ["KO/TKO", "SUB"]

# Running totals, summed over a fighter's past fights.
TOTAL_COLS = [
    "hist_fights",
    "hist_wins",
    "hist_losses",
    "hist_finish_wins",
    "hist_ko_losses",
    "hist_minutes",
    "hist_sig",
    "hist_sig_att",
    "hist_opp_sig",
    "hist_opp_sig_att",
    "hist_td",
    "hist_td_att",
    "hist_opp_td",
    "hist_opp_td_att",
    "hist_sub_att",
    "hist_ctrl_min",
    "hist_opp_ctrl_min",
]
STATE_COLS = TOTAL_COLS + ["hist_elo", "hist_last_date"]

_STAT_SOURCES = {
    "sig": "sig_strikes",
    "sig_att": "sig_attempted",
    "td": "td",
    "td_att": "td_attempted",
}


def _per_fight_rows(fight_stats: pd.DataFrame, fights: pd.DataFrame) -> pd.DataFrame:
    """One row per (fight, fighter) with that fight's contribution to the totals."""
    fs = fight_stats.merge(
        fights[["fight_id", "event_date", "method", "round"]], on="fight_id"
    )
    opponent = fs[
        ["fight_id", "fighter_id", *_STAT_SOURCES.values(), "control_time"]
    ].rename(columns=lambda c: c if c == "fight_id" else f"opp_{c}")
    fs = fs.merge(opponent, on="fight_id")
    fs = fs[fs["fighter_id"] != fs["opp_fighter_id"]].copy()

    won, lost = fs["result"] == "W", fs["result"] == "L"
    finished = fs["method"].isin(FINISH_METHODS)
    fs["hist_fights"] = 1
    fs["hist_wins"] = won.astype(int)
    fs["hist_losses"] = lost.astype(int)
    fs["hist_finish_wins"] = (won & finished).astype(int)
    fs["hist_ko_losses"] = (lost & (fs["method"] == "KO/TKO")).astype(int)
    # The source has the final round but not the clock, so a fight that didn't
    # go to a decision is assumed to have ended halfway through its last round.
    decision = fs["method"].str.contains("DEC", na=False)
    fs["hist_minutes"] = ROUND_MINUTES * (fs["round"] - np.where(decision, 0.0, 0.5))
    for short, source in _STAT_SOURCES.items():
        fs[f"hist_{short}"] = fs[source]
        fs[f"hist_opp_{short}"] = fs[f"opp_{source}"]
    fs["hist_sub_att"] = fs["sub_attempts"]
    fs["hist_ctrl_min"] = fs["control_time"] / 60
    fs["hist_opp_ctrl_min"] = fs["opp_control_time"] / 60
    return fs


def _elo_after_each_date(rows: pd.DataFrame) -> pd.DataFrame:
    """Elo per (fighter, date), updated from ratings held before that date."""
    ratings: dict[str, float] = {}
    out = []
    scores = {"W": 1.0, "D": 0.5, "L": 0.0}
    for date, day in rows.sort_values("event_date").groupby("event_date", sort=False):
        change: dict[str, float] = {}
        for fighter, opponent, result in zip(
            day["fighter_id"], day["opp_fighter_id"], day["result"]
        ):
            change.setdefault(fighter, 0.0)
            if result not in scores:  # no contest
                continue
            gap = ratings.get(opponent, ELO_START) - ratings.get(fighter, ELO_START)
            expected = 1 / (1 + 10 ** (gap / 400))
            change[fighter] += ELO_K * (scores[result] - expected)
        for fighter, delta in change.items():
            ratings[fighter] = ratings.get(fighter, ELO_START) + delta
            out.append((fighter, date, ratings[fighter]))
    return pd.DataFrame(out, columns=["fighter_id", "event_date", "hist_elo"])


def compute_fighter_states(
    fight_stats: pd.DataFrame, fights: pd.DataFrame
) -> pd.DataFrame:
    """Running state after each date a fighter fought, sorted by fighter and date.

    Pass the uncleaned tables: draws, no contests and DQs are not training
    targets, but they are still cage time and still end a layoff.
    """
    rows = _per_fight_rows(fight_stats, fights)
    states = (
        rows.groupby(["fighter_id", "event_date"], sort=True)[TOTAL_COLS]
        .sum()
        .groupby("fighter_id")
        .cumsum()
        .reset_index()
    )
    states = states.merge(_elo_after_each_date(rows), on=["fighter_id", "event_date"])
    states["hist_last_date"] = states["event_date"]
    return states


def compute_fighter_history(
    fight_stats: pd.DataFrame, fights: pd.DataFrame
) -> pd.DataFrame:
    """One row per (fight_id, fighter_id) with the state held *before* that date.

    A debut has zero totals, the starting Elo, and no last-fight date.
    """
    states = compute_fighter_states(fight_stats, fights)
    before = states.copy()
    before[STATE_COLS] = states.groupby("fighter_id")[STATE_COLS].shift(1)
    keys = fight_stats[["fight_id", "fighter_id"]].merge(
        fights[["fight_id", "event_date"]], on="fight_id"
    )
    hist = keys.merge(before, on=["fighter_id", "event_date"], how="inner")
    return fill_debut_state(hist)[["fight_id", "fighter_id", *STATE_COLS]]


def latest_fighter_states(
    fight_stats: pd.DataFrame, fights: pd.DataFrame
) -> pd.DataFrame:
    """Each fighter's state including their most recent fight."""
    states = compute_fighter_states(fight_stats, fights)
    return states.groupby("fighter_id").tail(1)[["fighter_id", *STATE_COLS]]


def fill_debut_state(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df[TOTAL_COLS] = df[TOTAL_COLS].fillna(0)
    df["hist_elo"] = df["hist_elo"].fillna(ELO_START)
    return df
