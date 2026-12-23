"""End-to-end training-data preparation from raw scraped CSVs."""

import json
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from ufc import config
from ufc.features.cleaning import clean_fight_data
from ufc.features.history import (
    compute_fighter_history,
    fill_debut_state,
    latest_fighter_states,
)
from ufc.features.matchups import assign_ab, build_matchups, merge_matchup_features
from ufc.features.transform import PrepParams


@dataclass
class TrainingData:
    # One row per fight: ids, target, both fighters' raw inputs, and features.
    dataset: pd.DataFrame
    train: pd.DataFrame
    test: pd.DataFrame
    fighter_features: pd.DataFrame
    params: PrepParams


def load_raw(raw_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    fighters = pd.read_csv(raw_dir / "fighters.csv")
    fights = pd.read_csv(raw_dir / "fights.csv", parse_dates=["event_date"])
    fight_stats = pd.read_csv(raw_dir / "fight_stats.csv")
    return fighters, fights, fight_stats


def build_fighter_features(
    fighters: pd.DataFrame, fight_stats: pd.DataFrame, fights: pd.DataFrame
) -> pd.DataFrame:
    """Lookup table for prediction: each profile plus the fighter's latest state.

    The state includes the most recent fight. Profile career averages stay in
    the table for display; the model doesn't use them.
    """
    return fill_debut_state(
        fighters.merge(
            latest_fighter_states(fight_stats, fights), on="fighter_id", how="left"
        )
    )


def build_matchup_frame(
    fighters: pd.DataFrame,
    fights: pd.DataFrame,
    fight_stats: pd.DataFrame,
    seed: int = config.SEED,
) -> pd.DataFrame:
    """One row per decisive fight with both fighters' pre-fight inputs.

    Nothing here is fitted, so the frame can be split at any date.
    """
    fights_clean, fight_stats_clean = clean_fight_data(fights, fight_stats)
    matchups = assign_ab(build_matchups(fight_stats_clean, fights_clean), seed=seed)
    history = compute_fighter_history(fight_stats, fights)
    return merge_matchup_features(matchups, fighters, history)


def build_training_data(
    raw_dir: Path | None = None,
    seed: int = config.SEED,
    cutoff: str | pd.Timestamp | None = None,
) -> TrainingData:
    """Build the full training dataset from raw CSVs.

    cutoff: temporal train/test split point; defaults to the newest event date
    minus config.TEST_WINDOW_MONTHS. Imputation values are fitted before it.
    """
    raw_dir = Path(raw_dir) if raw_dir is not None else config.RAW_DIR
    fighters, fights, fight_stats = load_raw(raw_dir)
    frame = build_matchup_frame(fighters, fights, fight_stats, seed)

    if cutoff is None:
        cutoff = frame["event_date"].max() - pd.DateOffset(
            months=config.TEST_WINDOW_MONTHS
        )
    cutoff = pd.Timestamp(cutoff)

    is_train = frame["event_date"] < cutoff
    params = PrepParams.fit(frame[is_train], cutoff=str(cutoff.date()), seed=seed)
    dataset = pd.concat([frame, params.transform(frame)], axis=1)

    return TrainingData(
        dataset=dataset,
        train=dataset[is_train].copy(),
        test=dataset[~is_train].copy(),
        fighter_features=build_fighter_features(fighters, fight_stats, fights),
        params=params,
    )


def load_fighter_features(prepared_dir: Path | None = None) -> pd.DataFrame:
    prepared_dir = (
        Path(prepared_dir) if prepared_dir is not None else config.PREPARED_DIR
    )
    path = prepared_dir / "fighter_features.csv"
    if not path.exists():
        raise FileNotFoundError(f"{path} not found. Run `ufc prepare` first.")
    return pd.read_csv(path)


def save_prepared(data: TrainingData, prepared_dir: Path | None = None) -> Path:
    prepared_dir = (
        Path(prepared_dir) if prepared_dir is not None else config.PREPARED_DIR
    )
    prepared_dir.mkdir(parents=True, exist_ok=True)

    feature_cols = data.params.feature_cols
    data.train[feature_cols + ["target"]].to_csv(prepared_dir / "train.csv", index=False)
    data.test[feature_cols + ["target"]].to_csv(prepared_dir / "test.csv", index=False)
    data.dataset.to_csv(prepared_dir / "matchups_full.csv", index=False)
    data.fighter_features.to_csv(prepared_dir / "fighter_features.csv", index=False)
    pd.Series(feature_cols).to_csv(
        prepared_dir / "feature_cols.csv", index=False, header=False
    )
    with open(prepared_dir / "prep_params.json", "w") as f:
        json.dump(data.params.to_dict(), f, indent=2)
    return prepared_dir
