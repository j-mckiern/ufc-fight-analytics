"""Matchup rows -> model features. The only code that computes model inputs.

Training and prediction both call `PrepParams.transform`; they differ only in
where the two fighters' states are looked up. Every feature is a difference
(A minus B), so swapping the corners exactly negates the row.
"""

from dataclasses import asdict, dataclass

import numpy as np
import pandas as pd

from ufc.config import AGE_SNAPSHOT_DATE, RARE_WEIGHT_CLASS_MIN

# Bump when features change, so an old bundle fails loudly instead of being fed
# inputs it wasn't trained on.
FEATURE_SCHEMA = 2

DAYS_PER_YEAR = 365.2425
MAX_LAYOFF_YEARS = 3.0

# rate -> (numerator, denominator, prior weight in denominator units).
# Rates are pulled toward the training-set average as if the fighter had
# already logged `prior weight` of average performance (roughly one or two
# fights), so one good night doesn't read as an elite career and a debut gets
# the average.
RATES = {
    "win_rate": ("hist_wins", "hist_fights", 2),
    "finish_rate": ("hist_finish_wins", "hist_fights", 2),
    "ko_loss_rate": ("hist_ko_losses", "hist_fights", 2),
    "sig_landed_pm": ("hist_sig", "hist_minutes", 15),
    "sig_absorbed_pm": ("hist_opp_sig", "hist_minutes", 15),
    "sig_acc": ("hist_sig", "hist_sig_att", 75),
    "sig_acc_allowed": ("hist_opp_sig", "hist_opp_sig_att", 75),
    "td_pm": ("hist_td", "hist_minutes", 15),
    "td_allowed_pm": ("hist_opp_td", "hist_minutes", 15),
    "td_acc": ("hist_td", "hist_td_att", 5),
    "td_acc_allowed": ("hist_opp_td", "hist_opp_td_att", 5),
    "sub_att_pm": ("hist_sub_att", "hist_minutes", 15),
    "ctrl_share": ("hist_ctrl_min", "hist_minutes", 15),
    "ctrl_allowed_share": ("hist_opp_ctrl_min", "hist_minutes", 15),
}
MEDIAN_FILLED = ["height_in", "reach_in", "age", "layoff_years"]
DIRECT = ["elo", "log_fights", "southpaw"]
FEATURES = MEDIAN_FILLED + DIRECT + list(RATES)
FEATURE_COLS = [f"{c}_diff" for c in FEATURES]


class SchemaMismatchError(Exception):
    """The saved model was trained on a different feature set than this code builds."""


def birth_date(dob: pd.Series, age: pd.Series) -> pd.Series:
    """Date of birth, estimated from a dated scrape-time age where unknown.

    The first full scrape stored whole-year ages but no dob. Those ages were
    all taken on AGE_SNAPSHOT_DATE, so they fix the birth date to within six
    months. Working back from it gives the fighter's age on the fight date;
    using the stored age directly would make losing long ago look like old age.
    """
    known = pd.to_datetime(dob, errors="coerce")
    age = pd.to_numeric(age, errors="coerce").dropna()
    estimated = pd.Timestamp(AGE_SNAPSHOT_DATE) - pd.to_timedelta(
        ((age + 0.5) * DAYS_PER_YEAR).round(), unit="D"
    )
    return known.fillna(estimated.reindex(known.index))


def _years(delta: pd.Series) -> pd.Series:
    return delta.dt.days / DAYS_PER_YEAR


def _side(frame: pd.DataFrame, s: str) -> pd.DataFrame:
    """Un-imputed per-fighter values for one side ("a" or "b") of the frame."""
    event_date = pd.to_datetime(frame["event_date"])
    side = pd.DataFrame(index=frame.index)
    for col in ("height_in", "reach_in"):
        side[col] = pd.to_numeric(frame[f"{col}_{s}"], errors="coerce")
    side["age"] = _years(event_date - birth_date(frame[f"dob_{s}"], frame[f"age_{s}"]))
    side["layoff_years"] = _years(
        event_date - pd.to_datetime(frame[f"hist_last_date_{s}"])
    ).clip(0, MAX_LAYOFF_YEARS)
    side["elo"] = frame[f"hist_elo_{s}"].astype(float)
    side["log_fights"] = np.log1p(frame[f"hist_fights_{s}"].astype(float))
    side["southpaw"] = (frame[f"stance_{s}"] == "Southpaw").astype(float)
    return side


@dataclass
class PrepParams:
    """Everything prediction needs to reproduce the training feature space.

    Fitted on training rows only. No value is specific to corner A or B.
    """

    medians: dict[str, float]
    class_medians: dict[str, dict[str, float]]
    rate_priors: dict[str, float]
    # Not a model input; offered as choices in the UI.
    kept_weight_classes: list[str]
    cutoff: str
    seed: int
    feature_cols: list[str]
    feature_schema: int = FEATURE_SCHEMA

    @classmethod
    def fit(cls, frame: pd.DataFrame, cutoff: str, seed: int) -> "PrepParams":
        sides = pd.concat([_side(frame, "a"), _side(frame, "b")], ignore_index=True)
        weight_class = pd.concat([frame["weight_class"]] * 2, ignore_index=True)
        by_class = sides.groupby(weight_class)
        priors = {}
        for name, (num, den, _) in RATES.items():
            totals = {c: frame[f"{c}_a"].sum() + frame[f"{c}_b"].sum() for c in (num, den)}
            priors[name] = float(totals[num] / totals[den]) if totals[den] else 0.0
        counts = frame["weight_class"].value_counts()
        medians = sides[MEDIAN_FILLED].median().fillna(0.0)
        return cls(
            medians={c: float(v) for c, v in medians.items()},
            class_medians={
                c: {str(k): float(v) for k, v in by_class[c].median().dropna().items()}
                for c in ("height_in", "reach_in")
            },
            rate_priors=priors,
            kept_weight_classes=[
                str(c) for c in counts[counts >= RARE_WEIGHT_CLASS_MIN].index
            ],
            cutoff=cutoff,
            seed=seed,
            feature_cols=list(FEATURE_COLS),
        )

    def _complete_side(self, frame: pd.DataFrame, s: str) -> pd.DataFrame:
        side = _side(frame, s)
        for col, by_class in self.class_medians.items():
            side[col] = side[col].fillna(frame["weight_class"].map(by_class).astype(float))
        side = side.fillna(self.medians)
        for name, (num, den, weight) in RATES.items():
            side[name] = (frame[f"{num}_{s}"] + weight * self.rate_priors[name]) / (
                frame[f"{den}_{s}"] + weight
            )
        return side

    def transform(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Model inputs in training order. Raises if a needed column is absent."""
        diff = self._complete_side(frame, "a") - self._complete_side(frame, "b")
        X = diff.add_suffix("_diff")[self.feature_cols].astype(float)
        if X.isnull().any().any():
            raise ValueError(f"Nulls in features: {X.columns[X.isnull().any()].tolist()}")
        return X

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "PrepParams":
        if d.get("feature_schema") != FEATURE_SCHEMA:
            raise SchemaMismatchError(
                "The saved model was trained on an older feature set. "
                "Run `ufc train` to rebuild it."
            )
        return cls(**d)
