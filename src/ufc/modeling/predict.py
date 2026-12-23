"""Matchup and card prediction against the current model bundle.

Rows are built from the fighter_features lookup table and go through the same
PrepParams.transform as the training matrix. Fighters absent from the lookup
(debuts) are skipped with a warning entry — they never crash a card run.
"""

import pandas as pd

from ufc.features.matchups import single_matchup
from ufc.modeling.registry import ModelBundle


class FighterNotFoundError(Exception):
    """The fighter has no row in fighter_features (typically a UFC debut)."""


def get_fighter_by_id(fighter_features: pd.DataFrame, fighter_id: str) -> pd.Series:
    rows = fighter_features[fighter_features["fighter_id"] == fighter_id]
    if len(rows) == 0:
        raise FighterNotFoundError(
            f"No data for fighter '{fighter_id}' — likely a UFC debut."
        )
    return rows.iloc[0]


def build_feature_row(
    fighter_a: pd.Series,
    fighter_b: pd.Series,
    weight_class: str | None,
    bundle: ModelBundle,
    event_date=None,
) -> pd.DataFrame:
    """Assemble one model-ready row, exactly as training would.

    event_date sets both fighters' age and layoff; it defaults to today.
    """
    if event_date is None or pd.isna(event_date):
        event_date = pd.Timestamp.today().normalize()
    return bundle.params.transform(
        single_matchup(fighter_a, fighter_b, event_date, weight_class)
    )


def predict_matchup(
    bundle: ModelBundle,
    fighter_features: pd.DataFrame,
    fighter_a_id: str,
    fighter_b_id: str,
    weight_class: str | None = None,
    event_date=None,
) -> dict:
    """Predict a single matchup by fighter ids.

    Raises FighterNotFoundError if either fighter has no data (debut).
    """
    fighter_a = get_fighter_by_id(fighter_features, fighter_a_id)
    fighter_b = get_fighter_by_id(fighter_features, fighter_b_id)

    X = build_feature_row(fighter_a, fighter_b, weight_class, bundle, event_date)
    prob_a = float(bundle.pipeline.predict_proba(X)[0, 1])

    a_wins = prob_a > 0.5
    return {
        "fighter_a_id": fighter_a_id,
        "fighter_b_id": fighter_b_id,
        "fighter_a_name": fighter_a.get("name", fighter_a_id),
        "fighter_b_name": fighter_b.get("name", fighter_b_id),
        "weight_class": weight_class,
        "prob_a": prob_a,
        "prob_b": 1 - prob_a,
        "predicted_winner_id": fighter_a_id if a_wins else fighter_b_id,
        "predicted_winner_name": (
            fighter_a.get("name") if a_wins else fighter_b.get("name")
        ),
        "confidence": max(prob_a, 1 - prob_a),
        "model_version": bundle.model_version,
    }


def predict_card(
    bundle: ModelBundle,
    fighter_features: pd.DataFrame,
    bouts: list[dict],
    event_date=None,
) -> list[dict]:
    """Predict every bout on a card; debut fighters yield a skipped entry.

    Each bout needs fighter_a_id/fighter_b_id and may carry
    fighter_a_name/fighter_b_name/weight_class. Never raises for missing
    fighters — the rest of the card still gets predictions.
    """
    results = []
    for bout in bouts:
        base = {
            "fighter_a_id": bout.get("fighter_a_id"),
            "fighter_b_id": bout.get("fighter_b_id"),
            "fighter_a_name": bout.get("fighter_a_name", bout.get("fighter_a_id")),
            "fighter_b_name": bout.get("fighter_b_name", bout.get("fighter_b_id")),
            "weight_class": bout.get("weight_class"),
        }
        try:
            result = predict_matchup(
                bundle,
                fighter_features,
                bout["fighter_a_id"],
                bout["fighter_b_id"],
                weight_class=bout.get("weight_class"),
                event_date=event_date,
            )
        except FighterNotFoundError as exc:
            results.append({**base, "status": "skipped_debut", "reason": str(exc)})
        else:
            results.append({**base, **result, "status": "ok"})
    return results
