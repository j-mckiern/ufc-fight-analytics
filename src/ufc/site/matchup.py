"""Any-two-fighters predictions, shaped for the website.

This is what the site's Python function calls. It must import nothing beyond
the prediction code (numpy, pandas, scikit-learn, joblib), because the function
bundle does not install the rest of the package's dependencies.
"""

import numpy as np
import pandas as pd

from ufc.modeling.predict import get_fighter_by_id, predict_matchup
from ufc.modeling.registry import ModelBundle
from ufc.site import SCHEMA_VERSION

PROFILE_FIELDS = [
    "height_in", "weight_lb", "reach_in",
    "slpm", "str_acc_dec", "sapm", "str_def_dec",
    "td_avg", "td_acc_dec", "td_def_dec", "sub_avg",
]


def number(value, digits: int = 4) -> float | None:
    """A JSON-safe number: missing and non-finite values become None."""
    if value is None or pd.isna(value) or not np.isfinite(float(value)):
        return None
    return round(float(value), digits)


def integer(value) -> int | None:
    return None if number(value) is None else int(value)


def text(value) -> str | None:
    return None if value is None or pd.isna(value) or value == "" else str(value)


def fighter_age(fighter: pd.Series, on_date=None) -> int | None:
    """Age on a date where the birth date is known, else the stored age."""
    dob = fighter.get("dob")
    if on_date is not None and pd.notna(dob):
        return int((pd.Timestamp(on_date) - pd.Timestamp(dob)).days // 365.2425)
    return integer(fighter.get("age"))


def fighter_profile(fighter: pd.Series, on_date=None) -> dict:
    return {
        "id": str(fighter["fighter_id"]),
        "name": text(fighter.get("name")) or str(fighter["fighter_id"]),
        "wins": integer(fighter.get("wins")),
        "losses": integer(fighter.get("losses")),
        "ties": integer(fighter.get("ties")),
        "stance": text(fighter.get("stance")),
        "age": fighter_age(fighter, on_date),
        **{col: number(fighter.get(col)) for col in PROFILE_FIELDS},
    }


def weight_classes(bundle: ModelBundle) -> list[str]:
    """Every class the model has data for, including rare ones it groups together."""
    params = bundle.params
    known = set(params.kept_weight_classes) | {"Other"}
    return sorted(known.union(*params.impute.phys_wc_medians.values()))


def shared_weight_class(bundle: ModelBundle, recent_fights: dict, *ids: str) -> str | None:
    """The class both fighters last competed in, or None if they differ."""
    latest = {recent_fights[i][0]["weight_class"] if recent_fights.get(i) else None
              for i in ids}
    weight_class = latest.pop() if len(latest) == 1 else None
    return weight_class if weight_class in weight_classes(bundle) else None


def matchup_response(
    bundle: ModelBundle,
    fighter_features: pd.DataFrame,
    fighter_a_id: str,
    fighter_b_id: str,
    weight_class: str | None = None,
    on_date=None,
    recent_fights: dict | None = None,
) -> dict:
    """Predict one matchup.

    recent_fights maps fighter ids to their latest fights, newest first.

    Raises ValueError for a bad request and FighterNotFoundError for an unknown
    fighter, which the site should answer with 400 and 404.
    """
    if fighter_a_id == fighter_b_id:
        raise ValueError("Pick two different fighters.")
    if weight_class is not None and weight_class not in weight_classes(bundle):
        raise ValueError(f"Unknown weight class: {weight_class}")

    result = predict_matchup(
        bundle, fighter_features, fighter_a_id, fighter_b_id, weight_class, on_date
    )
    prob_a = number(result["prob_a"])

    def detail(fighter_id: str) -> dict:
        profile = fighter_profile(get_fighter_by_id(fighter_features, fighter_id), on_date)
        return {**profile, "recent_fights": (recent_fights or {}).get(fighter_id, [])}

    return {
        "schema_version": SCHEMA_VERSION,
        "model_version": result["model_version"],
        "weight_class": weight_class,
        "fighter_a": detail(fighter_a_id),
        "fighter_b": detail(fighter_b_id),
        "prob_a": prob_a,
        "prob_b": number(1 - prob_a),
        "predicted_winner_id": result["predicted_winner_id"],
    }
