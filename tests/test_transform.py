import json

import numpy as np
import pandas as pd
import pytest

from ufc.features.build import build_matchup_frame, build_training_data
from ufc.features.transform import (
    FEATURE_COLS,
    PrepParams,
    SchemaMismatchError,
    birth_date,
)


@pytest.fixture
def frame(fighters_df, fights_df, fight_stats_df):
    return build_matchup_frame(fighters_df, fights_df, fight_stats_df)


@pytest.fixture
def params(frame):
    return PrepParams.fit(frame, cutoff="2024-01-01", seed=0)


def _swap_corners(frame):
    swap = {c: f"{c[:-1]}{'b' if c.endswith('_a') else 'a'}"
            for c in frame.columns if c.endswith(("_a", "_b"))}
    return frame.rename(columns=swap)


def test_transform_fills_everything(frame, params):
    X = params.transform(frame)
    assert list(X.columns) == FEATURE_COLS
    assert X.notna().all().all()


def test_swapping_corners_negates_every_feature(frame, params):
    pd.testing.assert_frame_equal(
        params.transform(_swap_corners(frame)), -params.transform(frame)
    )


def test_fitted_values_ignore_corner_order(frame, params):
    swapped = PrepParams.fit(_swap_corners(frame), cutoff="2024-01-01", seed=0)
    assert swapped.medians == params.medians
    assert swapped.class_medians == params.class_medians
    assert swapped.rate_priors == pytest.approx(params.rate_priors)


def test_unseen_weight_class_falls_back_to_global(frame, params):
    row = frame[frame["fight_id"] == "ft2"].assign(weight_class="Super Heavyweight")
    assert params.transform(row).notna().all().all()


def test_missing_input_column_raises(frame, params):
    """An omitted input must fail, not be silently filled with 0."""
    with pytest.raises(KeyError):
        params.transform(frame.drop(columns="hist_opp_sig_a"))


def test_rate_is_shrunk_toward_the_average(frame, params):
    side = params._complete_side(frame, "a")
    debut = frame["hist_fights_a"] == 0
    assert debut.any()
    for name, prior in params.rate_priors.items():
        assert np.allclose(side.loc[debut, name], prior)


def test_age_uses_dob_or_dated_snapshot_never_the_raw_age():
    dob = pd.Series(["1990-01-10", None, None])
    age = pd.Series([99.0, 40.0, np.nan])
    born = birth_date(dob, age)
    assert born[0] == pd.Timestamp("1990-01-10")
    # 40 on 2026-03-18 means born between March 1985 and March 1986
    assert pd.Timestamp("1985-03-18") < born[1] < pd.Timestamp("1986-03-18")
    assert pd.isna(born[2])


def test_ages_are_as_of_the_fight(frame):
    from ufc.features.transform import _side

    # f1 was born 1997-06-15; f2 was 31 at the March 2026 snapshot
    ft1 = frame[frame["fight_id"] == "ft1"]
    ages = {ft1[f"fighter_{s}_id"].iloc[0]: _side(ft1, s)["age"].iloc[0] for s in "ab"}
    assert ages["f1"] == pytest.approx(22.55, abs=0.01)
    assert ages["f2"] == pytest.approx(25.3, abs=0.1)


def test_params_json_roundtrip(raw_dir):
    params = build_training_data(raw_dir=raw_dir, cutoff="2024-01-01").params
    assert PrepParams.from_dict(json.loads(json.dumps(params.to_dict()))) == params


def test_older_bundle_params_are_rejected():
    with pytest.raises(SchemaMismatchError, match="ufc train"):
        PrepParams.from_dict({"impute": {}, "feature_cols": []})
