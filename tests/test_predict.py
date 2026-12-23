import json

import numpy as np
import pandas as pd
import pytest

from ufc.features.build import build_training_data
from ufc.features.transform import SchemaMismatchError
from ufc.modeling.predict import (
    FighterNotFoundError,
    build_feature_row,
    get_fighter_by_id,
    predict_card,
    predict_matchup,
)
from ufc.modeling.registry import load_model_bundle
from ufc.modeling.train import candidate_models, train_and_save


from conftest import write_raw_dir


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    # module-scoped: build + train once for all prediction tests
    raw = write_raw_dir(tmp_path_factory.mktemp("data") / "raw")
    data = build_training_data(raw_dir=raw, cutoff="2024-01-01")
    model_dir = tmp_path_factory.mktemp("models") / "current"
    train_and_save(data, model_dir=model_dir, archive_dir=model_dir.parent / "archive")
    bundle = load_model_bundle(model_dir)
    return bundle, data.fighter_features, model_dir


def test_feature_row_matches_training_columns(trained):
    bundle, ff, _ = trained
    row = build_feature_row(
        get_fighter_by_id(ff, "f1"),
        get_fighter_by_id(ff, "f2"),
        "Lightweight",
        bundle,
    )
    assert list(row.columns) == bundle.params.feature_cols
    assert row.isnull().sum().sum() == 0


def test_predict_matchup_probabilities(trained):
    bundle, ff, _ = trained
    result = predict_matchup(bundle, ff, "f1", "f2", weight_class="Lightweight")
    assert 0.0 < result["prob_a"] < 1.0
    assert abs(result["prob_a"] + result["prob_b"] - 1.0) < 1e-12
    assert result["predicted_winner_id"] in {"f1", "f2"}
    assert result["model_version"] == bundle.model_version


def test_swapping_fighters_flips_the_probability(trained):
    bundle, ff, _ = trained
    ids = ff["fighter_id"].tolist()
    for a in ids:
        for b in ids:
            if a == b:
                continue
            ab = predict_matchup(bundle, ff, a, b, "Lightweight", "2025-06-01")
            ba = predict_matchup(bundle, ff, b, a, "Lightweight", "2025-06-01")
            assert ab["prob_a"] == pytest.approx(1 - ba["prob_a"], abs=1e-12)
            assert ab["predicted_winner_id"] == ba["predicted_winner_id"]


@pytest.mark.parametrize("name", list(candidate_models()))
def test_every_candidate_is_symmetric(name):
    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.normal(size=(300, 4)), columns=list("wxyz"))
    y = (X["w"] + rng.normal(size=300) > 0.4).astype(int)
    model = candidate_models()[name].fit(X, y)
    p, swapped = model.predict_proba(X)[:, 1], model.predict_proba(-X)[:, 1]
    np.testing.assert_allclose(p, 1 - swapped, atol=1e-12)
    assert p.std() > 0.01


def test_old_bundle_fails_with_instructions(tmp_path):
    (tmp_path / "model.joblib").write_bytes(b"")
    (tmp_path / "metadata.json").write_text('{"prep_params": {"impute": {}}}')
    with pytest.raises(SchemaMismatchError, match="ufc train"):
        load_model_bundle(tmp_path)


def test_predict_matchup_debut_raises(trained):
    bundle, ff, _ = trained
    with pytest.raises(FighterNotFoundError):
        predict_matchup(bundle, ff, "f1", "f_debut", weight_class="Lightweight")


def test_predict_card_skips_debut_and_continues(trained):
    bundle, ff, _ = trained
    bouts = [
        {"fighter_a_id": "f1", "fighter_b_id": "f2", "weight_class": "Lightweight"},
        {"fighter_a_id": "f_debut", "fighter_b_id": "f3",
         "fighter_a_name": "New Guy", "weight_class": "Lightweight"},
        {"fighter_a_id": "f4", "fighter_b_id": "f6", "weight_class": "Middleweight"},
    ]
    results = predict_card(bundle, ff, bouts)
    assert [r["status"] for r in results] == ["ok", "skipped_debut", "ok"]
    skipped = results[1]
    assert "debut" in skipped["reason"]
    assert skipped["fighter_a_name"] == "New Guy"
    assert "prob_a" not in skipped


def test_archive_on_retrain(trained):
    bundle, ff, model_dir = trained
    raw = write_raw_dir(model_dir.parent / "raw2")
    data = build_training_data(raw_dir=raw, cutoff="2024-01-01")
    train_and_save(data, model_dir=model_dir, archive_dir=model_dir.parent / "archive")

    archived = list((model_dir.parent / "archive").iterdir())
    assert len(archived) == 1
    with open(archived[0] / "metadata.json") as f:
        assert json.load(f)["trained_at"] == bundle.model_version
    # new bundle still loads
    assert load_model_bundle(model_dir).pipeline is not None
