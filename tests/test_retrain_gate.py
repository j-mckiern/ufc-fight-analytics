import json

import pytest

from conftest import write_raw_dir
from ufc.features.build import build_training_data
from ufc.modeling.registry import load_model_bundle
from ufc.modeling.train import train_and_save
from ufc.tracking import retrain


@pytest.fixture
def setup(tmp_path, monkeypatch):
    """A current model, with training replaced by a copy that has a new version."""
    raw = write_raw_dir(tmp_path / "raw")
    models = tmp_path / "models"
    current = models / "current"
    data = build_training_data(raw_dir=raw)
    train_and_save(data, model_dir=current, archive_dir=models / "archive")
    meta = json.loads((current / "metadata.json").read_text())
    meta["trained_at"] = "old"
    (current / "metadata.json").write_text(json.dumps(meta))

    def run(**kwargs):
        return retrain.approve_and_retrain(
            raw_dir=raw, model_dir=current, archive_dir=models / "archive",
            **{"min_fights": 1, **kwargs})

    return run, current, models, data, raw


def _force_scores(monkeypatch, old, new):
    monkeypatch.setattr(retrain, "_score", lambda bundle, fights: {
        "log_loss": old if bundle.model_version == "old" else new,
        "accuracy": 0.5, "auc": 0.5})


@pytest.mark.parametrize("new_loss,promoted", [(0.5, True), (0.6, True), (0.7, False)])
def test_promotes_only_when_at_least_as_good(setup, monkeypatch, new_loss, promoted):
    run, current, models, *_ = setup
    before = (current / "model.joblib").read_bytes()
    _force_scores(monkeypatch, old=0.6, new=new_loss)
    outcome = run()

    assert outcome["promoted"] is promoted
    version = load_model_bundle(current).model_version
    assert version == (outcome["new"]["trained_at"] if promoted else "old")
    assert (models / "archive" / "old").exists() is promoted
    if not promoted:
        assert (current / "model.joblib").read_bytes() == before
    assert not list(models.glob(".candidate-*"))

    [entry] = retrain.load_retrain_log(models)
    assert entry["promoted"] is promoted
    assert entry["old_version"] == "old"
    assert f"{new_loss:.4f}" in entry["reason"]


def test_first_model_is_promoted(setup):
    run, current, *_ = setup
    (current / "model.joblib").unlink()
    outcome = run()
    assert outcome["promoted"] and outcome["old"] is None
    assert load_model_bundle(current)


def test_too_few_shared_fights_keeps_current(setup):
    run, current, *_ = setup
    outcome = run(min_fights=1000)
    assert not outcome["promoted"]
    assert "unseen by both" in outcome["reason"]
    assert load_model_bundle(current).model_version == "old"


def test_removed_feature_keeps_current(setup):
    run, current, *_ = setup
    meta = json.loads((current / "metadata.json").read_text())
    meta["prep_params"]["feature_cols"][0] = "feature_that_was_removed"
    (current / "metadata.json").write_text(json.dumps(meta))
    outcome = run()
    assert not outcome["promoted"]
    assert "feature_that_was_removed" in outcome["reason"]


def test_window_starts_at_the_later_cutoff(setup):
    _, current, _, data, raw = setup
    old, new = load_model_bundle(current), load_model_bundle(current)
    old.params.cutoff, new.params.cutoff = "2020-01-01", "2023-01-01"
    result = retrain.compare_models(old, new, data, raw, min_fights=1)
    assert result["since"] == "2023-01-01"
    assert result["fights"] == 3  # ft5, ft8, ft9; the DQ and the draw are excluded


def test_gate_scoring_matches_training_metrics(setup):
    """Rebuilding features for the gate gives the numbers training reported."""
    _, current, _, data, raw = setup
    bundle = load_model_bundle(current)
    result = retrain.compare_models(bundle, bundle, data, raw, min_fights=1)
    trained = bundle.metadata["metrics"][bundle.metadata["model_name"]]
    assert result["fights"] == len(data.test)
    assert result["new"]["log_loss"] == pytest.approx(trained["log_loss"])
