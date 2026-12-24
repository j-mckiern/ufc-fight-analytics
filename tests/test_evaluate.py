import json

import numpy as np
import pandas as pd
import pytest
from conftest import make_random_raw

import ufc.modeling.train as train_module
from ufc.features.build import build_training_data
from ufc.modeling.evaluate import calibration_table, score, walk_forward_windows
from ufc.modeling.train import train_and_save, walk_forward


def test_score_known_values():
    s = score([1, 0, 1, 0], [0.5 + 1e-9, 0.5, 0.5 + 1e-9, 0.5])
    assert s["accuracy"] == 1.0
    assert s["brier"] == pytest.approx(0.25)
    assert s["log_loss"] == pytest.approx(np.log(2))


def test_calibration_is_independent_of_corner_order():
    rng = np.random.default_rng(0)
    p = rng.random(500)
    y = (rng.random(500) < p).astype(int)
    a, b = calibration_table(y, p), calibration_table(1 - y, 1 - p)
    assert [r["n"] for r in a] == [r["n"] for r in b]
    assert [r["actual"] for r in a] == pytest.approx([r["actual"] for r in b])
    # 90% claims that never come true are miscalibrated by 0.9
    assert score([0, 0], [0.9, 0.9])["ece"] == pytest.approx(0.9)


def test_windows_are_consecutive_and_end_at_cutoff():
    dates = pd.Series(pd.date_range("2015-01-01", "2024-12-31", freq="7D"))
    windows = walk_forward_windows(dates, "2023-07-01", folds=4, min_train=50)
    assert windows[-1][1] == pd.Timestamp("2023-07-01")
    assert all(a[1] == b[0] for a, b in zip(windows, windows[1:]))
    assert len(walk_forward_windows(dates, "2023-07-01", 20, 50)) < 20


@pytest.fixture(scope="module")
def random_raw(tmp_path_factory):
    raw = tmp_path_factory.mktemp("random") / "raw"
    raw.mkdir()
    for name, df in zip(("fighters", "fights", "fight_stats"), make_random_raw(40, 60)):
        df.to_csv(raw / f"{name}.csv", index=False)
    return raw


def test_walk_forward_ignores_later_fights(random_raw):
    data = build_training_data(random_raw)
    frame, cutoff = data.dataset, data.params.cutoff
    altered = frame.copy()
    later = altered["event_date"] >= cutoff
    altered.loc[later, "target"] = 1 - altered.loc[later, "target"]
    a = walk_forward(frame, cutoff, folds=2, min_train=50)
    b = walk_forward(altered, cutoff, folds=2, min_train=50)
    assert len(a["folds"]) == 2
    for name, metrics in a["pooled"].items():
        assert metrics == pytest.approx(b["pooled"][name])


def test_holdout_does_not_choose_the_model(random_raw, tmp_path, monkeypatch):
    """The saved model has the best pre-holdout score even if it's worst after."""
    pooled = {
        "logistic_regression": {"log_loss": 0.9},
        "random_forest": {"log_loss": 0.8},
        "gradient_boosting": {"log_loss": 0.1},
    }
    monkeypatch.setattr(
        train_module, "walk_forward", lambda *a, **k: {"folds": [], "pooled": pooled}
    )
    data = build_training_data(random_raw)
    meta = train_and_save(data, tmp_path / "current", tmp_path / "archive")
    assert meta["model_name"] == "gradient_boosting"
    assert set(meta["metrics"]) == set(pooled)
    assert sum(r["n"] for r in meta["calibration"]) == 2 * meta["test_rows"]
    json.dumps(meta)
