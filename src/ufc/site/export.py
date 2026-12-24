"""Export everything the website reads.

Output layout:
  v1/*.json   page data, validated against schema/v1.json before writing
  matchup/    model, fighter features and pinned requirements for the site's
              matchup function, always from the same run as the JSON

The export reads only stored files (raw CSVs, predictions, odds, the model
bundle), so it works offline and does not care where the data came from.
"""

import json
import shutil
from datetime import date, datetime, timezone
from importlib.metadata import version
from pathlib import Path

import pandas as pd
from jsonschema import Draft202012Validator

from ufc import config
from ufc.features.build import load_fighter_features, load_raw
from ufc.modeling.registry import ModelBundle, load_model_bundle
from ufc.modeling.value import evaluate_side
from ufc.site import SCHEMA_VERSION
from ufc.site.matchup import fighter_profile, integer, number, text, weight_classes
from ufc.tracking.odds_store import load_odds
from ufc.tracking.reconcile import accuracy_summary
from ufc.tracking.retrain import load_retrain_log
from ufc.tracking.section_store import load_sections
from ufc.tracking.store import load_predictions, next_event_rows

SCHEMA_PATH = Path(__file__).parent / "schema" / f"v{SCHEMA_VERSION}.json"
RECENT_FIGHTS = 5
RETRAIN_HISTORY = 20
RUNTIME_PACKAGES = ["joblib", "numpy", "pandas", "scikit-learn", "scipy"]


class StaleDataError(Exception):
    """The newest stored fight is older than the caller allows."""


def validate(name: str, document: dict) -> None:
    """Check one document against the contract. Raises ValidationError."""
    schema = json.loads(SCHEMA_PATH.read_text())
    Draft202012Validator(
        {"$ref": f"#/$defs/{name}", "$defs": schema["$defs"]}
    ).validate(document)


def fight_histories(raw: tuple) -> dict[str, list[dict]]:
    """Every fighter's fights, newest first."""
    fighters, fights, stats = raw
    rows = stats[["fight_id", "fighter_id", "result"]].merge(fights, on="fight_id")
    pairs = rows[["fight_id", "fighter_id"]]
    rows = rows.merge(pairs, on="fight_id", suffixes=("", "_other"))
    rows = rows[rows["fighter_id"] != rows["fighter_id_other"]]
    rows = rows.sort_values("event_date", ascending=False, kind="stable")
    names = fighters.set_index("fighter_id")["name"].to_dict()

    histories: dict[str, list[dict]] = {}
    for fight in rows.to_dict("records"):
        opponent_id = str(fight["fighter_id_other"])
        histories.setdefault(str(fight["fighter_id"]), []).append({
            "date": str(fight["event_date"].date()),
            "opponent_id": opponent_id,
            "opponent_name": text(names.get(opponent_id)),
            "result": text(fight["result"]),
            "method": text(fight["method"]),
            "round": integer(fight["round"]),
            "weight_class": text(fight["weight_class"]),
        })
    return histories


def _event_header(rows: pd.DataFrame) -> dict | None:
    if len(rows) == 0:
        return None
    first = rows.iloc[0]
    return {
        "id": str(first["event_id"]),
        "name": text(first["event_name"]) or str(first["event_id"]),
        "date": str(first["event_date"]),
    }


def _bouts(rows: pd.DataFrame, fighter_features: pd.DataFrame, histories: dict) -> list[dict]:
    """Saved bouts with both fighters as they stood going into the event."""
    known = fighter_features.set_index("fighter_id", drop=False)

    def fighter(row, side: str) -> dict:
        fighter_id, event_date = str(row[f"fighter_{side}_id"]), str(row["event_date"])
        if fighter_id in known.index:
            profile = fighter_profile(known.loc[fighter_id], event_date)
        else:
            profile = fighter_profile(pd.Series({
                "fighter_id": fighter_id, "name": row[f"fighter_{side}_name"]}))
        earlier = [f for f in histories.get(fighter_id, []) if f["date"] < event_date]
        return {**profile, "recent_fights": earlier[:RECENT_FIGHTS]}

    bouts = []
    for _, row in rows.iterrows():
        predicted = row["status"] != "skipped_debut"
        bouts.append({
            "id": str(row["prediction_id"]),
            "weight_class": text(row["weight_class"]),
            "status": "predicted" if predicted else "no_prediction",
            "fighter_a": fighter(row, "a"),
            "fighter_b": fighter(row, "b"),
            "prob_a": number(row["prob_a"]) if predicted else None,
            "predicted_winner_id": text(row["predicted_winner_id"]),
            "model_version": text(row["model_version"]),
            "predicted_at": str(row["created_at"]),
        })
    return bouts


def build_next_event(
    rows: pd.DataFrame, fighter_features: pd.DataFrame, histories: dict
) -> dict:
    header = _event_header(rows)
    event = {**header, "bouts": _bouts(rows, fighter_features, histories)} if header else None
    return {"schema_version": SCHEMA_VERSION, "event": event}


def build_cards(
    predictions: pd.DataFrame, odds: pd.DataFrame, fighter_features: pd.DataFrame,
    histories: dict, sections: dict[str, str],
) -> dict:
    """Every saved card, newest first, with each bout's section, latest prices and result."""
    latest = odds[odds["captured_at"]
                  == odds.groupby("prediction_id")["captured_at"].transform("max")]
    prices: dict[str, list[dict]] = {}
    for o in latest.to_dict("records"):
        prices.setdefault(str(o["prediction_id"]), []).append({
            "book": str(o["book_name"]),
            "odds_a": integer(o["odds_a"]), "odds_b": integer(o["odds_b"]),
        })

    def result(row) -> dict | None:
        if row["status"] not in ("reconciled", "no_result"):
            return None
        return {"winner_id": text(row["actual_winner_id"]),
                "method": text(row["actual_method"]),
                "correct": None if pd.isna(row["correct"]) else bool(row["correct"])}

    ordered = predictions.sort_values("event_date", ascending=False, kind="stable")
    cards = []
    for _, rows in ordered.groupby("event_id", sort=False):
        bouts = _bouts(rows, fighter_features, histories)
        for bout, (_, row) in zip(bouts, rows.iterrows(), strict=True):
            bout |= {"section": sections.get(bout["id"]),
                     "odds": prices.get(bout["id"], []), "result": result(row)}
        cards.append({**_event_header(rows), "bouts": bouts})
    return {"schema_version": SCHEMA_VERSION, "cards": cards}


def _offer(prob_a: float, odds: pd.Series) -> dict:
    sides = {
        "a": evaluate_side(prob_a, float(odds["odds_a"])),
        "b": evaluate_side(1 - prob_a, float(odds["odds_b"])),
    }
    best = max(sides, key=lambda side: sides[side]["edge"])
    return {
        "book": str(odds["book"]),
        **{
            f"side_{side}": {
                "odds": int(values["odds"]),
                "implied_prob": number(values["implied_prob"]),
                "edge": number(values["edge"]),
                "ev": number(values["ev"]),
            }
            for side, values in sides.items()
        },
        "value_side": best if sides[best]["ev"] > 0 else None,
    }


def build_value_bets(rows: pd.DataFrame, odds: pd.DataFrame) -> dict:
    """Prices from the latest capture that covers this event."""
    rows = rows[rows["status"] == "pending"]
    odds = odds[odds["prediction_id"].isin(rows["prediction_id"])]
    captured_at = odds["captured_at"].max() if len(odds) else None
    odds = odds[odds["captured_at"] == captured_at]
    books = odds.drop_duplicates("book").sort_values("book")
    return {
        "schema_version": SCHEMA_VERSION,
        "event": _event_header(rows),
        "captured_at": captured_at,
        "books": [
            {"id": str(b["book"]), "name": str(b["book_name"])}
            for _, b in books.iterrows()
        ],
        "bouts": [
            {
                "id": str(row["prediction_id"]),
                "weight_class": text(row["weight_class"]),
                "fighter_a": {"id": str(row["fighter_a_id"]),
                              "name": str(row["fighter_a_name"])},
                "fighter_b": {"id": str(row["fighter_b_id"]),
                              "name": str(row["fighter_b_name"])},
                "prob_a": number(row["prob_a"]),
                "offers": [
                    _offer(row["prob_a"], o) for _, o in
                    odds[odds["prediction_id"] == row["prediction_id"]].iterrows()
                ],
            }
            for _, row in rows.iterrows()
        ],
    }


def build_results(predictions: pd.DataFrame) -> dict:
    stats = accuracy_summary(predictions)
    done = predictions[predictions["status"].isin(["reconciled", "no_result"])]
    done = done.sort_values("event_date", ascending=False, kind="stable")
    events = []
    for _, group in done.groupby("event_id", sort=False):
        events.append({
            **_event_header(group),
            "bouts": [
                {
                    "id": str(row["prediction_id"]),
                    "weight_class": text(row["weight_class"]),
                    "fighter_a": {"id": str(row["fighter_a_id"]),
                                  "name": str(row["fighter_a_name"])},
                    "fighter_b": {"id": str(row["fighter_b_id"]),
                                  "name": str(row["fighter_b_name"])},
                    "prob_a": number(row["prob_a"]),
                    "predicted_winner_id": text(row["predicted_winner_id"]),
                    "actual_winner_id": text(row["actual_winner_id"]),
                    "method": text(row["actual_method"]),
                    "correct": None if pd.isna(row["correct"]) else bool(row["correct"]),
                    "model_version": text(row["model_version"]),
                }
                for _, row in group.iterrows()
            ],
        })
    return {
        "schema_version": SCHEMA_VERSION,
        "summary": {"scored": stats["n"], "accuracy": number(stats["accuracy"]),
                    "brier": number(stats["brier"])},
        "by_model": [
            {"model_version": name, "scored": s["n"],
             "accuracy": number(s["accuracy"]), "brier": number(s["brier"])}
            for name, s in sorted(stats["by_model"].items(), reverse=True)
        ],
        "pending": int((predictions["status"] == "pending").sum()),
        "events": events,
    }


def _evaluation(meta: dict) -> dict:
    """The most trustworthy accuracy on record for the current model.

    Older bundles have only the holdout, which flatters the model because career
    averages include fights that came later.
    """
    walk = meta.get("walk_forward") or {}
    if walk.get("folds"):
        folds = walk["folds"]
        return {"method": "walk_forward",
                "accuracy": number(walk["pooled"][meta["model_name"]]["accuracy"]),
                "fights": sum(f["n"] for f in folds),
                "from": str(folds[0]["start"])[:10], "to": str(folds[-1]["end"])[:10]}
    return {"method": "holdout",
            "accuracy": number(meta["metrics"][meta["model_name"]]["accuracy"]),
            "fights": meta["test_rows"], "from": str(meta["cutoff"])[:10], "to": None}


def build_model_status(bundle: ModelBundle, raw, retrain_log: list[dict]) -> dict:
    fighters, fights, _ = raw
    meta = bundle.metadata
    return {
        "schema_version": SCHEMA_VERSION,
        "version": bundle.model_version,
        "algorithm": meta["model_name"],
        "train_fights": meta["train_rows"],
        "test_fights": meta["test_rows"],
        "test_from": meta["cutoff"],
        "evaluation": _evaluation(meta),
        "feature_count": len(bundle.feature_cols),
        "features": list(bundle.feature_cols),
        "weight_classes": weight_classes(bundle),
        "candidates": [
            {"algorithm": name,
             "metrics": {k: number(v) for k, v in metrics.items()}}
            for name, metrics in meta["metrics"].items()
        ],
        "data": {"through": str(fights["event_date"].max().date()),
                 "fights": len(fights), "fighters": len(fighters)},
        "retrains": [
            {key: entry[key] for key in
             ("at", "promoted", "reason", "old_version", "new_version")}
            for entry in reversed(retrain_log[-RETRAIN_HISTORY:])
        ],
    }


def build_fighter_index(fighter_features: pd.DataFrame) -> dict:
    """Search index only: enough to pick a fighter and tell namesakes apart."""
    ordered = fighter_features.sort_values(["name", "fighter_id"])
    return {
        "schema_version": SCHEMA_VERSION,
        "fighters": [
            {
                "id": str(f["fighter_id"]),
                "name": text(f["name"]) or str(f["fighter_id"]),
                "wins": integer(f["wins"]),
                "losses": integer(f["losses"]),
                "ties": integer(f["ties"]),
                "weight_lb": integer(f["weight_lb"]),
            }
            for _, f in ordered.iterrows()
        ],
    }


def _write_matchup_runtime(
    out: Path, model_dir: Path, features: pd.DataFrame, histories: dict
) -> None:
    out.mkdir(parents=True, exist_ok=True)
    for name in ("model.joblib", "metadata.json"):
        shutil.copyfile(model_dir / name, out / name)
    features.to_csv(out / "fighter_features.csv", index=False)
    recent = {i: fights[:RECENT_FIGHTS] for i, fights in histories.items()}
    (out / "recent_fights.json").write_text(
        json.dumps(recent, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    # A pickled scikit-learn model is only safe to load on the version that made it.
    (out / "requirements.txt").write_text(
        "".join(f"{package}=={version(package)}\n" for package in RUNTIME_PACKAGES)
    )


def export_site(
    out_dir: Path,
    data_dir: Path | None = None,
    model_dir: Path | None = None,
    today: str | None = None,
    max_data_age_days: int | None = None,
) -> dict:
    """Build, validate, then write all site files. Returns the manifest.

    Nothing is written if any document breaks the contract, or if
    max_data_age_days is given and the newest stored fight is older than that.
    """
    data_dir = data_dir if data_dir is not None else config.DATA_DIR
    model_dir = model_dir if model_dir is not None else config.CURRENT_MODEL_DIR
    today = today if today is not None else date.today().isoformat()

    raw = load_raw(data_dir / "raw")
    through = raw[1]["event_date"].max()
    age = (pd.Timestamp(today) - through).days
    if max_data_age_days is not None and age > max_data_age_days:
        raise StaleDataError(
            f"Newest fight is {through.date()}, {age} days old "
            f"(limit {max_data_age_days}). The data source may have stopped updating."
        )

    bundle = load_model_bundle(model_dir)
    features = load_fighter_features(data_dir / "prepared")
    predictions = load_predictions(data_dir / "predictions.csv")
    rows = next_event_rows(predictions, today)
    odds = load_odds(data_dir / "odds.csv")
    histories = fight_histories(raw)

    documents = {
        "next_event": build_next_event(rows, features, histories),
        "value_bets": build_value_bets(rows, odds),
        "cards": build_cards(predictions, odds, features, histories,
                             load_sections(data_dir / "card_sections.csv")),
        "results": build_results(predictions),
        "model": build_model_status(
            bundle, raw, load_retrain_log(model_dir.parent)),
        "fighters": build_fighter_index(features),
    }
    documents["manifest"] = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "model_version": bundle.model_version,
        "data_through": str(through.date()),
        "files": [f"{name}.json" for name in documents],
    }
    encoded = {}
    for name, document in documents.items():
        validate(name, document)
        encoded[name] = json.dumps(
            document, ensure_ascii=False, allow_nan=False, separators=(",", ":"))

    json_dir = out_dir / f"v{SCHEMA_VERSION}"
    json_dir.mkdir(parents=True, exist_ok=True)
    for name, body in encoded.items():
        (json_dir / f"{name}.json").write_text(body + "\n", encoding="utf-8")
    _write_matchup_runtime(out_dir / "matchup", model_dir, features, histories)
    return documents["manifest"]
