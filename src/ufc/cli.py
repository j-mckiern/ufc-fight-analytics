"""Command-line entry points: ufc <command>."""

import argparse
import json

from ufc import config


def cmd_scrape(args) -> None:
    from ufc.scraping.pipeline import scrape_new

    scrape_new()


def cmd_prepare(args) -> None:
    from ufc.features.build import build_training_data, save_prepared

    data = build_training_data()
    out = save_prepared(data)
    print(f"Prepared data written to {out}")
    print(f"  train: {len(data.train)} rows (before {data.params.cutoff})")
    print(f"  test:  {len(data.test)} rows")
    print(f"  fighters: {len(data.fighter_features)}")
    print(f"  features: {len(data.params.feature_cols)}")


def cmd_train(args) -> None:
    from ufc.features.build import build_training_data, save_prepared
    from ufc.modeling.train import train_and_save

    data = build_training_data()
    save_prepared(data)
    metadata = train_and_save(data)
    def _print_scores(scores: dict) -> None:
        for name, m in scores.items():
            marker = " <- saved" if name == metadata["model_name"] else ""
            print(f"  {name:20s} acc {m['accuracy']:.3f}  auc {m['auc']:.3f}  "
                  f"log loss {m['log_loss']:.3f}  brier {m['brier']:.3f}  "
                  f"ece {m['ece']:.3f}{marker}")

    folds = metadata["walk_forward"]["folds"]
    if folds:
        print(f"Walk-forward, {folds[0]['start']} to {folds[-1]['end']} "
              f"({sum(f['n'] for f in folds)} fights; chooses the model):")
        _print_scores(metadata["walk_forward"]["pooled"])
    print(f"Holdout, from {metadata['cutoff']} ({metadata['test_rows']} fights; "
          f"report only, trained on {metadata['train_rows']}):")
    _print_scores(metadata["metrics"])
    print(f"Bundle saved to {config.CURRENT_MODEL_DIR} "
          f"(version {metadata['trained_at']})")


def _print_card_results(results: list[dict]) -> None:
    for r in results:
        if r["status"] == "ok":
            a, b = r["fighter_a_name"], r["fighter_b_name"]
            mark_a = "*" if r["prob_a"] > 0.5 else " "
            mark_b = "*" if r["prob_a"] <= 0.5 else " "
            print(f"  {mark_a}{a:28s} {r['prob_a']:6.1%}  vs  "
                  f"{1 - r['prob_a']:6.1%} {b}{mark_b} ({r['weight_class']})")
        else:
            print(f"   {r['fighter_a_name']} vs {r['fighter_b_name']}: "
                  f"no prediction — {r['reason']}")


def cmd_predict_card(args) -> None:
    from ufc.features.build import load_fighter_features
    from ufc.modeling.predict import predict_card
    from ufc.modeling.registry import load_model_bundle
    from ufc.scraping.http import make_session
    from ufc.scraping.sources import SourceError
    from ufc.scraping.upcoming import scrape_upcoming_card, scrape_upcoming_events
    from ufc.tracking.store import save_card

    session = make_session()
    events = scrape_upcoming_events(session)
    if not events:
        print("No upcoming events found.")
        return
    if args.event_id:
        matches = [e for e in events if e["event_id"] == args.event_id]
        if not matches:
            print(f"Event {args.event_id} not found. Upcoming events:")
            for e in events:
                print(f"  {e['event_id']}  {e['date']}  {e['name']}")
            return
        events = matches
    elif not args.all:
        events = events[:1]

    bundle = load_model_bundle()
    fighter_features = load_fighter_features()
    for n, event in enumerate(events):
        print(f"{event['name']} — {event['date']}")
        try:
            bouts = scrape_upcoming_card(event["url"], session)
        except SourceError as exc:
            # Far-off events often have no page yet; the next one has to work.
            if n == 0:
                raise
            print(f"  Skipped: {exc}\n")
            continue
        results = predict_card(bundle, fighter_features, bouts, event_date=event["date"])
        if not any(r["status"] == "ok" for r in results):
            print("  No bouts to predict yet.\n")
            continue
        _print_card_results(results)
        if args.save:
            counts = save_card(results, event)
            print("  Saved: " + ", ".join(f"{v} {k}" for k, v in counts.items()))
        print()

    if args.save:
        cmd_save_sections(args)
    else:
        print("(run with --save to record these predictions)")


def cmd_update_results(args) -> None:
    from ufc.scraping.pipeline import scrape_new
    from ufc.tracking.reconcile import accuracy_summary, reconcile
    from ufc.tracking.store import load_predictions, save_predictions

    if not args.no_scrape:
        scrape_new()

    predictions = load_predictions()
    if len(predictions) == 0:
        print("No saved predictions yet. Run `ufc predict-card --save` first.")
        return

    predictions, matched = reconcile(predictions)
    save_predictions(predictions)
    print(f"\nMatched {matched} pending predictions to results.")

    recent = predictions[predictions["reconciled_at"].notna()].sort_values(
        "event_date", ascending=False
    )
    for _, r in recent.head(20).iterrows():
        if r["status"] == "reconciled":
            outcome = "HIT " if r["correct"] else "MISS"
            winner = (
                r["fighter_a_name"]
                if str(r["actual_winner_id"]) == str(r["fighter_a_id"])
                else r["fighter_b_name"]
            )
            print(f"  {outcome} {r['event_date']}  {r['fighter_a_name']} vs "
                  f"{r['fighter_b_name']} -> {winner} ({r['actual_method']})")
        elif r["status"] == "no_result":
            print(f"  ---- {r['event_date']}  {r['fighter_a_name']} vs "
                  f"{r['fighter_b_name']} -> {r['actual_method']} (excluded)")

    stats = accuracy_summary(predictions)
    if stats["n"]:
        print(f"\nLifetime: {stats['accuracy']:.1%} accuracy, "
              f"Brier {stats['brier']:.3f} over {stats['n']} predictions")
    pending = int((predictions["status"] == "pending").sum())
    if pending:
        print(f"{pending} predictions still pending (events not yet fought/scraped).")


def cmd_model_info(args) -> None:
    from ufc.modeling.registry import load_model_bundle

    bundle = load_model_bundle()
    meta = {k: v for k, v in bundle.metadata.items() if k != "prep_params"}
    print(json.dumps(meta, indent=2))


def cmd_retrain(args) -> None:
    from ufc.tracking.retrain import approve_and_retrain

    print(approve_and_retrain()["reason"])


def cmd_save_odds(args) -> None:
    from datetime import date

    from ufc.scraping.http import make_session
    from ufc.scraping.odds import event_odds, fetch_feed, fetch_upcoming_odds_events
    from ufc.tracking.odds_store import append_odds, find_odds_event
    from ufc.tracking.store import load_predictions, upcoming_rows

    today = date.today().isoformat()
    upcoming = upcoming_rows(load_predictions(), today)
    if len(upcoming) == 0:
        print("No saved predictions for an upcoming event.")
        return
    session = make_session()
    events = fetch_upcoming_odds_events(session, today)
    feed = fetch_feed(session)  # one credit, however many cards are saved
    for _, rows in upcoming.groupby("event_id", sort=False):
        name = rows.iloc[0]["event_name"]
        event = find_odds_event(events, str(rows.iloc[0]["event_date"]))
        if event is None:
            print(f"{name}: not listed on that date.")
            continue
        added = append_odds(rows, event_odds(session, event, feed))
        print(f"Saved {added} prices for {name}.")


def cmd_save_sections(args) -> None:
    from datetime import date

    import requests

    from ufc.scraping.http import make_session
    from ufc.tracking.section_store import update_sections
    from ufc.tracking.store import load_predictions

    try:
        placed = update_sections(
            load_predictions(), make_session(), date.today().isoformat())
    except requests.RequestException as exc:
        # The site still works without them, so never fail an update over this.
        print(f"Could not look up main card and prelims: {exc}")
        return
    print(f"Placed {placed} fights on the main card or prelims.")


def cmd_export_site(args) -> None:
    from pathlib import Path

    from ufc.site.export import StaleDataError, export_site

    try:
        manifest = export_site(
            Path(args.out), max_data_age_days=args.max_data_age_days
        )
    except StaleDataError as exc:
        raise SystemExit(f"Not exported: {exc}")
    print(f"Exported {len(manifest['files'])} files to {args.out} "
          f"(model {manifest['model_version']}, data through "
          f"{manifest['data_through']}).")


def main() -> None:
    parser = argparse.ArgumentParser(prog="ufc", description="UFC fight analytics")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser(
        "scrape", help="Add new completed events to data/raw"
    ).set_defaults(func=cmd_scrape)
    sub.add_parser("prepare", help="Build prepared datasets from data/raw").set_defaults(
        func=cmd_prepare
    )
    sub.add_parser("train", help="Rebuild data and train the model").set_defaults(
        func=cmd_train
    )
    predict_card = sub.add_parser(
        "predict-card", help="Predict an upcoming event's card"
    )
    predict_card.add_argument("--event-id", help="Upcoming event id (default: next)")
    predict_card.add_argument(
        "--all", action="store_true", help="Every announced card, not only the next"
    )
    predict_card.add_argument(
        "--save", action="store_true", help="Record predictions for later review"
    )
    predict_card.set_defaults(func=cmd_predict_card)

    update_results = sub.add_parser(
        "update-results", help="Scrape results and reconcile saved predictions"
    )
    update_results.add_argument(
        "--no-scrape", action="store_true", help="Reconcile against existing data only"
    )
    update_results.set_defaults(func=cmd_update_results)

    sub.add_parser("model-info", help="Show current model metadata").set_defaults(
        func=cmd_model_info
    )

    sub.add_parser(
        "retrain",
        help="Train a candidate; replace the model only if it does at least as well",
    ).set_defaults(func=cmd_retrain)
    sub.add_parser(
        "save-odds", help="Record current odds for the next saved event"
    ).set_defaults(func=cmd_save_odds)
    sub.add_parser(
        "save-sections", help="Look up which saved fights are main card or prelims"
    ).set_defaults(func=cmd_save_sections)
    export_site = sub.add_parser(
        "export-site", help="Write the website's JSON and matchup runtime"
    )
    export_site.add_argument("--out", default="site-data", help="Output directory")
    export_site.add_argument(
        "--max-data-age-days", type=int,
        help="Fail without writing if the newest stored fight is older than this",
    )
    export_site.set_defaults(func=cmd_export_site)

    args = parser.parse_args()
    from ufc.scraping.sources import SourceError

    try:
        args.func(args)
    except SourceError as exc:
        raise SystemExit(f"Error: {exc}")


if __name__ == "__main__":
    main()
