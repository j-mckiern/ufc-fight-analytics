# UFC Fight Analytics

Predict UFC fight outcomes using historical fighter stats and machine learning.

**Live site: [fight-analytics-picks.vercel.app](https://fight-analytics-picks.vercel.app)**

Twice a week, a scheduled job fetches new results, scores past picks, retrains if
there are new fights, predicts the upcoming cards and republishes the site.

## Results

The model picks the winner in about **61–65% of fights**. Its probabilities are
well calibrated: fights it calls 70/30 go that way about 70% of the time.

Earlier versions of this README reported 70.8% accuracy. That number was
inflated: the model was fed each fighter's career averages as of scrape time,
which include the results of the fights it was being tested on. Those inputs are
gone. Before and after, on the same fights (data through 3 October 2026,
logistic regression):

| | Fights | Accuracy | AUC | Log loss | Brier | Calibration error |
|---|---|---|---|---|---|---|
| **Holdout, from 3 April 2025** | 808 | | | | | |
| Before (leaky) | | 71.4% | 0.797 | 0.544 | 0.184 | 0.017 |
| **After** | | **64.7%** | **0.704** | **0.632** | **0.220** | **0.025** |
| **Walk-forward, 2014–2026** | 6,251 | | | | | |
| Before (leaky) | | 66.5% | 0.729 | 0.604 | 0.209 | 0.011 |
| **After** | | **61.4%** | **0.658** | **0.654** | **0.231** | **0.004** |

For log loss, Brier and calibration error, lower is better; always saying 50/50
scores 0.693 and 0.250 on the first two. *Walk-forward* means each year is
predicted by a model trained only on the years before it. It covers far more
fights than the holdout, so it is the better guide to what to expect.

Walk-forward by year, after the fix:

| Year | Fights | Accuracy | AUC | Log loss | Brier |
|---|---|---|---|---|---|
| 2014 | 493 | 57.8% | 0.596 | 0.685 | 0.245 |
| 2015 | 462 | 60.0% | 0.656 | 0.653 | 0.231 |
| 2016 | 483 | 62.5% | 0.658 | 0.658 | 0.232 |
| 2017 | 445 | 61.1% | 0.650 | 0.658 | 0.233 |
| 2018 | 468 | 64.3% | 0.676 | 0.650 | 0.229 |
| 2019 | 505 | 58.8% | 0.612 | 0.674 | 0.241 |
| 2020 | 442 | 61.1% | 0.651 | 0.658 | 0.232 |
| 2021 | 495 | 60.0% | 0.649 | 0.659 | 0.233 |
| 2022 | 505 | 61.2% | 0.656 | 0.650 | 0.230 |
| 2023 | 503 | 59.4% | 0.664 | 0.648 | 0.229 |
| 2024 | 511 | 63.0% | 0.683 | 0.641 | 0.225 |
| 2025 | 515 | 65.4% | 0.694 | 0.635 | 0.222 |
| 2026 | 424 | 63.7% | 0.705 | 0.633 | 0.221 |

### How the model is chosen

Three candidates are compared by log loss on ten one-year walk-forward windows
that all end before the holdout starts. The holdout plays no part in the choice:

| Candidate | Walk-forward log loss (decides) | Holdout accuracy | Holdout log loss |
|---|---|---|---|
| **Logistic regression** (saved) | **0.655** | 64.7% | 0.632 |
| Random forest | 0.662 | 66.7% | 0.636 |
| Gradient boosting | 0.662 | 66.0% | 0.636 |

The random forest got more holdout picks right, but 2 points on 808 fights is
within chance, and switching because of it would bring back the bias this setup
avoids. `just model-info` prints the current model's full numbers, including
every fold and the calibration table. Accuracy on saved predictions is tracked
separately in `data/predictions.csv` (see the Review & Retrain page).

### Known limitations

- About 1 in 20 fighters have no known date of birth. Where only an age was
  stored, it is estimated from the whole-year age scraped on 18 March 2026,
  accurate to within six months. Ages are then computed as of each fight.
- Height, reach and stance come from the current profile. They rarely change,
  but they are often missing for fighters with short UFC careers. Gaps are
  filled with the weight class's median.
- The data has no clock time for finishes, so per-minute rates assume a finish
  came halfway through its last round.
- History covers UFC fights only. A fighter's record elsewhere isn't used, so
  debuts are rated as average newcomers.
- No fight-camp, injury, short-notice, or betting-line features.
- The Elo step size was picked from three values using the pre-holdout
  walk-forward windows, so those scores are very slightly optimistic.
- Fighters with no profile at all are skipped with a warning rather than
  predicted.

## Project Structure

```
ufc-fight-analytics/
├── src/ufc/                 # Installable package (all pipeline logic)
│   ├── config.py            # Paths + modeling constants
│   ├── scraping/            # Data sources: results, upcoming cards, odds
│   ├── features/            # Cleaning, pre-fight history + Elo, feature transform
│   ├── modeling/            # Training, evaluation, model bundles, prediction
│   ├── tracking/            # Predictions store, result reconciliation, retrain
│   └── cli.py               # `ufc` command-line entry point
├── app/                     # Streamlit UI (matchup, card, value-bets, review, model)
├── web/                     # Website (Next.js) + the Python matchup function
├── notebooks/exploration.ipynb  # EDA + model diagnostics (imports ufc.*)
├── tests/                   # pytest suite with synthetic + saved-HTML fixtures
├── data/
│   ├── fighter_aliases.csv  # Names the sources spell differently
│   ├── raw/                 # Fetched CSVs, updated incrementally (gitignored)
│   ├── prepared/            # Regenerated by `just prepare` (gitignored)
│   └── predictions.csv      # Every saved prediction + reconciled result (gitignored)
└── models/                  # Gitignored
    ├── current/             # Active bundle: model.joblib + metadata.json
    └── archive/             # Previous bundles
```

## How It Works

1. **Scrape** — `just scrape` pulls only events it hasn't seen (tracked in
   `data/raw/events.csv`) and refreshes profiles of fighters who fought.
2. **Prepare** — each fighter's running totals (strikes, takedowns and control,
   both landed and allowed), results, Elo rating and layoff are computed from
   fights before each date. Every feature is the difference between the two
   fighters. Prediction uses the same code with history up to today, and a test
   replays past events to check it builds identical rows.
3. **Train** — candidates are compared on walk-forward windows, the best is
   scored once on the most recent 18 months, saved with its metadata, and the
   previous bundle is archived. Swapping the two fighters always gives the
   mirrored probability.
4. **Predict** — pick a matchup in the app, or predict a whole upcoming card
   (scraped live). Saving a card records the predictions as pending.
5. **Review & retrain** — after the event, one click fetches results, matches
   them to pending predictions (by fighter-id pair, robust to card shuffles and
   duplicate names), shows hit rate + Brier score, and retrains on approval.

## Quickstart

```bash
uv sync            # install dependencies (installs the ufc package editable)
just scrape        # download every past fight
just train         # build features + model; needed once, and after feature changes
just web           # website at http://localhost:3000 (needs Node 24)
just app           # launch the Streamlit UI

# or headless:
just scrape                    # update data/raw incrementally
just train                     # rebuild features + retrain (about a minute)
just predict-card --save       # predict the next event and record it
just predict-card --save --all # every announced card; picks refresh until event day
just update-results            # after the event: fetch results + score
just test                      # run the test suite
```

API keys go in a file named `.env` in the project folder, which git ignores and every
`just` command loads:

```
ODDS_API_KEY=your-key-here
```

## Website

`just web` exports the current data to `web/.data`, builds the site and starts it
with the matchup service. The site only reads: save cards, fetch results and
retrain with the commands above, then run `just web-data` to refresh it.

- **Fight card**: every saved card split into main card, prelims and early prelims, with a
  full breakdown per fight. The split comes from Wikipedia: `just predict-card --save` looks
  it up, and `just save-sections` checks again if it wasn't announced yet
- **Value bets**: fights where a saved sportsbook price pays more than the model's chance suggests
- **Matchup**: any two fighters against each other
- **Results**: each saved pick against what happened
- **Model**: what it uses, what it can't see and how it was tested

## Trying it out

`just app` opens the Streamlit UI; a good walkthrough:

1. **Matchup** — pick two fighters (try "Bruno Silva" to see duplicate-name
   disambiguation) and a weight class; get a probability.
2. **Fight Card** — select the next event; note the debut-fighter warning rows;
   click *Save predictions*.
3. **Value Bets** — pick the next event and a sportsbook; the model's win
   probabilities are compared against that book's live odds (from The Odds API)
   to flag fights where the price offers positive expected value.
4. **Model** — check the current model, metrics, and training date.
5. **Review & Retrain** — after the event happens, click *Fetch results*,
   review predicted vs actual, then *Approve & retrain*.

Every step has a headless equivalent: `just scrape`, `just train`,
`just predict-card --save`, `just update-results`, `just model-info`.

## Tech Stack

- **Python 3.14** with uv for dependency management
- **scikit-learn** for model training
- **pandas / numpy** for data processing
- **requests** for fetching data; BeautifulSoup for the older ufcstats.com parsers
- **Next.js** for the website, **Streamlit** for the original UI
- **pytest** for tests, **just** for task running

Note: data and models are not in this repository. The live site's are kept in a
private one, and `just scrape` and `just train` build a local set from the public
source. A first scrape skips a few events whose fighters can't be matched safely.

## Hosting

The website runs on Vercel and the update job on GitHub Actions. [docs/hosting.md](docs/hosting.md)
describes both, and the data files the site reads.

## Data sources

| Data | Source | Account |
|---|---|---|
| Results, fight stats, fighter details | [Greco1899/scrape_ufc_stats](https://github.com/Greco1899/scrape_ufc_stats) (GPL-3.0) | None |
| Upcoming cards | [Wikipedia](https://en.wikipedia.org/wiki/List_of_UFC_events) (CC BY-SA 4.0) | None |
| Betting odds | [The Odds API](https://the-odds-api.com/) | Free key |

For odds, get a free key and put it in `.env` as `ODDS_API_KEY` (see Quickstart). Each refresh of an event's
odds uses 1 of the 500 free monthly credits.

If a fighter cannot be matched safely, the update skips that event and prints a
warning naming them. Add a row to `data/fighter_aliases.csv` and run it again.

ufcstats.com now blocks automated access, so it is no longer contacted. How the
sources were chosen: [docs/data-sources.md](docs/data-sources.md).
