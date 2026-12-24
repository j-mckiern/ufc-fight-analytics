# Hosting and automatic updates

The site is live at [fight-analytics-picks.vercel.app](https://fight-analytics-picks.vercel.app). The update job runs every Tuesday and Friday at 14:17 UTC. Limits were checked in the linked official docs on 2026-12-23.

## Architecture

```
Private state repository                      Public code repository (this one)
  update.yml, run by GitHub Actions  <------    Python package, checked out by the job
  data/  models/  site/                         web/  Next.js site
        |                                              |
        | 1. commit new state                          |
        | 2. call the Vercel deploy hook               |
        +----------------> Vercel build <--------------+
                           pages from site/v1/*.json
                           matchup function from site/matchup/
```

Each run does this, in order:

1. Fetch new results and reconcile saved predictions.
2. Retrain if new fights arrived, and keep the new model only if it passes the gate.
3. Save or refresh predictions for every announced card, then current odds. Predictions lock on the day of the event.
4. Export the site data, commit everything, and trigger a site build.

State is committed only at the end, so a failed run publishes nothing. Retraining and odds are exceptions: if either fails, the run still publishes, because predictions can only be recorded before an event. It is then marked failed so you get the alert.

### Keeping the data private

The sources are listed in [data-sources.md](data-sources.md). The Odds API forbids offering its data as downloadable files. The design applies that rule to everything it stores.

**Storage.** Raw data (`data/raw/`), predictions and odds snapshots (`data/odds.csv`) live only in the private state repository. The older data, predictions and model committed here are a frozen copy. New data is never added to this repository.

**Reading and writing.** The job runs in the state repository, so its checkout already contains the data. `UFC_DATA_DIR` and `UFC_MODELS_DIR` point the package at that checkout. The job checks out this public repository separately, without credentials, and pushes its results back with the built-in token, which cannot write to any other repository. Its logs are private too.

**Could the site's JSON count as a downloadable dataset?** Possibly, if served as files, so treat it that way:

| File | If public | Rule for the site |
|---|---|---|
| `fighters.json` | Riskiest: every fighter's name, record and weight | Search on the server and return a few matches |
| `matchup/fighter_features.csv` | Clearly a dataset: every fighter's statistics | Bundle with the function only |
| `value_bets.json` | Every saved sportsbook's prices for one card | Render on the server |
| `next_event.json`, `cards.json`, `results.json` | Small, but still files of provider data | Render on the server |
| `model.json`, `manifest.json` | Our own numbers | No restriction |

So nothing under `site/` goes in `public/`, no route returns a whole file, and the site offers no export button. A Next.js page also sends the browser any data passed to its client components, so pass only what is displayed. This is a cautious reading, not legal advice.

**Alternative considered: make this repository private**

| | Private state repository (chosen) | One private repository |
|---|---|---|
| Code visible to others | Yes | No |
| Actions cost of the update job | Uses the private allowance | The same |
| Actions cost of tests on this code | Free, because the repository is public | Uses the private allowance |
| Schedule pause after 60 days | Not documented for private repositories | The same |
| Extra parts | A second repository and a deploy key for Vercel | None |
| Vercel Hobby | Builds from this public repository | [Commits must be authored by the account owner](https://vercel.com/docs/git), so the job's own commits may not deploy |

The [private allowance](https://docs.github.com/en/billing/concepts/product-billing/github-actions) on GitHub Free is $12 of compute a month, about 2,000 minutes on a standard Linux runner. The update job needs roughly 10, so cost does not decide this. The choice is between public code and fewer parts. Going private would not recall copies or forks people already have.

## Matchup predictions

**Decision: a small Python function on Vercel**, calling `ufc.site.matchup.matchup_response`.

| | Precomputed | Python function | In the browser |
|---|---|---|---|
| Size | About 9 MB compressed for 2,296 fighters in one weight class, 131 MB for 14 | About 333 MB with compiled bytecode, 2.3 MB of it model and fighter data | Under 0.2 MB |
| Model changes | Any model | Any model | Rewrite for each model type |
| Feature code | Shared | Shared | A third copy to keep in step |
| Speed | Instant | About 0.25 seconds on the live site; can be slower after idle | Instant |

- Weight class cannot be dropped to shrink the table: it moved the probability by up to 4.8 points in a 100-pair sample.
- The function is under the documented [500 MB Python limit](https://vercel.com/docs/functions/limitations) but over the 225 MB at which Vercel's builder stops without large function support. New projects have that support by default. If a build fails with `LAMBDA_SIZE_EXCEEDED`, set `VERCEL_SUPPORT_LARGE_FUNCTIONS` to `1` in the project's settings.
- The function has its own `requirements.txt`, copied from `site/matchup/` during the build. The main `pyproject.toml` includes Jupyter and Streamlit. The exported file pins the scikit-learn version that saved the model.
- Listing the fighters in the other order gives the mirrored answer. A precomputed table could use that to halve in size, but it would be rewritten in the state repository on every run, so the function still wins.

## Data contract

`ufc export-site --out DIR` writes the files below. Every document is checked against [`src/ufc/site/schema/v1.json`](../src/ufc/site/schema/v1.json) before anything is written. The schema can also generate TypeScript types.

| File | Page |
|---|---|
| `v1/manifest.json` | All: export time, model version, date of the newest fight |
| `v1/next_event.json` | Next event, with both fighters' profiles and last five fights |
| `v1/cards.json` | Every saved card, newest first: both fighters, main card or prelims, picks, sportsbook prices and results |
| `v1/value_bets.json` | Every saved sportsbook price, with implied probability, edge and expected value |
| `v1/results.json` | Track record: accuracy, Brier score, every scored prediction |
| `v1/model.json` | Model status, candidate metrics, last 20 gate decisions |
| `v1/fighters.json` | Fighter search for the matchup page, on the server only |
| `matchup/` | Inputs for the matchup function, whose response follows the `matchup` definition |

- `event` is `null` when no upcoming card is saved.
- A bout with status `no_prediction` has a fighter we have no data for.
- Any field change that could break the site gets a new version, written to `v2/`. Keep writing `v1/` until the site has moved.

## Retrain gate

`ufc retrain` trains a candidate, then scores it and the current model on the same fights: those after both models' training cutoffs, using the current feature code. The candidate wins if its log loss is equal or lower. Every decision goes to `models/retrain_log.jsonl`.

- The current model stays if fewer than 100 fights can be shared, or if it needs features that no longer exist. In the second case the current model is unsafe to use, so run `ufc train`, which skips the gate.
- There is no tolerance. On real data, a model with a log loss of 0.5442 lost to July's 0.5439, a gap too small to mean much. If the model stops updating for months, consider allowing a small margin.
- The candidate is picked on walk-forward windows that end before the holdout, so these recent fights play no part in choosing it.
- A retrain has not yet run on GitHub. The first is due after the card on 16 January 2027.

## Secrets

| Secret | Where | Purpose |
|---|---|---|
| `ODDS_API_KEY` | State repository, Actions secrets | Fetching odds. No other source needs a key |
| `VERCEL_DEPLOY_HOOK` | State repository, Actions secrets | Starting a site build. [Anyone with the URL can deploy](https://vercel.com/docs/deploy-hooks) |
| `STATE_REPO_KEY` | Vercel, build environment | Private half of a read-only deploy key on the state repository. It does not expire |

If the deploy key is removed, builds fail and the last good site stays up. Create a new one the same way.

## Failure alerts

- **A run fails:** GitHub [notifies the schedule's author](https://docs.github.com/en/actions/concepts/workflows-and-actions/notifications-for-workflow-runs). Turn on Actions failure emails in your notification settings.
- **The source quietly stops updating:** the export fails once the newest fight is over 45 days old. That allows for the year-end break.
- **Runs stop altogether:** no email is sent, so the site shows a notice once `generated_at` is over 8 days old.
- **Gap:** `ufc update-results` succeeds even if some events could not be fetched. They are retried next run, but nothing alerts on it.

## Cost

| Item | Monthly |
|---|---|
| GitHub Actions | $0. About 9 runs of a minute each, more when it retrains, out of the [$12 included](https://docs.github.com/en/billing/concepts/product-billing/github-actions). Without a payment method, runs stop instead of billing |
| Vercel Hobby | $0. Includes 100 GB of transfer, 1 million function calls and 4 hours of CPU ([limits](https://vercel.com/docs/plans/hobby)) |
| Results and cards | $0 |
| Odds | $0. Each run uses 1 of 500 free monthly credits |

[Vercel's terms](https://vercel.com/legal/terms) limit Hobby to "personal or non-commercial use" and do not define commercial. Sportsbook affiliate links or ads on the value bets page would be hard to call non-commercial; plan on [Pro at $20](https://vercel.com/pricing) before adding any.

Vercel lists scrapers as [never fair use](https://vercel.com/docs/limits/fair-use-guidelines), so all fetching stays in GitHub Actions.

## Rollback

- **Bad site build:** use Vercel's [Instant Rollback](https://vercel.com/docs/instant-rollback). On Hobby it reaches only the previous deployment. New builds then stay off the live site until you promote one.
- **Bad model or data:** run `git revert` on that update in the state repository, push, and call the deploy hook. Model, features and JSON go back together. Later predictions are reverted too, so to undo only a model, restore `models/current/` from an older commit and run the workflow.

## Setup

All of this is done. Follow it again only to rebuild the hosting from scratch. After changing the site's address, redeploy: the matchup page reads the address when it is built.

1. The private repository is `j-mckiern/ufc-fight-analytics-data`: the contents of `deploy/state-repo/`, plus `data/` and `models/`. Its Actions secret `ODDS_API_KEY` holds the odds key.
2. Create an SSH key pair and add the public half to that repository as a deploy key, without write access.
3. Create the Vercel project from this repository with `web` as its root directory and the private half as the environment variable `STATE_REPO_KEY`.
4. Create a deploy hook for `main` and save its address as the Actions secret `VERCEL_DEPLOY_HOOK` in the private repository.
5. Run the workflow by hand, check the site, then uncomment the schedule.

`web/vercel.json` holds the build settings. On Vercel, `web/scripts/fetch-state.ts` runs after `npm ci` and brings in the exported data and `src/ufc`. Only `main` is deployed.
