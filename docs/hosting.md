# Hosting and automatic updates

Limits were checked in the linked official docs on 2026-12-23.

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
3. Save predictions for the next card, then current odds.
4. Export the site data, commit everything, and trigger a site build.

State is committed only at the end, so a failed run publishes nothing. Retraining and odds are exceptions: if either fails, the run still publishes, because predictions can only be recorded before an event. It is then marked failed so you get the alert.

### Keeping the data private

No data provider is chosen yet. Both recommended ones (`docs/data-sources.md`, on the data-sources branch) allow storing their data and showing it on a site, but forbid offering it as a downloadable dataset or file. This design assumes that rule. If the final provider has no such rule, it still works.

**Storage.** Raw data (`data/raw/`), predictions and odds snapshots (`data/odds.csv`) live only in the private state repository. The old ufcstats data already committed here stays in this repository's history, but new data is never added to it.

**Reading and writing.** The job runs in the state repository, so its checkout already contains the data. `UFC_DATA_DIR` and `UFC_MODELS_DIR` point the package at that checkout. The job checks out this public repository separately, without credentials, and pushes its results back with the built-in token, which cannot write to any other repository. Its logs are private too.

**Could the site's JSON count as a downloadable dataset?** Possibly, if served as files, so treat it that way:

| File | If public | Rule for the site |
|---|---|---|
| `fighters.json` | Riskiest: every fighter's name, record and weight | Search on the server and return a few matches |
| `matchup/fighter_features.csv` | Clearly a dataset: every fighter's statistics | Bundle with the function only |
| `value_bets.json` | Every saved sportsbook's prices for one card | Render on the server |
| `next_event.json`, `cards.json`, `results.json` | Small, but still files of provider data | Render on the server |
| `model.json`, `manifest.json` | Our own numbers | No restriction |

So nothing under `site/` goes in `public/`, no route returns a whole file, and the site offers no export button. A Next.js page also sends the browser any data passed to its client components, so pass only what is displayed. This is a cautious reading, not legal advice. Ask the chosen provider to confirm it.

**Alternative: make this repository private**

| | Private state repository (recommended) | One private repository |
|---|---|---|
| Code visible to others | Yes | No |
| Actions cost of the update job | Uses the private allowance | The same |
| Actions cost of tests on this code | Free, because the repository is public | Uses the private allowance |
| Schedule pause after 60 days | Not documented for private repositories | The same |
| Extra parts | A second repository and a deploy key for Vercel | None |
| Vercel Hobby | Builds from this public repository | [Commits must be authored by the account owner](https://vercel.com/docs/git), so the job's own commits may not deploy |

The [private allowance](https://docs.github.com/en/billing/concepts/product-billing/github-actions) on GitHub Free is $12 of compute a month, about 2,000 minutes on a standard Linux runner. The update job needs roughly 45, so cost does not decide this. The choice is between public code and fewer parts. Going private would not recall copies or forks people already have.

## Matchup predictions

**Decision: a small Python function on Vercel**, calling `ufc.site.matchup.matchup_response`.

| | Precomputed | Python function | In the browser |
|---|---|---|---|
| Size | About 9 MB compressed for 2,296 fighters in one weight class, 131 MB for 14 | About 285 MB of libraries, 0.5 MB of model and features | Under 0.2 MB |
| Model changes | Any model | Any model | Rewrite for each model type |
| Feature code | Shared | Shared | A third copy to keep in step |
| Speed | Instant | About 35 ms, plus a few seconds after idle | Instant |

- Weight class cannot be dropped to shrink the table: it moved the probability by up to 4.8 points in a 100-pair sample.
- The function fits the [500 MB Python limit](https://vercel.com/docs/functions/limitations), and [Python 3.14 is supported](https://vercel.com/docs/functions/runtimes/python). Library sizes were measured on Linux locally, not in a Vercel build.
- Give the function its own `requirements.txt`, copied from `site/matchup/`. The main `pyproject.toml` includes Jupyter and Streamlit. The exported file pins the scikit-learn version that saved the model.
- Listing fighters in the other order currently changes the answer, by 2.6 points on average and up to 10.8. The model rework in progress makes both orders agree and reduces the role of weight class. That would make a table of about 5 MB possible, but it would be rewritten in the state repository on every run, so the function still wins.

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
- Today the candidate is also picked using these recent fights, which slightly favors it. The model rework in progress picks it on earlier fights instead.

## Secrets

| Secret | Where | Purpose |
|---|---|---|
| Data and odds API keys | State repository, Actions secrets | Fetching data |
| `VERCEL_DEPLOY_HOOK` | State repository, Actions secrets | Starting a site build. [Anyone with the URL can deploy](https://vercel.com/docs/deploy-hooks) |
| `STATE_REPO_KEY` | Vercel, build environment | Private half of a read-only deploy key on the state repository. It does not expire |

If the deploy key is removed, builds fail and the last good site stays up. Create a new one the same way.

## Failure alerts

- **A run fails:** GitHub [notifies the schedule's author](https://docs.github.com/en/actions/concepts/workflows-and-actions/notifications-for-workflow-runs). Turn on Actions failure emails in your notification settings.
- **The source quietly stops updating:** the export fails once the newest fight is over 45 days old. That allows for the year-end break.
- **Runs stop altogether:** no email is sent, so the site should show a warning when `generated_at` is over 8 days old.
- **Gap:** `ufc update-results` succeeds even if some events could not be fetched. They are retried next run, but nothing alerts on it.

## Cost

| Item | Monthly |
|---|---|
| GitHub Actions | $0. About 9 runs of 5 minutes (estimate) is about $0.30 of the [$12 included](https://docs.github.com/en/billing/concepts/product-billing/github-actions). Without a payment method, runs stop instead of billing |
| Vercel Hobby | $0. Includes 100 GB of transfer, 1 million function calls and 4 hours of CPU ([limits](https://vercel.com/docs/plans/hobby)) |
| Data source | $19 if the recommended plan is chosen, per `docs/data-sources.md` |
| Odds | $0 if the recommended free plan is chosen |

[Vercel's terms](https://vercel.com/legal/terms) limit Hobby to "personal or non-commercial use" and do not define commercial. Sportsbook affiliate links or ads on the value bets page would be hard to call non-commercial; plan on [Pro at $20](https://vercel.com/pricing) before adding any.

Vercel lists scrapers as [never fair use](https://vercel.com/docs/limits/fair-use-guidelines), so all fetching stays in GitHub Actions.

## Rollback

- **Bad site build:** use Vercel's [Instant Rollback](https://vercel.com/docs/instant-rollback). On Hobby it reaches only the previous deployment. New builds then stay off the live site until you promote one.
- **Bad model or data:** run `git revert` on that update in the state repository, push, and call the deploy hook. Model, features and JSON go back together. Later predictions are reverted too, so to undo only a model, restore `models/current/` from an older commit and run the workflow.

## Setup

1. The private repository is `j-mckiern/ufc-fight-analytics-data`: the contents of `deploy/state-repo/`, plus `data/` and `models/`. Its Actions secret `ODDS_API_KEY` holds the odds key.
2. Create an SSH key pair and add the public half to that repository as a deploy key, without write access.
3. Create the Vercel project from this repository with `web` as its root directory and these environment variables:
   - `STATE_REPO_KEY`: the private half from step 2.
   - `VERCEL_SUPPORT_LARGE_FUNCTIONS`: `1`. The matchup function is about 234 MB before compiled bytecode, just over the 225 MB standard limit.
4. Create a deploy hook for `main` and save its address as the Actions secret `VERCEL_DEPLOY_HOOK` in the private repository.
5. Run the workflow by hand, check the site, then uncomment the schedule.

`web/vercel.json` holds the build settings. On Vercel, `web/scripts/fetch-state.ts` runs after `npm ci` and brings in the exported data and `src/ufc`. Only `main` is deployed.
