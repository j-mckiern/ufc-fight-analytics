# Keys such as ODDS_API_KEY come from a .env file here or in a parent folder
set dotenv-load

default:
    @just --list

# Incrementally scrape new events, fights, and fighter profiles into data/raw
scrape:
    uv run ufc scrape

# Rebuild prepared datasets (train/test/fighter features) from data/raw
prepare:
    uv run ufc prepare

# Rebuild data and retrain the model (archives the previous bundle)
train:
    uv run ufc train

# Train a candidate and keep it only if it does at least as well as the current model
retrain:
    uv run ufc retrain

# Write the website's data files (see docs/hosting.md)
export-site *ARGS:
    uv run ufc export-site {{ARGS}}

# Predict the next upcoming event's card (add --save via: just predict-card --save)
predict-card *ARGS:
    uv run ufc predict-card {{ARGS}}

# Save the sportsbook prices for the next saved card
save-odds:
    uv run ufc save-odds

# Look up which saved fights are main card, prelims or early prelims
save-sections:
    uv run ufc save-sections

# Scrape results and reconcile saved predictions
update-results *ARGS:
    uv run ufc update-results {{ARGS}}

# Show current model metadata
model-info:
    uv run ufc model-info

# Launch the Streamlit app
app:
    uv run streamlit run app/streamlit_app.py

# Launch the website at http://localhost:3000 with the current data
web: web-data
    #!/usr/bin/env bash
    set -euo pipefail
    cd web
    [ -d node_modules ] || npm ci
    export MATCHUP_URL=http://127.0.0.1:8602  # the build reads this too
    npm run build
    uv run python api/matchup.py 8602 &
    trap "kill $!" EXIT
    npm run start

# Refresh the website's data (a running site picks it up on the next page load)
web-data:
    uv run ufc export-site --out web/.data

# Run the Python and website tests
test:
    uv run pytest
    cd web && npm test

# Execute the exploration notebook in place
notebook:
    uv run jupyter nbconvert --to notebook --execute --inplace notebooks/exploration.ipynb
