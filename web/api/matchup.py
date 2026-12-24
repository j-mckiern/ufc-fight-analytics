"""Predict any two fighters: GET /api/matchup?a=FIGHTER_ID&b=FIGHTER_ID

Vercel serves the `handler` class. Locally, `just web` runs this file directly.
"""

import json
import os
import sys
from datetime import date
from functools import cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pandas as pd

from ufc.modeling.predict import FighterNotFoundError
from ufc.modeling.registry import load_model_bundle
from ufc.site.matchup import matchup_response, shared_weight_class

DATA_DIR = Path(os.environ.get("SITE_DATA_DIR", Path(__file__).parents[1] / ".data"))


@cache
def _runtime():
    runtime = DATA_DIR / "matchup"
    return (
        load_model_bundle(runtime),
        pd.read_csv(runtime / "fighter_features.csv"),
        json.loads((runtime / "recent_fights.json").read_text(encoding="utf-8")),
    )


def respond(query: str) -> tuple[int, dict]:
    params = parse_qs(query)
    a, b = params.get("a", [""])[0], params.get("b", [""])[0]
    if not a or not b:
        return 400, {"error": "Pick two fighters."}
    bundle, features, recent = _runtime()
    try:
        return 200, matchup_response(
            bundle, features, a, b, shared_weight_class(bundle, recent, a, b),
            date.today().isoformat(), recent,
        )
    except ValueError as exc:
        return 400, {"error": str(exc)}
    except FighterNotFoundError:
        return 404, {"error": "We have no fights on record for one of these fighters."}


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        status, body = respond(urlsplit(self.path).query)
        payload = json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8602
    _runtime()
    ThreadingHTTPServer(("127.0.0.1", port), handler).serve_forever()
