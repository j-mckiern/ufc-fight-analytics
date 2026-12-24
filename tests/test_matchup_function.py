"""The website's matchup endpoint, run against a real export of the test dataset."""

import importlib.util
import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from conftest import write_raw_dir
from ufc.features.build import build_training_data, save_prepared
from ufc.modeling.train import train_and_save
from ufc.site.export import export_site, validate

FUNCTION = Path(__file__).parents[1] / "web" / "api" / "matchup.py"


@pytest.fixture(scope="module")
def get(tmp_path_factory):
    root = tmp_path_factory.mktemp("function")
    raw = write_raw_dir(root / "data" / "raw")
    data = build_training_data(raw_dir=raw, cutoff="2024-01-01")
    save_prepared(data, root / "data" / "prepared")
    train_and_save(data, model_dir=root / "current", archive_dir=root / "archive")
    export_site(root / "out", root / "data", root / "current", today="2025-02-01")

    spec = importlib.util.spec_from_file_location("matchup_function", FUNCTION)
    function = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(function)
    function.DATA_DIR = root / "out"
    server = ThreadingHTTPServer(("127.0.0.1", 0), function.handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def request(query: str) -> tuple[int, dict]:
        url = f"http://127.0.0.1:{server.server_port}/api/matchup?{query}"
        try:
            with urllib.request.urlopen(url) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as error:
            return error.code, json.load(error)

    yield request
    server.shutdown()
    server.server_close()


def test_predicts_two_fighters(get):
    status, body = get("a=f1&b=f2")
    assert status == 200
    validate("matchup", body)
    assert body["fighter_a"]["id"] == "f1"
    assert body["fighter_a"]["recent_fights"]


@pytest.mark.parametrize("query, expected", [
    ("", 400), ("a=f1", 400), ("a=f1&b=f1", 400), ("a=f1&b=nobody", 404),
])
def test_bad_requests_get_a_message(get, query, expected):
    status, body = get(query)
    assert status == expected
    assert body["error"]
