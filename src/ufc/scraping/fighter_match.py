"""Match a name from another source to a ufcstats fighter_id, without guessing.

A name counts only if it points to exactly one fighter whose listed weight fits
the bout. Anything else is left unmatched, to be settled by hand with a row in
data/fighter_aliases.csv (columns: name, weight_class, fighter_id). A blank
weight_class there applies to every weight.
"""

import csv
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from ufc import config
from ufc.modeling.value import normalize_name

# Letters that Unicode does not split into a base letter plus an accent.
_LETTERS = str.maketrans({
    "ł": "l", "Ł": "L", "ø": "o", "Ø": "O", "đ": "d", "Đ": "D",
    "ı": "i", "ß": "ss", "æ": "ae", "Æ": "AE",
})

_LIMITS = {
    "strawweight": 115, "flyweight": 125, "bantamweight": 135,
    "featherweight": 145, "lightweight": 155, "welterweight": 170,
    "middleweight": 185, "light heavyweight": 205, "heavyweight": 265,
}
_LADDER = sorted(_LIMITS.values())
# Fighters do change division, but rarely by more than two.
MAX_DIVISIONS_APART = 2


def name_words(name: str) -> list[str]:
    return normalize_name((name or "").translate(_LETTERS)).split()


def name_key(name: str) -> str:
    """Spelling-insensitive key: no case, accents, punctuation or spaces."""
    return "".join(name_words(name))


def _reordered_keys(name: str) -> set[str]:
    """Keys with the family name first or last: 'Joosang Yoo' and 'Yoo Joo-sang'."""
    words = name_words(name)
    return {"".join(words[i:] + words[:i]) for i in range(1, len(words))}


def _looks_similar(a: list[str], b: list[str]) -> bool:
    """Extra words ('Carlos Diego Ferreira') or a short first name ('Cam Nelson')."""
    if min(len(a), len(b)) < 2:
        return False
    if set(a) <= set(b) or set(b) <= set(a):
        return True
    short, long = sorted((a[0], b[0]), key=len)
    return a[-1] == b[-1] and len(short) >= 3 and long.startswith(short)


def _rung(pounds: float) -> int:
    return next((i for i, lb in enumerate(_LADDER) if pounds <= lb), len(_LADDER) - 1)


def _weight_fits(weight_lb, weight_class: str | None) -> bool:
    """False only when the listed weight clearly contradicts the bout's class."""
    limit = _LIMITS.get((weight_class or "").lower().removeprefix("women's "))
    try:
        pounds = float(weight_lb)
    except (TypeError, ValueError):
        return True
    if limit is None or pounds != pounds:
        return True
    return abs(_rung(pounds) - _rung(limit)) <= MAX_DIVISIONS_APART


def division_for_weights(weights: list) -> str | None:
    """The division of the heavier fighter, for bouts published without one."""
    try:
        pounds = max(float(w) for w in weights)
    except (TypeError, ValueError):
        return None
    if pounds != pounds:
        return None
    limit = _LADDER[_rung(pounds)]
    return next(name.title() for name, lb in _LIMITS.items() if lb == limit)


@dataclass
class Match:
    """``reason`` is set when there is no id.

    unknown:   no fighter by that name, so usually a debut
    similar:   no exact match, but ``similar_to`` may be the same person
    ambiguous: several fighters fit, or the only one is in a distant division
    """

    fighter_id: str | None
    reason: str | None = None
    similar_to: str | None = None


class FighterMatcher:
    def __init__(self, fighters: Iterable[dict], aliases: Iterable[dict] = ()):
        self._names: dict[str, str] = {}
        self._weights: dict = {}
        self._by_key: dict = defaultdict(set)
        self._by_reordered: dict = defaultdict(set)
        for f in fighters:
            fid = f["fighter_id"]
            self._names.setdefault(fid, f["name"])
            # One fighter may be listed twice; the first known weight wins.
            self._weights[fid] = self._weights.get(fid) or f.get("weight_lb")
            self._by_key[name_key(f["name"])].add(fid)
            for key in _reordered_keys(f["name"]):
                self._by_reordered[key].add(fid)
        self._aliases = {
            (name_key(a["name"]), (a.get("weight_class") or "").lower()): a["fighter_id"]
            for a in aliases
        }

    def match(self, name: str, weight_class: str | None = None) -> Match:
        key = name_key(name)
        if not key:
            return Match(None, "unknown")
        for wc in ((weight_class or "").lower(), ""):
            if (key, wc) in self._aliases:
                return Match(self._aliases[key, wc])

        found = self._by_key.get(key) or self._by_reordered.get(key)
        if not found:
            similar = self._similar(name, weight_class)
            return Match(None, "similar", similar) if similar else Match(None, "unknown")
        # Two namesakes can only be told apart if the bout's weight is known.
        fits = [fid for fid in found if _weight_fits(self._weights[fid], weight_class)]
        return Match(fits[0]) if len(fits) == 1 else Match(None, "ambiguous")

    def _similar(self, name: str, weight_class: str | None) -> str | None:
        words = name_words(name)
        found = [
            f"{other} ({fid})" for fid, other in self._names.items()
            if _looks_similar(words, name_words(other))
            and _weight_fits(self._weights[fid], weight_class)
        ]
        return " or ".join(found[:3]) or None


def load_aliases(path: Path | None = None) -> list[dict]:
    path = path if path is not None else config.DATA_DIR / "fighter_aliases.csv"
    if not path.exists():
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def load_matcher(
    raw_dir: Path | None = None, aliases_path: Path | None = None
) -> FighterMatcher:
    """Matcher over the fighters in data/raw/fighters.csv."""
    path = (raw_dir if raw_dir is not None else config.RAW_DIR) / "fighters.csv"
    fighters: list[dict] = []
    if path.exists():
        with open(path, newline="") as f:
            fighters = list(csv.DictReader(f))
    return FighterMatcher(fighters, load_aliases(aliases_path))
