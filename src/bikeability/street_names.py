"""Normalisation and fuzzy comparison of French street names.

The same street is written in many ways:

* BAAC ``adr``  : "65 Avenue du Professeur Paul Santy", "RD 312 - Route de Givors"
* BAAC ``voie`` : "PROFESSEUR PAUL SANTY (DU) (AV)", "JAURES JEAN  BD", "RD383 2.321 A 3.750"
* OSM ``name``  : "Avenue du Professeur Paul Santy"; OSM ``ref``: "D 383"

Every name is reduced to a :class:`StreetName`:

* ``kind``    canonical street type (rue, avenue, boulevard, quai, ...), or None;
* ``core``    distinctive words, lower-case, accent-free, without articles;
* ``numbers`` numbers of numbered roads (RD 383 -> "383", A46S -> "46", M7 -> "7").

Two names are compared on their cores with RapidFuzz token ratios (word order does
not matter: "JAURES JEAN" == "Jean Jaurès"), with a penalty when both street types
are known and differ, and a strong score when they share a road number.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
from typing import Iterable

from rapidfuzz import fuzz

# Raw values meaning "not filled in" in BAAC.
MISSING_VALUES = frozenset({"", "-1", "0", "N/A", "NA", "NC", "NAN", "NONE", "NULL", "XX", "#ERREUR",
                            "INCONNU", "INCONNUE"})

# Street-type words and abbreviations -> canonical type.
STREET_TYPES: dict[str, str] = {
    "rue": "rue", "r": "rue", "ru": "rue",
    "avenue": "avenue", "av": "avenue", "ave": "avenue", "aven": "avenue", "avn": "avenue",
    "boulevard": "boulevard", "bd": "boulevard", "bld": "boulevard", "blvd": "boulevard",
    "boul": "boulevard", "boulvard": "boulevard", "bvd": "boulevard",
    "cours": "cours", "crs": "cours", "co": "cours",
    "quai": "quai", "qu": "quai", "q": "quai", "qai": "quai",
    "route": "route", "rte": "route", "ro": "route", "rt": "route",
    "chemin": "chemin", "ch": "chemin", "chem": "chemin", "che": "chemin", "chm": "chemin",
    "place": "place", "pl": "place",
    "pont": "pont", "pt": "pont", "passerelle": "passerelle",
    "montee": "montee", "mo": "montee", "mte": "montee", "mtee": "montee",
    "impasse": "impasse", "im": "impasse", "imp": "impasse",
    "allee": "allee", "allees": "allee", "al": "allee", "all": "allee",
    "voie": "voie", "vo": "voie",
    "passage": "passage", "pas": "passage", "pass": "passage",
    "square": "square", "sq": "square",
    "esplanade": "esplanade", "esp": "esplanade",
    "promenade": "promenade", "prom": "promenade",
    "parvis": "parvis", "mail": "mail", "rampe": "rampe", "ruelle": "ruelle", "traverse": "traverse",
    "sentier": "sentier", "sente": "sentier",
    "tunnel": "tunnel", "tun": "tunnel",
    "rocade": "rocade", "autoroute": "autoroute", "contournement": "contournement", "boucle": "boucle",
    "carrefour": "carrefour", "giratoire": "rond-point",
    "faubourg": "faubourg", "fg": "faubourg", "fbg": "faubourg",
    "berge": "berges", "berges": "berges", "port": "port", "digue": "digue", "chaussee": "chaussee",
    "cite": "cite", "clos": "clos", "cour": "cour", "galerie": "galerie", "hameau": "hameau",
    "lotissement": "lotissement", "residence": "residence",
    "gr": "grande rue",
}
MULTI_WORD_TYPES: dict[tuple[str, str], str] = {
    ("rond", "point"): "rond-point",
    ("grande", "rue"): "grande rue",
    ("petite", "rue"): "petite rue",
    ("voie", "verte"): "voie verte",
}
# Types that are also the name itself ("176 Grande Rue", "Grande Rue de la Guillotière").
NAME_LIKE_TYPES = frozenset({"grande rue", "petite rue"})
# Abbreviated titles inside names -> full word.
TITLE_ABBREVIATIONS = {
    "st": "saint", "ste": "sainte", "sts": "saints", "stes": "saintes",
    "gal": "general", "gen": "general", "gl": "general", "mal": "marechal",
    "pdt": "president", "pres": "president", "prof": "professeur", "pr": "professeur",
    "dr": "docteur", "doct": "docteur", "cdt": "commandant", "cmdt": "commandant",
    "lt": "lieutenant", "cap": "capitaine", "cne": "capitaine", "col": "colonel",
    "sgt": "sergent", "adj": "adjudant", "mgr": "monseigneur",
    "gde": "grande", "gd": "grand", "gds": "grands", "gdes": "grandes",
}
# Words that carry no meaning for matching.
STOPWORDS = frozenset({"de", "du", "des", "la", "le", "les", "l", "d", "et", "a", "au", "aux", "en", "sur",
                       "sous", "lez", "bis", "ter"})

# Numbered roads: "RD 312", "rd312", "route departementale 306", "A46S", "M7", "N 346".
_ROAD_NUMBER = re.compile(
    r"\b(?:autoroute|route departementale|route nationale|route metropolitaine|departementale|nationale"
    r"|metropolitaine|rd|rn|cd|a|n|d|m)\s?(\d{1,4})[a-z]?\b"
)
# BAAC "voie" sometimes carries a PR range: "RD383 2.321 A 3.750".
_PR_RANGE = re.compile(r"\d+[.,]\d+\s*A\s*\d+[.,]\d+", re.IGNORECASE)
_PARENTHESES = re.compile(r"\(([^)]*)\)")
_HOUSE_NUMBER = re.compile(r"^\d+[a-z]?$")
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalise(text: str) -> str:
    """Lower-case, accent-free, punctuation replaced by single spaces."""
    text = unicodedata.normalize("NFKD", str(text))
    text = "".join(ch for ch in text if not unicodedata.combining(ch)).lower()
    return _NON_ALNUM.sub(" ", text).strip()


def is_missing(raw: object) -> bool:
    """True for empty BAAC values ("", "N/A", "-1", ...) and NaN/None."""
    if raw is None or (isinstance(raw, float) and raw != raw):
        return True
    return str(raw).strip().upper() in MISSING_VALUES


@dataclass(frozen=True)
class StreetName:
    kind: str | None
    core: str
    numbers: frozenset[str]


def _leading_type(tokens: list[str]) -> tuple[str | None, int]:
    """Street type at the start of `tokens` and the number of tokens it uses."""
    if len(tokens) >= 2 and (tokens[0], tokens[1]) in MULTI_WORD_TYPES:
        return MULTI_WORD_TYPES[(tokens[0], tokens[1])], 2
    if tokens and tokens[0] in STREET_TYPES:
        return STREET_TYPES[tokens[0]], 1
    return None, 0


@lru_cache(maxsize=100_000)
def parse_street_name(raw: str | None) -> StreetName | None:
    """Parse any street label (BAAC adr / voie, OSM name / ref). None when empty."""
    if is_missing(raw):
        return None
    text = _PR_RANGE.sub(" ", str(raw))
    kind: str | None = None
    extra: list[str] = []

    # 1. BAAC voie style: type and articles between parentheses ("GARIBALDI (R )", "PLAT (DU)").
    for group in _PARENTHESES.findall(text):
        tokens = normalise(group).split()
        group_kind, used = _leading_type(tokens)
        if group_kind and kind is None:
            kind = group_kind
        extra.extend(tokens[used:] if group_kind else tokens)
    text = _PARENTHESES.sub(" ", text)

    # 2. Road numbers, removed from the text once captured.
    norm = normalise(text)
    numbers = set(_ROAD_NUMBER.findall(norm))
    norm = _ROAD_NUMBER.sub(" ", norm)
    tokens = norm.split()
    if tokens and all(t.isdigit() for t in tokens) and not extra:  # voie = bare road number ("306")
        numbers.update(t.lstrip("0") or "0" for t in tokens)
        tokens = []

    # 3. House number before a street type ("65 avenue ...", "12 bis rue ...").
    if len(tokens) > 1 and _HOUSE_NUMBER.match(tokens[0]):
        rest = tokens[2:] if len(tokens) > 2 and tokens[1] in {"bis", "ter", "quater"} else tokens[1:]
        if _leading_type(rest)[0]:
            tokens = rest

    # 4. Street type at the start ("Avenue X") or at the end ("GAMBETTA BD", "THIZY RUE DE").
    lead_kind, used = _leading_type(tokens)
    if kind is None or lead_kind == kind:  # a type repeated after "(Rue)" is dropped too
        kind = kind or lead_kind
        tokens = tokens[used:]
    if kind is None:
        trimmed = list(tokens)
        while trimmed and trimmed[-1] in STOPWORDS:
            trimmed.pop()
        if len(trimmed) > 1 and trimmed[-1] in STREET_TYPES:
            kind, tokens = STREET_TYPES[trimmed[-1]], trimmed[:-1]

    # 5. Distinctive words.
    words = [TITLE_ABBREVIATIONS.get(t, t) for t in tokens + extra]
    core = " ".join(w for w in words if w not in STOPWORDS)
    if kind in NAME_LIKE_TYPES or (kind and not core and not numbers):
        core = f"{kind} {core}".strip()  # "Grande Rue" must not end up with an empty core
    if not core and not numbers and kind is None:
        return None
    return StreetName(kind=kind, core=core, numbers=frozenset(n.lstrip("0") or "0" for n in numbers))


def name_similarity(a: StreetName | None, b: StreetName | None) -> float:
    """Similarity of two parsed names, 0 (different) to 100 (same street)."""
    if a is None or b is None:
        return 0.0
    best = 90.0 if a.numbers & b.numbers else 0.0
    if a.core and b.core:
        # token_set treats "gambetta" vs "leon gambetta" as identical: weaker evidence.
        core = max(fuzz.token_sort_ratio(a.core, b.core), fuzz.token_set_ratio(a.core, b.core) - 10.0)
        if a.kind and b.kind and a.kind != b.kind:
            core -= 15.0
        best = max(best, core)
    return round(min(100.0, max(0.0, best)), 1)


def similarity(raw_a: str | None, raw_b: str | None) -> float:
    """Similarity of two raw labels (see :func:`name_similarity`)."""
    return name_similarity(parse_street_name(raw_a), parse_street_name(raw_b))


def best_similarity(references: Iterable[str | None], candidates: Iterable[str | None]) -> float:
    """Best similarity between any reference label and any candidate label."""
    refs = [p for p in map(parse_street_name, references) if p is not None]
    cands = [p for p in map(parse_street_name, candidates) if p is not None]
    return max((name_similarity(r, c) for r in refs for c in cands), default=0.0)
