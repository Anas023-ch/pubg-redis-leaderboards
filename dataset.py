"""Load a stream of actual Kaggle PUBG training rows.

Limitations: the original dataset has per-observation Id, not durable player identity,
friendships, regions, real match timestamps, or seasons. These are simulated and
explicitly documented, not presented as original observed data.

Data quality (v2): every rejected row raises RowRejected with a reason code, so the
import can report how many rows were removed and why:
  champ_vide            a required field is empty
  valeur_invalide       non-numeric, negative or out-of-range value (e.g. winPlacePerc NaN)
  mode_evenementiel     event modes (crash*, flare*) that are not ranked
  match_non_classable   maxPlace <= 1 or numGroups <= 1 (no meaningful placement)
  suspect_triche        statistically impossible rows (see SUSPECT_RULES)
  match_plein           no free synthetic player left for this match (very unlikely)
"""
from __future__ import annotations
import csv
import hashlib
import io
import math
from collections import defaultdict
from dataclasses import dataclass
from typing import Iterator
from zipfile import ZipFile

REGIONS = ("EU", "NA", "ASIA", "SA")
REQUIRED = ("Id", "matchId", "matchType", "kills", "damageDealt", "winPlacePerc")

# The 16 Kaggle matchType values are grouped into 6 ranked modes.
MODE_MAP = {
    "solo": "solo", "normal-solo": "solo",
    "solo-fpp": "solo-fpp", "normal-solo-fpp": "solo-fpp",
    "duo": "duo", "normal-duo": "duo",
    "duo-fpp": "duo-fpp", "normal-duo-fpp": "duo-fpp",
    "squad": "squad", "normal-squad": "squad",
    "squad-fpp": "squad-fpp", "normal-squad-fpp": "squad-fpp",
}
MODES = ("solo", "solo-fpp", "duo", "duo-fpp", "squad", "squad-fpp")
EVENT_MODES = ("crashfpp", "crashtpp", "flarefpp", "flaretpp")


class RowRejected(ValueError):
    """A row removed during cleaning; `reason` is a short code used in the import report."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


def stable_number(value: str) -> int:
    return int.from_bytes(hashlib.blake2b(value.encode("utf-8"), digest_size=8).digest(), "big")


def player_id_for(row_id: str, num_players: int, salt: int = 0) -> str:
    """Deterministic synthetic player. salt=0 gives the same mapping as version 1."""
    if num_players <= 1:
        raise ValueError("num_players must be >= 2")
    key = row_id if salt == 0 else f"{row_id}#{salt}"
    return f"P{stable_number(key) % num_players + 1:06d}"


class PlayerAssigner:
    """Assigns synthetic players while guaranteeing that a player appears at most once
    per match. With 5,000 players and ~90 rows per match, a plain hash would put the
    same player twice in about 55 % of matches (birthday paradox).

    On a collision the row is re-hashed with an increasing salt until a free player is
    found. The result is deterministic for a given input order, so re-importing the same
    rows gives the same players (and the same event IDs are detected as duplicates).
    """

    def __init__(self, num_players: int, max_tries: int = 100):
        if num_players <= 1:
            raise ValueError("num_players must be >= 2")
        self.num_players = num_players
        self.max_tries = max_tries
        self.used: dict[str, set[str]] = defaultdict(set)
        self.reassigned = 0

    def assign(self, row_id: str, match_id: str) -> str:
        used = self.used[match_id]
        for salt in range(self.max_tries):
            pid = player_id_for(row_id, self.num_players, salt)
            if pid not in used:
                used.add(pid)
                if salt:
                    self.reassigned += 1
                return pid
        raise RowRejected("match_plein", match_id)


def region_for(player_id: str) -> str:
    return REGIONS[(int(player_id[1:]) - 1) % len(REGIONS)]


def calculated_score(kills: int, damage: float, placement: float) -> int:
    """Project-defined positive point system (NOT an official PUBG score)."""
    return int(round(kills * 100 + damage * 0.5 + placement * 1000))


def normalize_mode(match_type: str) -> str:
    mt = match_type.strip()
    if mt in MODE_MAP:
        return MODE_MAP[mt]
    if mt in EVENT_MODES:
        raise RowRejected("mode_evenementiel", mt)
    raise RowRejected("valeur_invalide", f"matchType inconnu {mt!r}")


def _num(row: dict[str, str], field: str, default: float = 0.0) -> float:
    """Optional numeric column: missing or empty -> default (keeps small test CSVs valid)."""
    raw = (row.get(field) or "").strip()
    if not raw:
        return default
    value = float(raw)
    if not math.isfinite(value):
        raise RowRejected("valeur_invalide", f"{field}={raw}")
    return value


# Each rule: (description for the report, predicate on the parsed numbers)
SUSPECT_RULES = (
    ("kills sans se déplacer", lambda v: v["kills"] > 0 and v["walk"] == 0),
    ("plus de 30 kills", lambda v: v["kills"] > 30),
    ("100 % headshots avec >= 10 kills", lambda v: v["kills"] >= 10 and v["headshots"] == v["kills"]),
    ("kill à plus de 1 km", lambda v: v["longest"] > 1000),
    (">= 10 armes ramassées sans se déplacer", lambda v: v["weapons"] >= 10 and v["walk"] == 0),
)


@dataclass(frozen=True)
class MatchEvent:
    event_id: str
    match_id: str
    player_id: str
    mode: str
    region: str
    season: int
    kills: int
    damage: float
    placement: float
    wins: int
    score: int


def parse_row(row: dict[str, str], num_players: int, season: int,
              assigner: PlayerAssigner | None = None) -> MatchEvent:
    """Validate and clean one CSV row. Raises RowRejected (a ValueError) if it must be skipped."""
    for field in REQUIRED:
        if not (row.get(field) or "").strip():
            raise RowRejected("champ_vide", field)
    try:
        kills = int(float(row["kills"]))
        damage = float(row["damageDealt"])
        place = float(row["winPlacePerc"])
        walk = _num(row, "walkDistance", default=1.0)    # absent column: no cheat signal
        headshots = _num(row, "headshotKills")
        longest = _num(row, "longestKill")
        weapons = _num(row, "weaponsAcquired")
        max_place = _num(row, "maxPlace", default=2.0)
        num_groups = _num(row, "numGroups", default=2.0)
    except (TypeError, ValueError) as exc:
        if isinstance(exc, RowRejected):
            raise
        raise RowRejected("valeur_invalide", str(exc)) from exc
    if kills < 0 or not math.isfinite(damage) or damage < 0 or not math.isfinite(place) or not 0 <= place <= 1:
        raise RowRejected("valeur_invalide", "kills/damage/winPlacePerc hors limites")

    mode = normalize_mode(row["matchType"])
    if max_place <= 1 or num_groups <= 1:
        raise RowRejected("match_non_classable", f"maxPlace={max_place:g}, numGroups={num_groups:g}")

    values = {"kills": kills, "walk": walk, "headshots": headshots, "longest": longest, "weapons": weapons}
    for label, rule in SUSPECT_RULES:
        if rule(values):
            raise RowRejected("suspect_triche", label)

    # Player assignment comes last, so rejected rows never reserve a player slot.
    pid = assigner.assign(row["Id"], row["matchId"]) if assigner else player_id_for(row["Id"], num_players)
    return MatchEvent(
        event_id=row["Id"], match_id=row["matchId"], player_id=pid,
        mode=mode, region=region_for(pid), season=season,
        kills=kills, damage=damage, placement=place,
        wins=int(place >= 0.9999), score=calculated_score(kills, damage, place)
    )


def read_rows(*, csv_path: str | None = None, zip_path: str | None = None) -> Iterator[dict[str, str]]:
    if bool(csv_path) == bool(zip_path):
        raise ValueError("Specify exactly one of --csv or --zip")
    if csv_path:
        with open(csv_path, newline="", encoding="utf-8-sig") as f:
            yield from csv.DictReader(f)
    else:
        with ZipFile(str(zip_path)) as archive:
            with io.TextIOWrapper(archive.open("train_V2.csv"), encoding="utf-8-sig", newline="") as f:
                yield from csv.DictReader(f)
