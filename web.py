"""Interface web du projet : petite API JSON (Flask) + une page HTML (static/index.html).

Usage :  pip install flask
         python web.py          puis ouvrir http://localhost:5000

L'API ne fait qu'appeler les fonctions déjà écrites dans redis_logic.py et dataset.py :
aucune logique Redis n'est dupliquée ici.
"""
from __future__ import annotations
import json
import random
import time
import uuid
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

from dataset import MODES, REGIONS, MatchEvent, calculated_score, region_for
from redis_logic import (
    assert_connection, friends_leaderboard, leaderboard_key, redis_connection,
    reset_season, submit_event,
)

STATIC = Path(__file__).parent / "static"
STATUS = {1: "ACCEPTED", 0: "DUPLICATE_IGNORED", -2: "RATE_LIMIT_EXCEEDED", -3: "SEASON_CHANGED_RETRY"}
RATE_LIMIT = 5

app = Flask(__name__)
r = redis_connection()


# ---------- utilitaires ----------
def active_season() -> int:
    return int(r.get("season:active") or 1)


def season_arg() -> int:
    v = request.args.get("season", "")
    return int(v) if v.isdigit() else active_season()


def normalize_player(player: str) -> str:
    p = player.strip().upper()
    if p.isdigit():
        return f"P{int(p):06d}"
    if p.startswith("P") and p[1:].isdigit():
        return f"P{int(p[1:]):06d}"
    raise ValueError("Identifiant attendu : P000123 (ou 123)")


def seasons_available() -> list[int]:
    found = {active_season()}
    for k in r.scan_iter(match="lb:season:*:global", count=1000):
        num = k.split(":")[2]
        if num.isdigit():
            found.add(int(num))
    return sorted(found)


def timed(fn):
    t0 = time.perf_counter()
    out = fn()
    return out, round((time.perf_counter() - t0) * 1000, 2)


def rows(entries, start=0):
    return [{"rank": start + i + 1, "player": p, "score": round(s, 1)} for i, (p, s) in enumerate(entries)]


def bad(msg, code=400):
    return jsonify({"error": msg}), code


@app.errorhandler(ValueError)
def value_error(exc):
    return bad(str(exc))


# ---------- routes ----------
@app.get("/")
def index():
    return send_from_directory(STATIC, "index.html")


@app.get("/api/overview")
def overview():
    s = active_season()
    return jsonify({
        "season": s, "seasons": seasons_available(),
        "configured_players": int(r.get("config:players") or 0),
        "season_players": r.zcard(f"lb:season:{s}:global"),
        "alltime_players": r.zcard("lb:alltime:global"),
        "memory": r.info("memory").get("used_memory_human", "?"),
        "modes": list(MODES), "regions": list(REGIONS), "rate_limit": f"{RATE_LIMIT} / min",
    })


@app.get("/api/top")
def top():
    s = season_arg()
    scope = request.args.get("scope", "season")
    key = leaderboard_key(s, scope, request.args.get("mode") or None, request.args.get("region") or None)
    n = max(1, min(int(request.args.get("n", 20)), 200))
    entries, ms = timed(lambda: r.zrevrange(key, 0, n - 1, withscores=True))
    return jsonify({"key": key, "season": s, "total": r.zcard(key), "ms": ms, "rows": rows(entries)})


@app.get("/api/player/<pid>")
def player(pid):
    p, s = normalize_player(pid), season_arg()
    season_key, alltime_key = f"lb:season:{s}:global", "lb:alltime:global"

    def fetch():
        pipe = r.pipeline(transaction=False)
        pipe.hgetall(f"player:{p}:profile")
        pipe.hgetall(f"player:{p}:season:{s}:profile")
        pipe.lrange(f"player:{p}:matches", 0, 9)
        pipe.zrevrank(season_key, p)
        pipe.zscore(season_key, p)
        pipe.zcard(season_key)
        pipe.zrevrank(alltime_key, p)
        prof, sprof, hist, rk, score, total, all_rk = pipe.execute()
        around = []
        if rk is not None:
            start = max(0, rk - 5)
            around = rows(r.zrevrange(season_key, start, rk + 5, withscores=True), start)
        return prof, sprof, hist, rk, score, total, all_rk, around

    (prof, sprof, hist, rk, score, total, all_rk, around), ms = timed(fetch)
    if not prof:
        return bad(f"{p} n'a encore aucun match importé", 404)
    return jsonify({
        "player": p, "season": s, "ms": ms,
        "name": prof.get("name"), "region": prof.get("region"),
        "alltime": prof, "season_stats": sprof,
        "rank": None if rk is None else rk + 1, "score": score, "total": total,
        "percentile": None if rk is None else round(100 * (rk + 1) / total, 2),
        "alltime_rank": None if all_rk is None else all_rk + 1,
        "around": around, "last_matches": [json.loads(x) for x in hist],
        "friends": sorted(r.smembers(f"friends:{p}")),
    })


@app.get("/api/player/<pid>/friends")
def friends(pid):
    p, s = normalize_player(pid), season_arg()
    key = f"lb:season:{s}:global"
    data, ms = timed(lambda: friends_leaderboard(r, p, key))
    return jsonify({"key": key, "ms": ms, "rows": [
        {"rank": e["rank"], "player": e["player"], "score": round(e["score"], 1), "self": e["self"]} for e in data]})


@app.get("/api/random-player")
def random_player():
    key = f"lb:season:{season_arg()}:global"
    total = r.zcard(key)
    if not total:
        return bad("Classement vide : lancez init puis import", 404)
    i = random.randrange(total)
    return jsonify({"player": r.zrevrange(key, i, i)[0]})


@app.post("/api/submit")
def submit():
    """Soumission publique : passe par le script Lua (saison active, doublon, anti-spam)."""
    b = request.get_json(force=True)
    p = normalize_player(str(b.get("player", "")))
    n = int(r.get("config:players") or 0)
    if not 1 <= int(p[1:]) <= n:
        return bad(f"Joueur hors plage : P000001 à P{n:06d}")
    mode = b.get("mode", "solo-fpp")
    if mode not in MODES:
        return bad("Mode inconnu")
    kills, damage = int(b.get("kills", 0)), float(b.get("damage", 0))
    place, max_place = int(b.get("place", 1)), int(b.get("maxPlace", 2))
    if kills < 0 or damage < 0 or max_place < 2 or not 1 <= place <= max_place:
        return bad("Valeurs hors limites")
    placement = round((max_place - place) / (max_place - 1), 4)   # = winPlacePerc

    s = active_season()
    key = f"lb:season:{s}:global"
    before = r.zrevrank(key, p)
    e = MatchEvent(
        event_id=b.get("event_id") or f"web:{uuid.uuid4().hex}",
        match_id=f"web:{uuid.uuid4().hex[:12]}", player_id=p, mode=mode,
        region=region_for(p), season=s, kills=kills, damage=damage, placement=placement,
        wins=int(placement >= .9999), score=calculated_score(kills, damage, placement),
    )
    code = submit_event(r, e, rate_limit=RATE_LIMIT)
    after = r.zrevrank(key, p)
    return jsonify({
        "status": STATUS.get(code, str(code)), "code": code, "event_id": e.event_id,
        "player": p, "season": s, "score_delta": e.score, "placement": placement,
        "rank_before": None if before is None else before + 1,
        "rank_after": None if after is None else after + 1,
        "season_score": r.zscore(key, p),
    }), (429 if code == -2 else 200)


@app.post("/api/season")
def new_season():
    b = request.get_json(force=True)
    return jsonify(reset_season(r, int(b["new"]), int(b.get("old_ttl", 604800))))


if __name__ == "__main__":
    assert_connection(r)
    app.run(host="127.0.0.1", port=5000, debug=False)
