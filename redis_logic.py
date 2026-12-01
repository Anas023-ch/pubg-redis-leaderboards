"""Atomic Redis operations and their key design.

A single Lua script checks active season + idempotency + rate limiting and
updates profile hashes, last-match lists and all leaderboards atomically.
The current implementation targets a single Redis instance, not Redis Cluster.

v2: processed event IDs are stored per season (events:processed:season:<s>) instead of
one global Set that grew forever. When a season is closed, its Set receives the same TTL
as the other old-season keys, so idempotency memory is bounded to the active season
(plus the retention window of closed seasons).
"""
from __future__ import annotations
import os
import time
from dataclasses import asdict
from typing import Any

from dataset import MODES, MatchEvent, REGIONS

LUA_SUBMIT = r'''
local active = redis.call('GET', 'season:active')
if ARGV[11] == '1' and active ~= ARGV[5] then return -3 end
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then return 0 end
if ARGV[12] == '1' then
  local count = tonumber(redis.call('GET', KEYS[12]) or '0')
  if count >= tonumber(ARGV[13]) then return -2 end
  count = redis.call('INCR', KEYS[12])
  if count == 1 then redis.call('EXPIRE', KEYS[12], 90) end
end
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('HSETNX', KEYS[2], 'name', 'Player_' .. ARGV[2])
redis.call('HSETNX', KEYS[2], 'region', ARGV[4])
for _, key in ipairs({KEYS[2], KEYS[3]}) do
  redis.call('HINCRBY', key, 'matches', 1)
  redis.call('HINCRBY', key, 'kills', tonumber(ARGV[6]))
  redis.call('HINCRBY', key, 'wins', tonumber(ARGV[8]))
  redis.call('HINCRBY', key, 'score', tonumber(ARGV[9]))
  redis.call('HINCRBYFLOAT', key, 'damage', tonumber(ARGV[7]))
end
redis.call('LPUSH', KEYS[4], ARGV[10])
redis.call('LTRIM', KEYS[4], 0, 9)
for i = 5, 9 do
  redis.call('ZINCRBY', KEYS[i], tonumber(ARGV[9]), ARGV[2])
end
redis.call('SADD', KEYS[10], ARGV[2])
redis.call('SADD', KEYS[11], ARGV[2])
return 1
'''


def redis_connection():
    try:
        import redis
    except ImportError as exc:
        raise RuntimeError("Install the Redis Python client: pip install -r requirements.txt") from exc
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        db=int(os.environ.get("REDIS_DB", "0")),
        password=os.environ.get("REDIS_PASSWORD") or None,
        decode_responses=True, socket_connect_timeout=5,
        socket_timeout=30,
    )


def assert_connection(r):
    try:
        r.ping()
    except Exception as exc:
        raise RuntimeError("Redis inaccessible: run 'docker compose up -d' then retry") from exc


def processed_key(season: int) -> str:
    """Set of event IDs already applied in this season (idempotency)."""
    return f"events:processed:season:{season}"


def event_keys(e: MatchEvent, rate_key: str) -> list[str]:
    s, p, m, region = e.season, e.player_id, e.mode, e.region
    return [
        processed_key(s), f"player:{p}:profile",
        f"player:{p}:season:{s}:profile", f"player:{p}:matches",
        "lb:alltime:global", f"lb:season:{s}:global",
        f"lb:season:{s}:mode:{m}", f"lb:season:{s}:region:{region}",
        f"lb:season:{s}:region:{region}:mode:{m}",
        "players:all", f"players:season:{s}", rate_key,
    ]


def event_args(e: MatchEvent, *, enforce_active: bool, rate_limit: int | None) -> list[str]:
    import json
    history = json.dumps({
        "matchId": e.match_id, "mode": e.mode, "kills": e.kills,
        "score": e.score, "season": e.season,
    }, separators=(",", ":"))
    return [
        e.event_id, e.player_id, e.mode, e.region, str(e.season), str(e.kills),
        str(e.damage), str(e.wins), str(e.score), history,
        "1" if enforce_active else "0",
        "1" if rate_limit is not None else "0",
        str(rate_limit if rate_limit is not None else 0),
    ]


def submit_event(r, e: MatchEvent, *, enforce_active: bool = True,
                 rate_limit: int | None = 5, sha: str | None = None) -> int:
    rate_key = f"rate:{e.player_id}:{int(time.time() // 60)}"
    keys = event_keys(e, rate_key)
    args = event_args(e, enforce_active=enforce_active, rate_limit=rate_limit)
    if sha:
        return int(r.evalsha(sha, len(keys), *(keys + args)))
    return int(r.eval(LUA_SUBMIT, len(keys), *(keys + args)))


def player_count(r) -> int:
    n = r.get("config:players")
    if not n:
        raise RuntimeError("Project not initialized. Run: python app.py init --players 5000")
    return int(n)


def initialize(r, num_players: int, season: int = 1) -> None:
    if num_players < 2:
        raise ValueError("Number of synthetic players must be >=2")
    already = r.get("config:players")
    if already and int(already) != num_players:
        raise ValueError(f"Already initialized for {already} players. Do not change mapping after data import.")
    r.setnx("config:players", num_players)
    r.setnx("season:active", season)
    r.setnx("config:version", "1.0")
    # Small deterministic undirected friend graph, derived from synthetic player IDs.
    offsets = (1, 7, 19, 101)
    pipe = r.pipeline(transaction=False)
    for i in range(1, num_players + 1):
        friends = set()
        for delta in offsets:
            friends.add((i - 1 + delta) % num_players + 1)
            friends.add((i - 1 - delta) % num_players + 1)
        friends.discard(i)
        pipe.sadd(f"friends:P{i:06d}", *[f"P{k:06d}" for k in sorted(friends)])
        if i % 500 == 0:
            pipe.execute()
    pipe.execute()


def leaderboard_key(season: int, scope: str = "season", mode: str | None = None,
                    region: str | None = None) -> str:
    if scope == "alltime":
        return "lb:alltime:global"
    if scope == "season":
        return f"lb:season:{season}:global"
    if mode is not None and mode not in MODES:
        raise ValueError(f"--mode must be one of: {', '.join(MODES)}")
    if scope == "mode":
        if not mode:
            raise ValueError("--mode is required for this scope")
        return f"lb:season:{season}:mode:{mode}"
    if scope == "region":
        if not region or region not in REGIONS:
            raise ValueError(f"--region must be one of: {', '.join(REGIONS)}")
        return f"lb:season:{season}:region:{region}"
    if scope == "region-mode":
        if not mode or region not in REGIONS:
            raise ValueError("--mode and --region are required")
        return f"lb:season:{season}:region:{region}:mode:{mode}"
    raise ValueError(f"Unknown scope: {scope}")


def friends_leaderboard(r, player_id: str, board_key: str) -> list[dict[str, Any]]:
    friends = sorted(r.smembers(f"friends:{player_id}") | {player_id})
    if not friends:
        return []
    scores = r.zmscore(board_key, friends)
    entries = sorted(
        ((p, float(s)) for p, s in zip(friends, scores) if s is not None),
        key=lambda x: (-x[1], x[0]),
    )
    return [{"rank": i, "player": p, "score": s, "self": p == player_id}
            for i, (p, s) in enumerate(entries, 1)]


def reset_season(r, new_season: int, old_ttl: int = 604800) -> dict[str, Any]:
    if new_season < 1:
        raise ValueError("Season must be positive")
    previous = int(r.get("season:active") or "1")
    if previous == new_season:
        raise ValueError(f"Season {new_season} is already active")
    if r.exists(f"lb:season:{new_season}:global"):
        raise ValueError("Target season already contains results; choose a fresh season ID")
    # Atomic pointer switch. Lua ingestion checks current season inside each update.
    r.set("season:active", new_season)
    keys = set()
    for pattern in (
        f"lb:season:{previous}:*", f"player:*:season:{previous}:profile",
        f"players:season:{previous}", processed_key(previous),
    ):
        keys.update(r.scan_iter(match=pattern, count=1000))
    if keys and old_ttl:
        pipe = r.pipeline(transaction=False)
        for k in keys:
            pipe.expire(k, old_ttl)
        pipe.execute()
    return {"old_season": previous, "new_season": new_season,
            "expiring_old_keys": len(keys), "ttl_seconds": old_ttl}
