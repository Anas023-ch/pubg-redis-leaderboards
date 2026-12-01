"""PUBG Redis backend — command-line demonstration and data ingestion.

Run `python app.py --help` or consult README.md.
"""
from __future__ import annotations
import argparse
import json
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

from dataset import (
    MODES, MatchEvent, PlayerAssigner, RowRejected, SUSPECT_RULES, calculated_score,
    parse_row, read_rows, region_for,
)
from redis_logic import (
    LUA_SUBMIT, assert_connection, event_args, event_keys, friends_leaderboard,
    initialize, leaderboard_key, player_count, redis_connection, reset_season,
    submit_event,
)


def emit(value):
    print(json.dumps(value, indent=2, ensure_ascii=False))


def connect():
    r = redis_connection()
    assert_connection(r)
    return r


def active_season(r) -> int:
    return int(r.get("season:active") or 1)


def normalize_player(player: str) -> str:
    p = player.upper()
    if p.isdigit():
        return f"P{int(p):06d}"
    if p.startswith("P") and p[1:].isdigit():
        return f"P{int(p[1:]):06d}"
    raise ValueError("Use a synthetic player identifier such as P000001")


def command_import(args, r):
    num_players = player_count(r)
    sha = r.script_load(LUA_SUBMIT)
    counter = Counter()
    reasons = Counter()                       # rejected rows by reason (data-quality report)
    assigner = PlayerAssigner(num_players)    # never the same player twice in one match
    started = time.perf_counter()
    pipe = r.pipeline(transaction=False)
    batch_count = 0

    def flush():
        nonlocal pipe, batch_count
        if batch_count:
            statuses = pipe.execute()
            for result in statuses:
                if result == 1:
                    counter["inserted"] += 1
                elif result == 0:
                    counter["duplicates"] += 1
                else:
                    counter[f"status_{result}"] += 1
            pipe = r.pipeline(transaction=False)
            batch_count = 0

    for line, row in enumerate(read_rows(csv_path=args.csv, zip_path=args.zip)):
        if line < args.skip:
            continue
        if counter["selected"] >= args.limit:
            break
        counter["selected"] += 1
        try:
            event = parse_row(row, num_players, args.season, assigner)
        except RowRejected as exc:
            counter["skipped_invalid"] += 1
            reasons[exc.reason] += 1
            if counter["skipped_invalid"] <= 3:
                print(f"Rejected row (line {line + 2}): {exc}", file=sys.stderr)
            continue
        except (ValueError, KeyError, OverflowError) as exc:
            counter["skipped_invalid"] += 1
            reasons["valeur_invalide"] += 1
            if counter["skipped_invalid"] <= 3:
                print(f"Invalid row (line {line + 2}): {exc}", file=sys.stderr)
            continue
        keys = event_keys(event, f"rate:{event.player_id}:import-bypass")
        params = event_args(event, enforce_active=False, rate_limit=None)
        pipe.evalsha(sha, len(keys), *(keys + params))
        batch_count += 1
        if batch_count >= args.batch_size:
            flush()
        if args.progress and counter["selected"] % args.progress == 0:
            print(f"Scanned {counter['selected']:,} rows; inserted {counter['inserted']:,} ...", flush=True)
        if args.delay_ms:
            flush()
            time.sleep(args.delay_ms / 1000)
    flush()
    seconds = max(time.perf_counter() - started, 1e-9)
    result = {
        "input": args.csv or args.zip, "season": args.season,
        "rows_examined": counter["selected"],
        "rows_inserted": counter["inserted"],
        "duplicates_ignored": counter["duplicates"],
        "invalid_rows_skipped": counter["skipped_invalid"],
        "rejected_by_reason": dict(reasons.most_common()),
        "rows_kept_after_cleaning": counter["selected"] - counter["skipped_invalid"],
        "matches_seen": len(assigner.used),
        "players_reassigned_to_avoid_duplicate_in_match": assigner.reassigned,
        "suspect_rules": [label for label, _ in SUSPECT_RULES],
        "time_seconds": round(seconds, 3),
        "inserted_per_second": round(counter["inserted"] / seconds, 1),
        "unique_players_in_season": r.scard(f"players:season:{args.season}"),
        "notes": ("Synthetic player IDs (unique within each match) and regions. "
                  "matchType grouped into 6 modes; event modes and suspect rows removed. "
                  "Import bypasses public rate-limiter by design."),
    }
    out = Path("results")
    out.mkdir(exist_ok=True)
    (out / "import_results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (out / f"import_season{args.season}_skip{args.skip}_limit{args.limit}.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    emit(result)


def command_top(args, r):
    season = args.season or active_season(r)
    key = leaderboard_key(season, args.scope, args.mode, args.region)
    members = r.zrevrange(key, 0, args.n - 1, withscores=True)
    emit({"leaderboard": key, "total_players": r.zcard(key),
          "top": [{"rank": i + 1, "player": p, "score": round(s, 2)}
                  for i, (p, s) in enumerate(members)]})


def command_profile(args, r):
    p = normalize_player(args.player)
    s = args.season or active_season(r)
    emit({"player": p, "alltime": r.hgetall(f"player:{p}:profile"),
          "season": s, "season_stats": r.hgetall(f"player:{p}:season:{s}:profile"),
          "last_matches": [json.loads(x) for x in r.lrange(f"player:{p}:matches", 0, -1)],
          "friends": sorted(r.smembers(f"friends:{p}"))})


def command_rank(args, r):
    p = normalize_player(args.player)
    s = args.season or active_season(r)
    key = leaderboard_key(s, args.scope, args.mode, args.region)
    rank = r.zrevrank(key, p)
    emit({"player": p, "leaderboard": key,
          "rank": (rank + 1) if rank is not None else None,
          "score": r.zscore(key, p), "total": r.zcard(key)})


def command_around(args, r):
    p = normalize_player(args.player)
    s = args.season or active_season(r)
    key = leaderboard_key(s, args.scope, args.mode, args.region)
    rank = r.zrevrank(key, p)
    if rank is None:
        emit({"player": p, "leaderboard": key, "error": "player not ranked"})
        return
    start = max(0, rank - args.distance)
    end = rank + args.distance
    entries = r.zrevrange(key, start, end, withscores=True)
    emit({"leaderboard": key, "around": [
        {"rank": start + i + 1, "player": member, "score": score,
         "self": member == p}
        for i, (member, score) in enumerate(entries)
    ]})


def command_friends(args, r):
    p = normalize_player(args.player)
    s = args.season or active_season(r)
    key = leaderboard_key(s, args.scope, args.mode, args.region)
    emit({"player": p, "leaderboard": key,
          "friends_and_me": friends_leaderboard(r, p, key)})


def command_submit(args, r):
    p = normalize_player(args.player)
    n = player_count(r)
    if int(p[1:]) > n or int(p[1:]) < 1:
        raise ValueError(f"Player ID must be between P000001 and P{n:06d}")
    if args.kills < 0 or args.damage < 0 or not 0 <= args.placement <= 1:
        raise ValueError("kills/damage must be nonnegative; placement must be in [0,1]")
    s = active_season(r)
    e = MatchEvent(
        event_id=args.event_id or f"manual:{uuid.uuid4().hex}",
        match_id=args.match_id or f"demo:{uuid.uuid4().hex[:12]}",
        player_id=p, mode=args.mode, region=region_for(p), season=s,
        kills=args.kills, damage=args.damage, placement=args.placement,
        wins=int(args.placement >= .9999),
        score=calculated_score(args.kills, args.damage, args.placement),
    )
    res = submit_event(r, e, rate_limit=args.limit)
    explanations = {1: "ACCEPTED", 0: "DUPLICATE_IGNORED",
                    -2: "RATE_LIMIT_EXCEEDED", -3: "SEASON_CHANGED_RETRY"}
    emit({"status": explanations.get(res, str(res)), "event": e.event_id,
          "player": p, "season": s, "score_delta": e.score,
          "player_total_score": r.hget(f"player:{p}:profile", "score")})


def command_status(r):
    s = active_season(r)
    info = r.info("memory")
    emit({"redis": "connected", "active_season": s,
          "configured_synthetic_players": r.get("config:players"),
          "actual_players_total": r.scard("players:all"),
          "season_players": r.scard(f"players:season:{s}"),
          "season_leaderboard_size": r.zcard(f"lb:season:{s}:global"),
          "memory_used_mb": round(info.get("used_memory", 0) / (1024 * 1024), 3)})


def main():
    parser = argparse.ArgumentParser(description="PUBG live rankings using Redis")
    sub = parser.add_subparsers(dest="command", required=True)
    a = sub.add_parser("init", help="Initialize project and deterministic friends")
    a.add_argument("--players", type=int, default=5000)
    a.add_argument("--season", type=int, default=1)
    a = sub.add_parser("import", help="Stream the CSV from the Kaggle archive")
    group = a.add_mutually_exclusive_group(required=True)
    group.add_argument("--zip", help="Path to Kaggle ZIP (train_V2.csv inside)")
    group.add_argument("--csv", help="Path to a CSV file")
    a.add_argument("--limit", type=int, default=100000)
    a.add_argument("--skip", type=int, default=0)
    a.add_argument("--season", type=int, default=1)
    a.add_argument("--batch-size", type=int, default=250)
    a.add_argument("--progress", type=int, default=10000)
    a.add_argument("--delay-ms", type=float, default=0.0)
    for cmd in ("top", "rank", "around", "friends"):
        a = sub.add_parser(cmd)
        if cmd != "top":
            a.add_argument("--player", required=True)
        a.add_argument("--scope", choices=["alltime", "season", "mode", "region", "region-mode"], default="season")
        a.add_argument("--season", type=int)
        a.add_argument("--mode", choices=MODES)
        a.add_argument("--region", choices=["EU", "NA", "ASIA", "SA"])
        if cmd == "top":
            a.add_argument("-n", type=int, default=10)
        if cmd == "around":
            a.add_argument("--distance", type=int, default=3)
    a = sub.add_parser("profile")
    a.add_argument("--player", required=True)
    a.add_argument("--season", type=int)
    a = sub.add_parser("submit", help="Submit one live match with an atomic rate limit")
    a.add_argument("--player", required=True)
    a.add_argument("--kills", type=int, required=True)
    a.add_argument("--damage", type=float, required=True)
    a.add_argument("--placement", type=float, required=True)
    a.add_argument("--mode", default="solo-fpp", choices=MODES)
    a.add_argument("--event-id", help="Optional fixed ID; retrying it tests idempotency")
    a.add_argument("--match-id")
    a.add_argument("--limit", type=int, default=5, help="Accepted submissions per player per minute")
    a = sub.add_parser("reset-season", help="Atomically switch to a new season and expire old season keys")
    a.add_argument("--new", type=int, required=True)
    a.add_argument("--old-ttl", type=int, default=604800)
    sub.add_parser("status")
    a = sub.add_parser("benchmark", help="Measure query latency and compare Sorted Sets vs Hash scanning")
    a.add_argument("--trials", type=int, default=100)
    a.add_argument("--max-players", type=int, default=2000)
    args = parser.parse_args()
    try:
        r = connect()
        if args.command == "init":
            initialize(r, args.players, args.season)
            emit({"ok": True, "configured_players": player_count(r), "active_season": active_season(r)})
        elif args.command == "import":
            if args.limit < 1 or args.batch_size < 1 or args.skip < 0 or args.season < 1:
                raise ValueError("Invalid import limits, skip, batch or season")
            command_import(args, r)
        elif args.command == "top": command_top(args, r)
        elif args.command == "profile": command_profile(args, r)
        elif args.command == "rank": command_rank(args, r)
        elif args.command == "around": command_around(args, r)
        elif args.command == "friends": command_friends(args, r)
        elif args.command == "submit": command_submit(args, r)
        elif args.command == "status": command_status(r)
        elif args.command == "reset-season": emit(reset_season(r, args.new, args.old_ttl))
        elif args.command == "benchmark":
            from benchmark import run_benchmark
            emit(run_benchmark(r, trials=args.trials, max_players=args.max_players))
    except (RuntimeError, ValueError, FileNotFoundError, KeyError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
