"""Measure real Redis latency and compare two ranking data models.

No performance figures are hard-coded. Results are written after running tests.
"""
from __future__ import annotations
import json
import math
import statistics
import time
from pathlib import Path
from typing import Callable


def percentile(values, q: float) -> float:
    xs = sorted(values)
    if not xs:
        return 0.0
    index = (len(xs) - 1) * q / 100
    lo, hi = math.floor(index), math.ceil(index)
    return xs[lo] + (xs[hi] - xs[lo]) * (index - lo)


def timed_query(call: Callable, trials: int = 100) -> dict:
    times = []
    for _ in range(trials):
        t = time.perf_counter_ns()
        call()
        times.append((time.perf_counter_ns() - t) / 1e6)
    return {"n": trials, "mean_ms": round(statistics.mean(times), 4),
            "p50_ms": round(percentile(times, 50), 4),
            "p95_ms": round(percentile(times, 95), 4),
            "p99_ms": round(percentile(times, 99), 4)}


def run_benchmark(r, *, trials=100, max_players=2000) -> dict:
    if trials < 1 or max_players < 10:
        raise ValueError("trials must be >0 and max-players >=10")
    season = int(r.get("season:active") or 1)
    board = f"lb:season:{season}:global"
    # Use actual leaderboard data, but compare only the same subset across models.
    scores = r.zrevrange(board, 0, max_players - 1, withscores=True)
    if len(scores) < 10:
        raise ValueError("Import at least 10 players before benchmarking")
    bench_zset = "bench:comparison:sorted-set"
    bench_hash = "bench:comparison:hash"
    r.delete(bench_zset, bench_hash)
    mapping = {p: score for p, score in scores}
    pipe = r.pipeline(transaction=False)
    pipe.zadd(bench_zset, mapping)
    pipe.hset(bench_hash, mapping={p: str(score) for p, score in scores})
    pipe.execute()
    # Equal data, different read strategy: Redis ZSET ranked lookup vs HASH scan + Python sort.
    def zset_top():
        return r.zrevrange(bench_zset, 0, 9, withscores=True)

    def hash_top():
        vals = r.hgetall(bench_hash)
        return sorted(vals.items(), key=lambda p: (float(p[1]), p[0]), reverse=True)[:10]

    assert [p for p, _ in zset_top()] == [p for p, _ in hash_top()], "Models returned different top players"
    chosen_player = scores[min(len(scores) - 1, len(scores) // 2)][0]
    report = {
        "season": season, "players_compared": len(scores),
        "trials_per_query": trials, "comparison": {
            "redis_sorted_set_top10": timed_query(zset_top, trials),
            "hash_full_scan_python_sort_top10": timed_query(hash_top, trials),
        },
        "additional_queries": {
            "rank_lookup_zrevrank": timed_query(lambda: r.zrevrank(bench_zset, chosen_player), trials),
            "player_profile_hgetall": timed_query(lambda: r.hgetall(f"player:{chosen_player}:profile"), trials),
            "season_top10": timed_query(lambda: r.zrevrange(board, 0, 9, withscores=True), trials),
        },
        "redis_used_memory_mb": round(r.info("memory").get("used_memory", 0) / 1048576, 4),
        "interpretation": "Compare measured top10 p50/p95: sorted-set avoids reading and sorting all scores in the app.",
    }
    Path("results").mkdir(exist_ok=True)
    Path("results/performance.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    r.delete(bench_zset, bench_hash)
    return report
