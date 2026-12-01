# PUBG — Real-Time Gaming Leaderboards with Redis

Academic team project — International University of Rabat (UIR), Big Data & AI Engineering, 2026–2027.

> Repository setup in progress: the original application source, screenshots and reproducibility files are pending upload. The description below summarizes the documented prototype, not a runnable release of this repository yet.

## Overview

A Redis-based NoSQL prototype for live gaming leaderboards and player analytics, using PUBG match observations. The project explores query-driven data modeling, efficient data ingestion and coordinated updates.

**Stack:** Python · Redis 7.4 · redis-py · Lua · Flask · Docker · JavaScript

## Features of the documented prototype

- 5,000 synthetic player identities, four regions and six normalized game modes.
- 35 seasonal leaderboard configurations and an all-time leaderboard.
- Player profiles, rankings, nearby ranks, friend rankings and a bounded match history.
- Lua-based atomic execution, per-season event deduplication and fixed-window rate limiting (five accepted public submissions per player per minute).
- Seasonal key namespaces and seven-day expiry of older seasonal data.
- Flask dashboard and command-line interface.
- Dockerized Redis with AOF persistence.

## Data pipeline

Kaggle ZIP/CSV → streaming read → validation and normalization → synthetic player assignment → scoring → Redis pipelining → Lua updates → CLI / web dashboard.

Source: [PUBG Finish Placement Prediction](https://www.kaggle.com/competitions/pubg-finish-placement-prediction/data). The source dataset contains approximately 4.4 million player-match observations; this is not a claim that all rows were imported. Player identities, regions, friendships and seasons are simulated.

Project-specific scoring: `round(100 * kills + 0.5 * damageDealt + 1000 * winPlacePerc)`.

## Data model

| Redis structure | Purpose |
|---|---|
| Sorted Set | Leaderboards and ranks |
| Hash | Player statistics |
| List | Ten most recently ingested matches |
| Set | Friends and processed event IDs |
| String + TTL | Active season and rate counters |

Lua coordinates validation and writes without interleaving other commands on a single Redis instance; runtime errors do not imply automatic rollback.

## Benchmark (documented version 1)

Local sequential experiment on 2,000 players, 100 requests per method.

| Percentile | Sorted Set | Hash + Python sorting |
|---|---:|---:|
| p50 | 0.30 ms | 7.38 ms |
| p95 | 0.61 ms | 11.68 ms |
| p99 | 0.70 ms | 12.25 ms |

Approximately 24.8x lower median latency for the tested Top 10 query (using unrounded measurements). This is not a comparison against SQL or a distributed/concurrent load test. Version 2 is documented as having 16 passing unit tests; the tests have not been rerun for this repository setup.

## Limitations

Single Redis node; multi-key Lua needs redesign for Redis Cluster. Authentication, concurrent load tests and a fresh version 2 benchmark remain future work.

## Team

Anas Chentouf · Haitam Hassirahou · Othman Karam · Mohammed Adam Mezzat

Academic supervisor: Pr. Anas K. Nari.
