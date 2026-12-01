# PUBG — Real-Time Gaming Leaderboards with Redis

Academic team project — International University of Rabat (UIR), Big Data & AI Engineering, 2026–2027.

> Version 2 application source and historical benchmark files are included. Screenshots and final PDF documentation are pending upload. The source was transferred from the supplied project files; execution and byte-for-byte verification have not yet been performed after transfer.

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


## Quick start

Requirements: Python 3.10+, Docker Compose, Git.

```powershell
git clone https://github.com/Anas023-ch/pubg-redis-leaderboards.git
cd pubg-redis-leaderboards
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d
docker exec pubg-redis redis-cli PING
.\.venv\Scripts\python.exe app.py init --players 5000
```

Download the Kaggle archive (see [data instructions](data/README.txt)) and place it at `data/pubg-finish-placement-prediction.zip`. Run:

```powershell
.\.venv\Scripts\python.exe app.py import --zip data/pubg-finish-placement-prediction.zip --limit 100000
.\.venv\Scripts\python.exe app.py top
.\.venv\Scripts\python.exe web.py
```

Open http://localhost:5000. On Linux/macOS, use `.venv/bin/python` instead of the Windows executable. The dashboard refreshes rankings every three seconds.

To run the unit tests and benchmark:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe app.py benchmark --trials 100 --max-players 2000
```

The tests do not require a Redis connection. Benchmarking requires imported scores. New measurements are written to `results/performance.json`; the historical results are kept separately under [results/v1](results/v1/). Use a dedicated local Redis instance; this academic demo does not implement API authentication or production deployment security.

## Repository structure

- [app.py](app.py): CLI, ingestion and queries
- [dataset.py](dataset.py): validation, cleaning, scoring and player assignment
- [redis_logic.py](redis_logic.py): Redis key model and Lua update script
- [web.py](web.py): Flask JSON API
- [static/index.html](static/index.html): dashboard
- [benchmark.py](benchmark.py): measured ranking comparison
- [tests/test_dataset.py](tests/test_dataset.py): unit tests
- [docker-compose.yml](docker-compose.yml): Redis deployment
- [results/v1/](results/v1/): historical import and benchmark files

## Architecture

```mermaid
flowchart LR
    K[Kaggle ZIP or CSV] --> D[dataset.py]
    D --> A[app.py: ingestion pipeline]
    C[CLI commands] --> A
    B[Web dashboard] --> W[Flask API: web.py]
    A --> L[redis_logic.py]
    W --> L
    L --> R[(Redis 7.4: Lua and data structures)]
    R --> P[AOF persistence]
```


## Limitations

Single Redis node; multi-key Lua needs redesign for Redis Cluster. Authentication, concurrent load tests and a fresh version 2 benchmark remain future work.

## Team

Anas Chentouf · Haitam Hassirahou · Othman Karam · Mohammed Adam Mezzat

Academic supervisor: Pr. Anas K. Nari.
