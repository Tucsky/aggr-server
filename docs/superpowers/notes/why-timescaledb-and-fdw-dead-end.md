# Why a native TimescaleDB backend (and why the FDW bridge is dead)

> Background for anyone picking up this fork. Written 2026-07-13.

## The goal

Real-time-ish **1-minute OHLCV bars in Postgres**, queryable as plain SQL by
`weaver` (a trading bot). InfluxDB, Chronograf, and the FDW were all *means* to
that end — judge every approach purely on "clean 1m bars into Postgres at
acceptable freshness and maintenance cost."

## Approaches considered

1. **`influxdb_fdw` bridge (tried first — DEAD).** Expose InfluxDB to Postgres via
   `pgspider/influxdb_fdw` foreign tables.
   **Root cause it fails:** aggr-server writes every timeframe into *named*
   InfluxDB 1.x retention policies (`aggr_10s`…`aggr_1d`), never the default
   `autogen`. The FDW structurally cannot address named RPs in InfluxDB 1.x:
   - GO_CLIENT build omits the `retention_policy` option entirely.
   - CXX_CLIENT accepts it but forwards it only to the v2 (flux) path, never v1 —
     a silent no-op. Empirically → **0 rows** for every foreign table.
   Only a one-statement hack (`ALTER RETENTION POLICY aggr_10s … DEFAULT`) unblocks
   a single timeframe. Not a general solution. Investigation:
   `../aggr-server/docs/superpowers/investigations/2026-07-12-influxdb-fdw-retention-policy.md`.
   Also note: **Chronograf** is only InfluxDB's dashboard UI (not a Python data
   source), and **InfluxDB 1.x has no realtime websocket** — it is poll/query only.

2. **ETL poller (Option B — shipped as a stopgap in `../aggr-server/poller/`).**
   Keep aggr + InfluxDB vanilla; a small service polls aggr's `/historical`
   endpoint each minute and upserts 1m bars into Postgres. ~1 day, no fork, but
   **two databases run forever** and it's ~60s poll latency.

3. **Native TimescaleDB backend (Option A1 — THIS fork).** Replace InfluxDB with
   Postgres/TimescaleDB as aggr-server's storage backend. **One database, no ETL,
   freshest data (the same 5s flush aggr already uses).**

## Why native, and why Timescale specifically

The storage layer is genuinely pluggable (see the architecture note). The naive
fear — "porting ~600 lines of `influx.js` aggregation" — is avoidable:

- Make `src/storage/pg.js` a **thin raw-trade writer** (structurally like the
  existing `files.js`): on `save(trades)`, bulk-`INSERT` into a Timescale
  **hypertable** `trades(time, market, price, size, side, liquidation)`.
- Let **TimescaleDB continuous aggregates** compute OHLCV declaratively in SQL —
  `time_bucket('1 minute', time)`, `first(price)`/`max`/`min`/`last(price)` for
  O/H/L/C, `sum(size)` split by side for volumes. Any timeframe = one more view.
- Timescale **real-time aggregates** serve the not-yet-materialized current bucket
  live, so the forming 1m bar stays fresh.

Net: **no aggregation code to port** (it becomes SQL), Postgres is the single
source of truth, and weaver reads `trades_1m` directly. The main cost is storing
raw trades (bounded with compression + retention policies) and owning a fork
(mitigated: the backend is one additive file + config, so upstream-merge surface
is small).
