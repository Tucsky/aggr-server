# Design: native TimescaleDB storage backend for aggr-server

> Status: **implemented.** This is the entry point for continuing
> the fork. Supporting background: `../notes/aggr-server-architecture.md` and
> `../notes/why-timescaledb-and-fdw-dead-end.md`.
> Analysis was done against upstream v1.2.0 — reconcile with the fork's `master`.
>
> **Verification (2026-07-13, Task 5):** `src/storage/pg.js` implemented and wired
> up (`config.json.example` now includes `"pg"` in `storage` + the six `pg*` keys).
> Resolved `pg` (node-postgres) dependency version: **8.22.0** (against
> `timescale/timescaledb:latest-pg16`, TimescaleDB extension `2.28.2`). Ran
> `node index storage=pg pairs="BINANCE:btcusdt" pgHost=localhost pgPort=5432`
> for ~2 minutes against the live Binance websocket and the compose TimescaleDB:
> startup logs showed `[storage] using "pg" storage solution` and
> `[storage/pg] schema ready on significant_trades`; zero `saving failure` errors
> over the run; `trades` rows rose from 609 → 2314 → 2585 → 3586 across repeated
> queries; `trades_1m` returned a materialized bucket
> (`2026-07-13 07:52:00+00, open 63001.73, high 63001.73, low 62976.73,
> close 62976.73, vbuy 3.65, vsell 7.61`) with sane BTC O/H/L/C.
>
> **Follow-up (2026-07-13, Task 5 fix):** on TimescaleDB 2.13+ (confirmed on
> 2.28.2), `materialized_only` defaults to `true`, so real-time aggregation is
> **not** on by default as an earlier draft of this doc claimed — a continuous
> aggregate created via plain `CREATE MATERIALIZED VIEW ... WITH
> (timescaledb.continuous) AS ... WITH NO DATA` comes up with the forming bucket
> hidden until the refresh policy materializes it. `pg.js`'s `SCHEMA_STATEMENTS`
> now sets `timescaledb.materialized_only = false` explicitly in the `CREATE
> MATERIALIZED VIEW` options, plus a follow-up `ALTER MATERIALIZED VIEW trades_1m
> SET (timescaledb.materialized_only = false)` statement so already-deployed
> databases (where `CREATE ... IF NOT EXISTS` is a no-op) converge too. Verified
> empirically: `SELECT view_name, materialized_only FROM
> timescaledb_information.continuous_aggregates` now returns `trades_1m | f`, and
> the forming 1-minute bucket is served live.

## Goal

Add a `pg` storage backend so aggr-server writes bars into Postgres/TimescaleDB
as the **single source of truth**, removing InfluxDB. Downstream `weaver` reads
1m OHLCV as plain SQL (`trades_1m`).

## Approach (recommended: thin writer + continuous aggregates)

Keep the new backend dumb; push the OHLCV work into TimescaleDB.

### Runtime trade shape (verified against the fork's source)

`save(trades)` receives an array of trade **objects** (not the array form that
`groupTrades()` produces) straight off `server.js`'s in-memory chunk
(`server.js:788`):

`{ exchange, pair, timestamp (ms), price, size, side, liquidation? }`

Two facts correct the naive reading of `typedef.js`:

- **`side` is the string `'buy'` / `'sell'`**, emitted by every adapter
  (e.g. `binance.js:94`). The `typedef.js` "1 for buy, 2 for sell" comment is
  aspirational — `save()` must encode the string, not assume a number.
- **There is no exchange trade ID** on the object — dedup by a stable key is not
  possible without touching every adapter (see known-limitations note).

### 1. `src/storage/pg.js`
A thin backend modeled on `files.js` (raw passthrough), not on `influx.js`:

- `constructor()` → `this.name = 'pg'`, `this.format = 'trade'`. `format` only
  selects which backend serves `GET /historical` (`server.js` picks the first
  `format === 'point'` storage). Because `fetch()` is stubbed and weaver reads
  Postgres directly, `pg` declares `'trade'` (like `files.js`) so an api-enabled
  pg node returns an honest `501 "no compatible storage"` rather than an empty
  `200` from the stub. Flip to `'point'` if/when `fetch()` is implemented to
  serve `trades_1m`.
- `connect()` → create a `pg` Pool; ensure schema (hypertable + index +
  continuous aggregate + policies) exists, idempotently (every DDL uses
  `IF NOT EXISTS` / `if_not_exists => TRUE`, so `connect()` is safely re-runnable).
- `save(trades)` → map each trade object to a row and **bulk INSERT** into the
  `trades` hypertable. No bucketing in JS. Details:
  - `time` ← `to_timestamp(trade.timestamp / 1000)` (ms → `TIMESTAMPTZ`).
  - `market` ← `trade.exchange + ':' + trade.pair`.
  - `side` ← `trade.side === 'buy' ? 1 : 2`.
  - `liquidation` ← `!!trade.liquidation`.
  - Emit a single multi-row `INSERT INTO trades(time,market,price,size,side,
    liquidation) VALUES (...)`, **chunked into batches of `pgBatchSize`**
    (default 5000) to stay under Postgres' bound-parameter cap. Plain `pg`
    package only — no `COPY` / `pg-copy-streams` unless throughput later demands it.
  - **On error, let the promise reject** — do not swallow. `server.js`'s
    `backupTrades` already `.catch(log)`s, so the failed 5s chunk is dropped (same
    exposure as `influx.js`). No in-memory retry buffer in v1
    (see known-limitations note).
- `fetch({from,to,timeframe,markets})` → may be a **stub** initially: weaver reads
  Postgres directly and doesn't need aggr's `/historical`. Implement later only if
  aggr's own HTTP API must serve from Postgres (then also patch the hardcoded
  `server.js` `indexOf('influx')` lookup — see architecture note).

### 2. Schema (init SQL / ensured in `connect()`)

```sql
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS trades (
    time        TIMESTAMPTZ      NOT NULL,
    market      TEXT             NOT NULL,   -- exchange:pair
    price       DOUBLE PRECISION NOT NULL,
    size        DOUBLE PRECISION NOT NULL,
    side        SMALLINT         NOT NULL,   -- 1=buy, 2=sell (mapped in save())
    liquidation BOOLEAN          NOT NULL DEFAULT false
);
SELECT create_hypertable('trades', 'time', if_not_exists => TRUE);

-- accelerates the aggregate's GROUP BY market and any market-scoped reads
CREATE INDEX IF NOT EXISTS trades_market_time_idx ON trades (market, time DESC);

-- 1m OHLCV continuous aggregate (add 5m/1h/… as more views)
CREATE MATERIALIZED VIEW IF NOT EXISTS trades_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    time_bucket('1 minute', time) AS time,
    market,
    first(price, time) AS open,
    max(price)         AS high,
    min(price)         AS low,
    last(price, time)  AS close,
    sum(size) FILTER (WHERE side = 1) AS vbuy,
    sum(size) FILTER (WHERE side = 2) AS vsell,
    count(*)  FILTER (WHERE side = 1) AS cbuy,
    count(*)  FILTER (WHERE side = 2) AS csell,
    sum(size) FILTER (WHERE liquidation AND side = 1) AS lbuy,
    sum(size) FILTER (WHERE liquidation AND side = 2) AS lsell
FROM trades
GROUP BY 1, 2
WITH NO DATA;

SELECT add_continuous_aggregate_policy('trades_1m',
    start_offset => INTERVAL '10 minutes',
    end_offset   => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE);

-- CREATE MATERIALIZED VIEW IF NOT EXISTS is a no-op on an already-existing
-- view, so already-deployed databases need this ALTER to converge onto
-- real-time aggregation too; harmless no-op on a freshly created view
ALTER MATERIALIZED VIEW trades_1m SET (timescaledb.materialized_only = false);
```

- **Real-time aggregation** must be enabled **explicitly**: on TimescaleDB 2.13+
  (confirmed on 2.28.2), `materialized_only` defaults to `true`, so a continuous
  aggregate created without the option hides the forming, not-yet-materialized
  bucket until the refresh policy runs. The DDL above sets
  `timescaledb.materialized_only = false` in the `CREATE MATERIALIZED VIEW`
  options and follows up with an `ALTER MATERIALIZED VIEW ... SET
  (timescaledb.materialized_only = false)` so the forming bucket is served live,
  both for fresh databases and already-deployed ones.
- Bound raw storage with idempotent policies (both accept `if_not_exists => TRUE`):
  `add_compression_policy('trades', INTERVAL '1 day', if_not_exists => TRUE)` and
  `add_retention_policy('trades', …, if_not_exists => TRUE)` sized to how much raw
  history is worth keeping (aggregates persist independently).

### 3. Config (`src/config.js`)
Add `pg*` keys mirroring the `influx*` ones: `pgHost/pgPort/pgUser/pgPassword/pgDatabase`,
optional `pgBatchSize`. Select via `config.storage = ['pg']` (or `['files','pg']`).

## Accepted v1 limitations

Two correctness risks are **knowingly accepted** for v1 (the raw-trade approach
exposes them where `influx.js` sidesteps them by overwriting whole buckets). Both
are documented with mechanism and upgrade path in
`../notes/timescaledb-backend-known-limitations.md`:

1. **Reconnect recovery can double-count volume** — `recoverSinceLastTrade`
   re-delivers post-gap trades; with no trade ID to dedup on, re-inserted rows
   inflate the continuous aggregate.
2. **A failed `save()` drops that 5s chunk** — `backupTrades` splices the chunk
   before `save()` and only logs on failure.

## Out of scope / deferred decisions
- Whether to keep serving aggr's `/historical` from Postgres (only if a consumer
  other than weaver needs it) — else leave `fetch()` stubbed.
- Backfill of historical data from the existing InfluxDB (one-off migration, separate task).
- Multi-timeframe views beyond 1m — trivial to add as needed.

## Verification

Steps 1–3 were run during implementation (see the status note above); step 4
(policies firing over days) is left to the deployment.

1. Bring up a compose stack with `storage: ['pg']` + a TimescaleDB image.
2. Confirm rows accumulate in `trades`; `SELECT * FROM trades_1m ORDER BY time DESC`
   returns O/H/L/C that match a spot-check against the exchange and against the
   Option-B `bars_1m` table in `../aggr-server`.
3. Confirm the current (forming) 1m bar updates live via real-time aggregation.
   **Result:** confirmed — with `timescaledb.materialized_only = false` set
   explicitly (both in `CREATE MATERIALIZED VIEW` and via the follow-up `ALTER
   MATERIALIZED VIEW`), `timescaledb_information.continuous_aggregates` reports
   `trades_1m | f` and the forming bucket is served live.
4. Confirm compression/retention policies fire and raw-trade volume stays bounded.
