# Design: native TimescaleDB storage backend for aggr-server

> Status: **spec / not yet implemented.** This is the entry point for continuing
> the fork. Supporting background: `../notes/aggr-server-architecture.md` and
> `../notes/why-timescaledb-and-fdw-dead-end.md`.
> Analysis was done against upstream v1.2.0 — reconcile with the fork's `master`.

## Goal

Add a `pg` storage backend so aggr-server writes bars into Postgres/TimescaleDB
as the **single source of truth**, removing InfluxDB. Downstream `weaver` reads
1m OHLCV as plain SQL (`trades_1m`).

## Approach (recommended: thin writer + continuous aggregates)

Keep the new backend dumb; push the OHLCV work into TimescaleDB.

### 1. `src/storage/pg.js`
A thin backend modeled on `files.js` (raw passthrough), not on `influx.js`:

- `constructor()` → `this.name = 'pg'`, `this.format = 'point'`.
- `connect()` → create a `pg` Pool; ensure schema (hypertable + continuous
  aggregates + policies) exists, idempotently.
- `save(trades)` → **bulk INSERT** raw trades into the `trades` hypertable
  (batched; use `COPY` or multi-row insert). No bucketing in JS.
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
    side        SMALLINT         NOT NULL,   -- 1=buy, 2=sell
    liquidation BOOLEAN          NOT NULL DEFAULT false
);
SELECT create_hypertable('trades', 'time', if_not_exists => TRUE);

-- 1m OHLCV continuous aggregate (add 5m/1h/… as more views)
CREATE MATERIALIZED VIEW IF NOT EXISTS trades_1m
WITH (timescaledb.continuous) AS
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
    schedule_interval => INTERVAL '1 minute');
```

- Enable **real-time aggregation** on the view so the forming bucket is served live.
- Bound raw storage: `add_compression_policy('trades', INTERVAL '1 day')` and a
  `add_retention_policy('trades', …)` sized to how much raw history is worth
  keeping (aggregates persist independently).

### 3. Config (`src/config.js`)
Add `pg*` keys mirroring the `influx*` ones: `pgHost/pgPort/pgUser/pgPassword/pgDatabase`,
optional `pgBatchSize`. Select via `config.storage = ['pg']` (or `['files','pg']`).

## Out of scope / deferred decisions
- Whether to keep serving aggr's `/historical` from Postgres (only if a consumer
  other than weaver needs it) — else leave `fetch()` stubbed.
- Backfill of historical data from the existing InfluxDB (one-off migration, separate task).
- Multi-timeframe views beyond 1m — trivial to add as needed.

## Verification (when implemented)
1. Bring up a compose stack with `storage: ['pg']` + a TimescaleDB image.
2. Confirm rows accumulate in `trades`; `SELECT * FROM trades_1m ORDER BY time DESC`
   returns O/H/L/C that match a spot-check against the exchange and against the
   Option-B `bars_1m` table in `../aggr-server`.
3. Confirm the current (forming) 1m bar updates live via real-time aggregation.
4. Confirm compression/retention policies fire and raw-trade volume stays bounded.
