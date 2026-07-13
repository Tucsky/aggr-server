# TimescaleDB Storage Backend Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a `pg` storage backend (`src/storage/pg.js`) that bulk-inserts raw trades into a TimescaleDB hypertable and lets a continuous aggregate compute 1m OHLCV, so Postgres becomes aggr-server's single source of truth.

**Architecture:** A thin, duck-typed backend modeled on `files.js` (raw passthrough), NOT `influx.js` (no bucketing in JS). `save(trades)` maps each in-memory trade object to a row and issues chunked multi-row `INSERT`s. `connect()` idempotently ensures the schema (hypertable + index + `trades_1m` continuous aggregate + compression/retention policies). `fetch()` is a stub — weaver reads Postgres directly. Pure mapping/SQL-building logic is unit-tested with no database; DB behaviour is covered by env-gated integration tests.

**Tech Stack:** Node.js 20.5.0 (CommonJS), `pg` (node-postgres) connection Pool, TimescaleDB (Postgres 16), Node's built-in `node:test` + `node:assert` test runner (zero new test deps).

## Global Constraints

- **Node 20.5.0 / CommonJS** — no ESM, no TypeScript. Use `require`/`module.exports`.
- **ESLint style** — no semicolons, single quotes, 2-space indent. `npm run lint` must pass; a pre-commit `prettier --write` runs via lefthook.
- **Storage loader contract** — `Server.initStorages()` does `new (require('./storage/pg'))()`, so `src/storage/pg.js` MUST `module.exports = PgStorage` (the class itself). `connect()` is called only if it's a function (`server.js:119`).
- **Trade object shape** (verified) — `save(trades)` receives objects `{ exchange, pair, timestamp (ms), price, size, side, liquidation? }`. `side` is the **string** `'buy'`/`'sell'` (NOT 1/2 — the `typedef.js` comment is aspirational). There is no trade ID on the object.
- **Side encoding in DB** — `SMALLINT`, `'buy'→1`, `'sell'→2`.
- **Insert strategy** — chunked multi-row parameterized `INSERT`, batch size = `config.pgBatchSize` (default 5000; keeps params under Postgres' 65535 cap at 6 cols/row). Plain `pg` only, no `COPY`.
- **Error handling** — `save()` rejects on failure (does not swallow); `server.js` logs and drops the chunk. No retry buffer in v1. See `docs/superpowers/notes/timescaledb-backend-known-limitations.md`.
- **Idempotency** — every DDL statement uses `IF NOT EXISTS` / `if_not_exists => TRUE` so `connect()` is safely re-runnable.
- **DDL execution** — run each DDL statement in its OWN `pool.query()` call. Do NOT concatenate them into one multi-statement string: node-postgres wraps multi-statement strings in an implicit transaction, and `CREATE MATERIALIZED VIEW ... (timescaledb.continuous)` cannot run inside a transaction block.

---

## File Structure

- **Create** `src/storage/pg.js` — the whole backend: `PgStorage` class + static pure helpers (`mapTradeValues`, `buildInsertBatches`) + `SCHEMA_STATEMENTS` constant. Single file keeps the upstream-merge surface small (an explicit design value).
- **Modify** `src/config.js` — add `pg*` keys to `defaultConfig`.
- **Modify** `package.json` — add `pg` dependency; change `test` script to `node --test`.
- **Create** `test/pg.test.js` — unit tests for the pure helpers + class contract (no DB).
- **Create** `test/pg.integration.test.js` — env-gated integration tests (`connect()` idempotency, `save()` round-trip, `trades_1m` read).
- **Create** `docker-compose.timescale.yml` — a local TimescaleDB for integration tests / manual verification.

---

## Task 1: Dependency, config keys, and test harness

**Files:**
- Modify: `package.json` (add `pg` dep, set `test` script)
- Modify: `src/config.js` (add `pg*` defaults to `defaultConfig`)
- Test: `test/config-pg.test.js`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: `config.pgHost` (`'localhost'`), `config.pgPort` (`5432`), `config.pgUser` (`'postgres'`), `config.pgPassword` (`'postgres'`), `config.pgDatabase` (`'significant_trades'`), `config.pgBatchSize` (`5000`). The `pg` package installed. `npm test` runs the `node --test` runner.

- [ ] **Step 1: Write the failing test**

Create `test/config-pg.test.js`:

```js
const test = require('node:test')
const assert = require('node:assert')

test('config exposes pg* defaults', () => {
  const config = require('../src/config')

  assert.equal(config.pgHost, 'localhost')
  assert.equal(config.pgPort, 5432)
  assert.equal(config.pgUser, 'postgres')
  assert.equal(config.pgPassword, 'postgres')
  assert.equal(config.pgDatabase, 'significant_trades')
  assert.equal(config.pgBatchSize, 5000)
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `node --test test/config-pg.test.js`
Expected: FAIL — assertions fail because `config.pgHost` etc. are `undefined`.

- [ ] **Step 3: Add the config defaults**

In `src/config.js`, inside the `defaultConfig` object, add these keys next to the existing `influx*` keys (match the surrounding no-semicolon / single-quote style):

```js
  // postgres/timescaledb server to use when storage is set to "pg"
  pgHost: 'localhost',
  pgPort: 5432,
  pgUser: 'postgres',
  pgPassword: 'postgres',
  pgDatabase: 'significant_trades',

  // max rows per multi-row INSERT (6 cols/row keeps params under 65535)
  pgBatchSize: 5000,
```

- [ ] **Step 4: Switch the test script to the node test runner**

In `package.json`, change the `test` script:

```json
    "test": "node --test",
```

- [ ] **Step 5: Install the pg dependency**

Run: `npm install pg@^8`
Expected: `pg` appears under `dependencies` in `package.json` and `package-lock.json` updates.

- [ ] **Step 6: Run test to verify it passes**

Run: `node --test test/config-pg.test.js`
Expected: PASS (1 test).

- [ ] **Step 7: Lint**

Run: `npm run lint`
Expected: no errors from the changed files.

- [ ] **Step 8: Commit**

```bash
git add package.json package-lock.json src/config.js test/config-pg.test.js
git commit -m "feat(pg): add pg dependency, pg* config defaults, node --test harness"
```

---

## Task 2: Backend class contract + pure mapping/batching helpers (no DB)

**Files:**
- Create: `src/storage/pg.js`
- Test: `test/pg.test.js`

**Interfaces:**
- Consumes: `config.pgBatchSize` (from Task 1); the `pg` package (from Task 1).
- Produces:
  - `class PgStorage` with `module.exports = PgStorage`.
  - `new PgStorage()` → `{ name: 'pg', format: 'point', pool: null }` (constructor creates NO connection).
  - `PgStorage.mapTradeValues(trade)` → `[Date, string, number, number, number, boolean]` in column order `(time, market, price, size, side, liquidation)`.
  - `PgStorage.buildInsertBatches(trades, batchSize)` → `Array<{ text: string, values: any[] }>` (empty array for empty input).
  - `async fetch()` → `{ format: 'point', results: [] }`.

- [ ] **Step 1: Write the failing test**

Create `test/pg.test.js`:

```js
const test = require('node:test')
const assert = require('node:assert')
const PgStorage = require('../src/storage/pg')

test('constructor sets contract fields and no pool', () => {
  const s = new PgStorage()
  assert.equal(s.name, 'pg')
  assert.equal(s.format, 'point')
  assert.equal(s.pool, null)
})

test('mapTradeValues maps a buy trade to column-ordered values', () => {
  const trade = {
    exchange: 'BINANCE',
    pair: 'BTCUSDT',
    timestamp: 1_700_000_000_000,
    price: 42000.5,
    size: 0.1,
    side: 'buy'
  }
  const [time, market, price, size, side, liquidation] =
    PgStorage.mapTradeValues(trade)

  assert.ok(time instanceof Date)
  assert.equal(time.getTime(), 1_700_000_000_000)
  assert.equal(market, 'BINANCE:BTCUSDT')
  assert.equal(price, 42000.5)
  assert.equal(size, 0.1)
  assert.equal(side, 1)
  assert.equal(liquidation, false)
})

test('mapTradeValues encodes sell as 2 and liquidation flag', () => {
  const values = PgStorage.mapTradeValues({
    exchange: 'BITMEX',
    pair: 'XBTUSD',
    timestamp: 1,
    price: 100,
    size: 5,
    side: 'sell',
    liquidation: true
  })
  assert.equal(values[4], 2)
  assert.equal(values[5], true)
})

test('buildInsertBatches returns [] for no trades', () => {
  assert.deepEqual(PgStorage.buildInsertBatches([], 5000), [])
})

test('buildInsertBatches chunks by batchSize and resets placeholders per batch', () => {
  const trades = [
    { exchange: 'A', pair: 'X', timestamp: 1, price: 1, size: 1, side: 'buy' },
    { exchange: 'A', pair: 'X', timestamp: 2, price: 2, size: 2, side: 'sell' },
    { exchange: 'A', pair: 'X', timestamp: 3, price: 3, size: 3, side: 'buy' }
  ]
  const batches = PgStorage.buildInsertBatches(trades, 2)

  assert.equal(batches.length, 2)
  // batch 1: two rows -> 12 params, placeholders $1..$12
  assert.equal(batches[0].values.length, 12)
  assert.ok(batches[0].text.includes('($1,$2,$3,$4,$5,$6)'))
  assert.ok(batches[0].text.includes('($7,$8,$9,$10,$11,$12)'))
  assert.ok(
    batches[0].text.startsWith(
      'INSERT INTO trades(time,market,price,size,side,liquidation) VALUES '
    )
  )
  // batch 2: one row -> 6 params, placeholders reset to $1..$6
  assert.equal(batches[1].values.length, 6)
  assert.ok(batches[1].text.trim().endsWith('($1,$2,$3,$4,$5,$6)'))
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `node --test test/pg.test.js`
Expected: FAIL — `Cannot find module '../src/storage/pg'`.

- [ ] **Step 3: Write the minimal implementation**

Create `src/storage/pg.js`:

```js
const { Pool } = require('pg')
const config = require('../config')

const COLUMNS = 'time,market,price,size,side,liquidation'

class PgStorage {
  constructor() {
    this.name = 'pg'
    this.format = 'point'
    this.pool = null
  }

  static mapTradeValues(trade) {
    return [
      new Date(trade.timestamp),
      trade.exchange + ':' + trade.pair,
      trade.price,
      trade.size,
      trade.side === 'buy' ? 1 : 2,
      !!trade.liquidation
    ]
  }

  static buildInsertBatches(trades, batchSize) {
    const batches = []

    for (let i = 0; i < trades.length; i += batchSize) {
      const slice = trades.slice(i, i + batchSize)
      const values = []
      const tuples = slice.map((trade, j) => {
        const base = j * 6
        values.push(...PgStorage.mapTradeValues(trade))
        return `($${base + 1},$${base + 2},$${base + 3},$${base + 4},$${base +
          5},$${base + 6})`
      })

      batches.push({
        text: `INSERT INTO trades(${COLUMNS}) VALUES ${tuples.join(',')}`,
        values
      })
    }

    return batches
  }

  async fetch() {
    // weaver reads Postgres directly; aggr's /historical is not served here
    return { format: this.format, results: [] }
  }
}

module.exports = PgStorage
```

- [ ] **Step 4: Run test to verify it passes**

Run: `node --test test/pg.test.js`
Expected: PASS (5 tests).

- [ ] **Step 5: Lint**

Run: `npm run lint`
Expected: no errors. (If prettier reformats the placeholder template string differently, accept its formatting.)

- [ ] **Step 6: Commit**

```bash
git add src/storage/pg.js test/pg.test.js
git commit -m "feat(pg): PgStorage contract + pure trade mapping/batching helpers"
```

---

## Task 3: Schema DDL + `connect()`

**Files:**
- Modify: `src/storage/pg.js` (add `SCHEMA_STATEMENTS` + `connect()`)
- Create: `docker-compose.timescale.yml`
- Test: `test/pg.integration.test.js`

**Interfaces:**
- Consumes: `config.pgHost/pgPort/pgUser/pgPassword/pgDatabase` (Task 1); `PgStorage` class (Task 2).
- Produces:
  - `PgStorage.SCHEMA_STATEMENTS` → `string[]` (one DDL statement per element).
  - `async connect()` → creates `this.pool` (a `pg.Pool`) and runs each `SCHEMA_STATEMENTS` element via its own `this.pool.query(...)`; resolves when the schema exists. Safe to call repeatedly.

- [ ] **Step 1: Create the local TimescaleDB compose file**

Create `docker-compose.timescale.yml`:

```yaml
services:
  timescale:
    image: timescale/timescaledb:latest-pg16
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: significant_trades
    ports:
      - '5432:5432'
```

- [ ] **Step 2: Start TimescaleDB for integration testing**

Run: `docker compose -f docker-compose.timescale.yml up -d`
Then wait for readiness:
Run: `until docker compose -f docker-compose.timescale.yml exec -T timescale pg_isready -U postgres; do sleep 1; done`
Expected: `accepting connections`.

- [ ] **Step 3: Write the failing integration test**

Create `test/pg.integration.test.js`. Every test is gated on `PG_TEST` so the default `npm test` run stays DB-free.

```js
const test = require('node:test')
const assert = require('node:assert')

const RUN_DB = !!process.env.PG_TEST
const PgStorage = require('../src/storage/pg')

test(
  'connect() creates schema and is idempotent',
  { skip: RUN_DB ? false : 'set PG_TEST=1 (and start docker-compose.timescale.yml)' },
  async () => {
    const s = new PgStorage()

    await s.connect()
    // second call must not throw (idempotent DDL)
    await s.connect()

    const { rows: t } = await s.pool.query("SELECT to_regclass('public.trades') AS reg")
    assert.equal(t[0].reg, 'trades')

    const { rows: v } = await s.pool.query(
      "SELECT count(*)::int AS n FROM timescaledb_information.continuous_aggregates WHERE view_name = 'trades_1m'"
    )
    assert.equal(v[0].n, 1)

    await s.pool.end()
  }
)
```

- [ ] **Step 4: Run test to verify it fails**

Run: `PG_TEST=1 node --test test/pg.integration.test.js`
Expected: FAIL — `s.connect is not a function`.

- [ ] **Step 5: Implement `SCHEMA_STATEMENTS` and `connect()`**

In `src/storage/pg.js`, add the `SCHEMA_STATEMENTS` static array (place it after the class, before `module.exports`, then attach it) and the `connect()` method inside the class.

Add this method to the class (after `constructor`):

```js
  async connect() {
    if (!this.pool) {
      this.pool = new Pool({
        host: config.pgHost,
        port: config.pgPort,
        user: config.pgUser,
        password: config.pgPassword,
        database: config.pgDatabase
      })
    }

    // one statement per query(): continuous-aggregate DDL cannot run inside
    // the implicit transaction node-postgres wraps multi-statement strings in
    for (const statement of PgStorage.SCHEMA_STATEMENTS) {
      await this.pool.query(statement)
    }

    console.log(`[storage/${this.name}] schema ready on ${config.pgDatabase}`)
  }
```

After the class definition, before `module.exports = PgStorage`, add:

```js
PgStorage.SCHEMA_STATEMENTS = [
  'CREATE EXTENSION IF NOT EXISTS timescaledb',

  `CREATE TABLE IF NOT EXISTS trades (
    time        TIMESTAMPTZ      NOT NULL,
    market      TEXT             NOT NULL,
    price       DOUBLE PRECISION NOT NULL,
    size        DOUBLE PRECISION NOT NULL,
    side        SMALLINT         NOT NULL,
    liquidation BOOLEAN          NOT NULL DEFAULT false
  )`,

  "SELECT create_hypertable('trades', 'time', if_not_exists => TRUE)",

  'CREATE INDEX IF NOT EXISTS trades_market_time_idx ON trades (market, time DESC)',

  `CREATE MATERIALIZED VIEW IF NOT EXISTS trades_1m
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
    WITH NO DATA`,

  `SELECT add_continuous_aggregate_policy('trades_1m',
    start_offset => INTERVAL '10 minutes',
    end_offset   => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE)`,

  "ALTER TABLE trades SET (timescaledb.compress, timescaledb.compress_segmentby = 'market')",

  "SELECT add_compression_policy('trades', INTERVAL '1 day', if_not_exists => TRUE)",

  "SELECT add_retention_policy('trades', INTERVAL '30 days', if_not_exists => TRUE)"
]
```

- [ ] **Step 6: Run test to verify it passes**

Run: `PG_TEST=1 node --test test/pg.integration.test.js`
Expected: PASS (1 test) — `connect()` creates the schema and the second call does not throw.

- [ ] **Step 7: Confirm the unit suite still skips cleanly without a DB**

Run: `node --test test/pg.integration.test.js`
Expected: the test is reported skipped (no connection attempted).

- [ ] **Step 8: Lint**

Run: `npm run lint`
Expected: no errors.

- [ ] **Step 9: Commit**

```bash
git add src/storage/pg.js test/pg.integration.test.js docker-compose.timescale.yml
git commit -m "feat(pg): idempotent connect() with hypertable + trades_1m continuous aggregate"
```

---

## Task 4: `save()` — bulk insert + aggregate round-trip

**Files:**
- Modify: `src/storage/pg.js` (add `save()`)
- Modify: `test/pg.integration.test.js` (add save round-trip test)

**Interfaces:**
- Consumes: `config.pgBatchSize` (Task 1); `PgStorage.buildInsertBatches` (Task 2); `this.pool` from `connect()` (Task 3).
- Produces: `async save(trades)` → inserts all trades into `trades`; resolves on success, **rejects** on DB error (does not swallow). No-op (resolves) for an empty array.

- [ ] **Step 1: Write the failing test**

Add to `test/pg.integration.test.js`:

```js
test(
  'save() inserts raw trades that trades_1m aggregates correctly',
  { skip: RUN_DB ? false : 'set PG_TEST=1' },
  async () => {
    const s = new PgStorage()
    await s.connect()

    // isolate this test's market and clean any prior rows
    const market = 'TEST:UNIT'
    await s.pool.query('DELETE FROM trades WHERE market = $1', [market])

    // three trades inside the same 1-minute bucket
    const base = Date.UTC(2024, 0, 1, 0, 0, 0)
    await s.save([
      { exchange: 'TEST', pair: 'UNIT', timestamp: base + 1000, price: 100, size: 2, side: 'buy' },
      { exchange: 'TEST', pair: 'UNIT', timestamp: base + 2000, price: 110, size: 3, side: 'sell' },
      { exchange: 'TEST', pair: 'UNIT', timestamp: base + 3000, price: 105, size: 1, side: 'buy' }
    ])

    const { rows: raw } = await s.pool.query(
      'SELECT count(*)::int AS n FROM trades WHERE market = $1',
      [market]
    )
    assert.equal(raw[0].n, 3)

    // force materialization for the bucket, then read the aggregate
    await s.pool.query(
      "CALL refresh_continuous_aggregate('trades_1m', $1, $2)",
      [new Date(base - 60000), new Date(base + 120000)]
    )
    const { rows: bar } = await s.pool.query(
      'SELECT open, high, low, close, vbuy, vsell, cbuy, csell FROM trades_1m WHERE market = $1',
      [market]
    )

    assert.equal(bar.length, 1)
    assert.equal(Number(bar[0].open), 100)
    assert.equal(Number(bar[0].high), 110)
    assert.equal(Number(bar[0].low), 100)
    assert.equal(Number(bar[0].close), 105)
    assert.equal(Number(bar[0].vbuy), 3) // 2 + 1
    assert.equal(Number(bar[0].vsell), 3)
    assert.equal(Number(bar[0].cbuy), 2)
    assert.equal(Number(bar[0].csell), 1)

    await s.pool.query('DELETE FROM trades WHERE market = $1', [market])
    await s.pool.end()
  }
)

test('save([]) resolves without a pool', async () => {
  const s = new PgStorage()
  await s.save([]) // must not throw even though connect() never ran
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PG_TEST=1 node --test test/pg.integration.test.js`
Expected: FAIL — `s.save is not a function`.

- [ ] **Step 3: Implement `save()`**

Add this method to the `PgStorage` class in `src/storage/pg.js`:

```js
  async save(trades) {
    if (!trades || !trades.length) {
      return
    }

    const batches = PgStorage.buildInsertBatches(trades, config.pgBatchSize)

    for (const batch of batches) {
      await this.pool.query(batch.text, batch.values)
    }
  }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `PG_TEST=1 node --test test/pg.integration.test.js`
Expected: PASS (all integration tests, including the new aggregate round-trip and the empty-array no-op).

- [ ] **Step 5: Run the full suite (DB-free) to confirm nothing regressed**

Run: `node --test`
Expected: unit tests PASS; integration tests reported skipped.

- [ ] **Step 6: Lint**

Run: `npm run lint`
Expected: no errors.

- [ ] **Step 7: Commit**

```bash
git add src/storage/pg.js test/pg.integration.test.js
git commit -m "feat(pg): save() bulk-inserts trades; verified via trades_1m round-trip"
```

---

## Task 5: End-to-end wiring verification + docs

**Files:**
- Modify: `docs/superpowers/specs/2026-07-13-timescaledb-storage-backend-design.md` (flip status to implemented; record resolved `pg` version)
- Modify: `config.json.example` (document the `pg` storage option + `pg*` keys)

**Interfaces:**
- Consumes: the complete `PgStorage` backend (Tasks 2–4).
- Produces: a runnable configuration and a verified end-to-end path (exchange → chunk → `save()` → `trades` → `trades_1m`).

- [ ] **Step 1: Document the pg backend in the example config**

In `config.json.example`, add `pg*` keys alongside the existing storage options (match the file's JSON style). Include a comment-free JSON entry — set `storage` to include `"pg"` and add:

```json
  "pgHost": "localhost",
  "pgPort": 5432,
  "pgUser": "postgres",
  "pgPassword": "postgres",
  "pgDatabase": "significant_trades",
  "pgBatchSize": 5000
```

(If `config.json.example` has no `storage` key, add `"storage": ["pg"]`. If it already lists a storage array, add `"pg"` to it.)

- [ ] **Step 2: Run aggr-server against a live TimescaleDB end to end**

Ensure the compose DB from Task 3 is up (`docker compose -f docker-compose.timescale.yml up -d`), then run the collector for a real market:

Run: `node index storage=pg pairs="BINANCE:btcusdt" pgHost=localhost pgPort=5432`
Expected: startup logs include `[storage] using "pg" storage solution` and `[storage/pg] schema ready on significant_trades`, then no `saving failure` errors as trades arrive. Let it run ~2 minutes.

- [ ] **Step 3: Verify raw trades and a live 1m bar**

In a second terminal:

Run: `docker compose -f docker-compose.timescale.yml exec -T timescale psql -U postgres -d significant_trades -c "SELECT count(*) FROM trades; SELECT time, open, high, low, close, vbuy, vsell FROM trades_1m ORDER BY time DESC LIMIT 3;"`
Expected: `trades` count is non-zero and rising between runs; `trades_1m` returns recent bars whose O/H/L/C look sane for BTC. The most recent bucket updates live between queries (real-time aggregation), confirming the forming bar is served without waiting for the materialization policy.

- [ ] **Step 4: Stop the collector and the DB**

Run: `docker compose -f docker-compose.timescale.yml down`
(Stop the `node index` process with Ctrl-C.)

- [ ] **Step 5: Record the resolved pg version and flip the spec status**

Check the installed version:
Run: `node -e "console.log(require('pg/package.json').version)"`

In `docs/superpowers/specs/2026-07-13-timescaledb-storage-backend-design.md`, change the status line from `spec / not yet implemented` to `implemented` and note the resolved `pg` version and that verification steps 1–3 passed.

- [ ] **Step 6: Commit**

```bash
git add config.json.example docs/superpowers/specs/2026-07-13-timescaledb-storage-backend-design.md
git commit -m "docs(pg): document pg storage in example config; mark backend implemented"
```

---

## Self-Review

**Spec coverage:**
- Thin `pg.js` modeled on `files.js`, `format='point'` → Tasks 2–4.
- `connect()` idempotent schema (hypertable + index + `trades_1m` + policies) → Task 3.
- `save()` chunked multi-row INSERT, side mapping, market build, reject-on-error → Tasks 2 & 4.
- `fetch()` stub → Task 2.
- Config `pg*` keys → Task 1; example config → Task 5.
- `pg` dependency → Task 1.
- Real-time aggregation / live forming bar → verified in Task 5 Step 3.
- Compression + retention policies → Task 3 `SCHEMA_STATEMENTS`.
- Accepted v1 limitations (double-count on recovery, chunk-drop on failure) → encoded as the Global Constraint + reject-on-error behaviour; documented in the existing known-limitations note.
- Spec verification steps 1–4 → Task 5 Steps 2–3 (retention/compression firing over days is left to the deployment, matching the spec's "sized to how much raw history is worth keeping").

**Placeholder scan:** No TBD/TODO/"handle edge cases" — every code step shows full code; the retention interval is a concrete `30 days` (tunable in deployment), not a placeholder.

**Type consistency:** `mapTradeValues` returns the 6-tuple used by `buildInsertBatches`; `buildInsertBatches(trades, batchSize)` signature matches its `save()` call site (`config.pgBatchSize`); `SCHEMA_STATEMENTS` (static array) matches its `connect()` loop; `trades_1m` `FILTER (WHERE side = 1/2)` matches the `'buy'→1 / 'sell'→2` encoding in `mapTradeValues`.
