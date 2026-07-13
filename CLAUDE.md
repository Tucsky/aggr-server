# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Fork context — read this first

This is `munoreqa/aggr-server-timescaledb`, a fork of [`Tucsky/aggr-server`](https://github.com/Tucsky/aggr-server). The fork's purpose is to add a **native TimescaleDB (Postgres) storage backend** (`src/storage/pg.js`) so OHLCV bars land directly in Postgres, replacing InfluxDB. **This backend is not implemented yet** — the repo currently only has the upstream `influx` and `files` backends.

Before working on the Postgres backend, read these in order:
1. `docs/superpowers/notes/why-timescaledb-and-fdw-dead-end.md` — why InfluxDB→Postgres FDW bridging was rejected, and why native Postgres was chosen over the ETL-poller stopgap.
2. `docs/superpowers/notes/aggr-server-architecture.md` — data flow, trade/bar shapes, and the storage backend contract, captured from a source read of the upstream code.
3. `docs/superpowers/specs/2026-07-13-timescaledb-storage-backend-design.md` — the actual design spec for `pg.js` (thin raw-trade writer + TimescaleDB continuous aggregates for OHLCV, not a port of `influx.js`'s bucketing logic).

A separate, already-working stopgap (an ETL poller reading aggr's `/historical` endpoint into Postgres) lives in the sibling deployment repo `../aggr-server` (`poller/`).

## Commands

```bash
npm install                # install deps (Node 20.5.0 / npm 9.8.0 per volta config)
node index                 # run the server directly
npm start                  # run via pm2-runtime (ecosystem.config.js)
npm run dev                # run via pm2-dev with file watching (ecosystem.config.dev.yaml)
npm run lint                # eslint .
npm run lint:fix            # eslint . --fix
```

There is no test suite (`npm test` is a stub that exits with an error) and no build step — this is plain CommonJS Node.js run directly.

Config file setup (first run):
```bash
cp config.json.example config.json
```
CLI overrides: `node index port=3001 pairs="COINBASE:ETH-USD"`, or `node index config=custom.config.json`.

Pre-commit runs `prettier --write` on staged files via `lefthook.yml`.

## Architecture

### Data flow (end to end)

```
Exchanges (Binance, Coinbase, …)
   │  aggr-server is a WebSocket *client* of each exchange
   ▼
src/exchange.js  emitTrades() / emitLiquidations()
   │  Server wires: exchange.on('trades', dispatchRawTrades)
   ▼
src/server.js  dispatchRawTrades()
   │  this.chunk.push(trade)   — flat in-memory raw-trade buffer
   ▼  every backupInterval (default 5000ms): backupTrades() splices chunk
storage.save(chunk)  called on EVERY configured backend
   ▼
src/storage/influx.js   ← all OHLCV bucketing + resample + retention lives HERE
   ▼
InfluxDB 1.8  (db significant_trades, retention policies aggr_10s … aggr_1d)
```

- Trade shape (`src/typedef.js`): `{ exchange, pair, timestamp, price, size, side (1=buy / 2=sell), liquidation? }`.
- Bar shape: `{ time, market (exchange:pair), open, high, low, close, cbuy, csell, vbuy, vsell, lbuy, lsell }`. `c*` = trade count per side, `v*` = volume (price×size) per side, `l*` = liquidation volume per side.

### Exchange adapters (`src/exchanges/`)

One file per exchange (e.g. `binance.js`, `bitmex.js`, `okex.js`; `mexc/` is a subdirectory with separate spot/futures modules). Each extends the `Exchange` base class in `src/exchange.js`, which handles WebSocket connection lifecycle (`apis`, keep-alive pings, connect/disconnect promises) and emits `trades`/`liquidations` events consumed by `Server`. New exchanges are added by dropping a new file/directory into `src/exchanges/` — `index.js` auto-discovers everything there if `config.exchanges` isn't explicitly set.

### Storage backends (`src/storage/`) — duck-typed, no base class

Backends are loaded dynamically by name (`new (require('./storage/'+name))()` in `Server.initStorages()`, `src/server.js`), selected via the `config.storage` array. Contract:

| Member | Notes |
|---|---|
| `constructor()` | sets `this.name`, `this.format` (`'point'` for bars, `'trade'` for raw) |
| `connect()` → Promise *(optional)* | e.g. influx creates retention policies; `files` has none |
| `save(trades, isExiting)` → Promise | receives the raw-trade array; backend does its own aggregation |
| `fetch({from,to,timeframe,markets})` → `Promise<{format,columns,results}>` | serves `GET /historical`; `files.js` stubs it |

Two shipping backends: `influx.js` (aggregating — owns all bucketing/resample/retention logic, ~600 lines) and `files.js` (raw passthrough, no OHLC, stubbed `fetch`). `server.js` is almost entirely storage-agnostic except for a hardcoded `indexOf('influx')` lookup and a `format === 'point'` branch in the `/historical` endpoint handler — both only matter if a backend must serve aggr's own HTTP API (weaver, the downstream consumer motivating this fork, reads Postgres directly and doesn't need that).

### Read path / API

Only outward data API is `GET /historical/{from}/{to}/{timeframe}/{markets}` (`src/server.js`). `from`/`to` are milliseconds; returned bar `time` is Unix seconds. Markets are `+`-joined and URL-encoded (`/` → `%2F`). There is no client-facing WebSocket in this version — the only socket server is an internal Unix-domain cluster RPC (`src/services/socket.js`), off by default.

### Services (`src/services/`)

- `connections.js` — tracks/persists exchange+pair connection state across restarts, used to fill gaps on reconnect.
- `alert.js` — price-crossover alerts delivered via web push (VAPID keys in `.env`).
- `catalog.js` — product/market catalog handling.
- `socket.js` — internal cluster RPC socket (API node ↔ collector nodes), off by default.

### Clustering model

Designed to run as multiple instances: dedicated **collector** instances (subscribe to trades, write to InfluxDB) plus one **API** instance (serves `/historical`, querying collectors directly for not-yet-persisted data via `influxCollectors`). Configured via `api`/`collect` flags per config file — see README's "Working with Clusters" section.

### Config (`src/config.js`)

Defaults live in `defaultConfig` inside `src/config.js` — don't edit them there for a deployment; override via `config.json` (copied from `config.json.example`) or CLI args (`key=value`) or `.env` (loaded via `dotenv`, `override: true`). CLI/`.env` takes precedence over `config.json`, which takes precedence over the in-code defaults.
