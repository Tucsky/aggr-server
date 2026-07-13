# aggr-server architecture — notes for the TimescaleDB backend

> Captured 2026-07-13 from a source read of upstream `Tucsky/aggr-server` **v1.2.0**.
> The fork's `master` may be slightly ahead of 1.2.0 — reconcile line numbers
> before relying on them. These notes exist so the `pg.js` backend can be built
> without re-deriving the architecture.

## Data flow (end to end)

```
Exchanges (Binance, Coinbase, …)
   │  aggr-server is a WebSocket *client* of each exchange
   ▼
src/exchange.js  emitTrades() / emitLiquidations()
   │  Server wires: exchange.on('trades', dispatchRawTrades)   (server.js:203-204)
   ▼
src/server.js  dispatchRawTrades()   (server.js:768)
   │  this.chunk.push(trade)          (server.js:782)   — flat in-memory raw-trade buffer
   ▼  every backupInterval (5000ms): backupTrades() splices chunk (server.js:144-157)
storage.save(chunk)  called on EVERY configured backend
   ▼
src/storage/influx.js   ← all OHLCV bucketing + resample + retention lives HERE
   ▼
InfluxDB 1.8  (db significant_trades, retention policies aggr_10s … aggr_1d)
```

## Trade shape (`src/typedef.js:1-11`)

`{ exchange, pair, timestamp, price, size, side (1=buy / 2=sell), liquidation? }`

## Bar shape (`src/typedef.js:13-31`, built at `influx.js:436-448`)

`{ time, market (exchange:pair), open, high, low, close, cbuy, csell, vbuy, vsell, lbuy, lsell }`

- `c*` = trade **count** per side, `v*` = **volume** (price×size) per side,
  `l*` = **liquidation** volume per side.
- Empirically, aggr's own `GET /historical` default query returns
  `time, market, open, high, low, close, cbuy, csell, vbuy, vsell` — it does not
  emit a combined `vol`, nor `count`/`lbuy`/`lsell`. Derive `vol = vbuy + vsell`.

## Storage backend contract (duck-typed — NO base class)

Backends are loaded dynamically: `new (require('./storage/'+name))()` in
`Server.initStorages()` (`server.js:100-133`), selected by the `config.storage`
array (`config.js` validates each name resolves to `src/storage/<name>.js`).

| Member | Called at | Notes |
|---|---|---|
| `constructor()` sets `this.name`, `this.format` | `influx.js:15-17`, `files.js:12-14` | `format` = `'point'` (bars) or `'trade'` (raw) |
| `connect()` → Promise *(optional)* | `server.js:122` | influx creates RPs; files has none |
| `save(trades, isExiting)` → Promise | `server.js:157` | receives the raw-trade array; the backend does its own aggregation |
| `fetch({from,to,timeframe,markets})` → `Promise<{format,columns,results}>` | `server.js:434` | serves `GET /historical`; `files.js` stubs it |

Two shipping backends prove pluggability: `influx.js` (aggregating) and
`files.js` (raw passthrough, no OHLC, stubbed `fetch`).

## Read path / API

- Only outward data API is `GET /historical/{from}/{to}/{timeframe}/{markets}`
  (`server.js:380`). `from`/`to` are **milliseconds**; returned bar `time` is
  **Unix seconds**. Markets are `+`-joined and URL-encoded (`/` → `%2F`).
- **No client-facing WebSocket exists** in v1.2.0. The only socket server is an
  internal Unix-domain cluster RPC (`services/socket.js`), off by default.
- The endpoint hardcodes the influx backend: `this.storages[config.storage.indexOf('influx')]`
  (`server.js:405`) and branches on `storage.format === 'point'` (`server.js:413`).

## Coupling notes for a Postgres/Timescale backend

- `server.js` is ~99% storage-agnostic. The only InfluxDB-specific spots are the
  `indexOf('influx')` lookup and the `format` branch — both only matter if aggr's
  own HTTP API must serve from the new backend. **weaver reads Postgres directly**,
  so `pg.js.fetch()` can be a stub and `server.js:405` need not be patched.
- The real substance is that **all bucketing/resample/retention logic lives inside
  `influx.js`** (~600 lines, `processTrades` `:378`, `importPendingBars` `:515`,
  `resample` `:672`). A native backend either ports this, OR (recommended) writes
  raw trades and lets TimescaleDB continuous aggregates do OHLCV in SQL.
- `influx.js` also reaches into `alertService.checkPriceCrossover` (`:475`) and the
  cluster `socketService` (`:951`) — cherry-pick only the aggregation parts as
  reference; don't copy those couplings.
