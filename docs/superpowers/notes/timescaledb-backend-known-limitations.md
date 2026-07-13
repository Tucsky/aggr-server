# TimescaleDB backend — known limitations (v1)

> Written 2026-07-13 alongside the design spec
> (`../specs/2026-07-13-timescaledb-storage-backend-design.md`).
> These are **knowingly accepted** trade-offs of the thin raw-trade-writer
> approach, not bugs to fix before shipping. Each records the mechanism, why it's
> acceptable for v1, and the upgrade path if it ever bites.

The root difference from `influx.js`: that backend aggregates in JS and
**overwrites whole time buckets** on each write, so re-processing the same trades
is idempotent. `pg.js` writes **raw trades** and lets TimescaleDB continuous
aggregates sum them — so any trade inserted twice is counted twice, and any trade
never inserted is simply absent. The two limitations below are both instances of
that.

## 1. Reconnect recovery can double-count volume

**Mechanism.** On exchange reconnect, `exchange.recoverSinceLastTrade(...)`
(`server.js:228`) refills the gap by re-fetching trades since the last seen one.
Those recovered trades flow through `dispatchRawTrades` → `chunk` → `save()` the
same as live trades. If any of them were already persisted before the disconnect
(overlap at the boundary), `pg.js` inserts them again. The `trades_1m` continuous
aggregate then sums the duplicated rows, **inflating `vbuy`/`vsell`/`cbuy`/`csell`
(and `lbuy`/`lsell`)** for the affected 1m buckets.

**Why accepted for v1.** Trade objects carry **no stable exchange trade ID**
(verified: adapters emit only `{exchange, pair, timestamp, price, size, side,
liquidation?}` — e.g. `binance.js:87-95`). Real dedup would require threading a
trade ID through every adapter — a large, cross-cutting change out of scope for
the initial backend. Overlaps are also bounded (only around reconnects) and
weaver tolerates minor volume noise.

**Upgrade path (in rough order of cost).**
- **Best-effort tuple uniqueness:** `UNIQUE (time, market, price, size, side)` +
  `INSERT ... ON CONFLICT DO NOTHING`. Catches exact re-delivers, but **drops
  legitimate identical trades** that share the same ms/price/size/side — a
  different, quieter form of undercounting. Measure before adopting.
- **Real trade IDs:** thread a stable per-exchange trade ID through all adapters,
  store it, and dedup on `(exchange, trade_id)`. Correct, but its own project.

## 2. A failed `save()` drops that 5s chunk

**Mechanism.** `backupTrades` (`server.js:142`) **splices the chunk out of the
buffer before** calling `save()`, and wraps each backend's `save()` in
`.catch(err => console.error(...))` (`server.js:162`). So if Postgres is briefly
unavailable (restart, failover, network blip), `pg.js.save()` rejects, the error
is logged, and **those ~5 seconds of trades are gone** — they were already removed
from the in-memory buffer and are never retried.

**Why accepted for v1.** This is exactly `influx.js`'s existing exposure — the
loss window is inherent to aggr's splice-then-save design, not something `pg.js`
introduces. Keeping `save()` a plain reject (no swallowing, no retry state) keeps
the backend simple and matches shipped behavior. Brief Postgres downtime is rare
in the target deployment.

**Upgrade path.** A **bounded in-memory retry buffer**: on `save()` failure, hold
the failed chunk and retry it on the next flush, up to a cap (count or age), then
drop. Reduces the loss window at the cost of new state and back-pressure handling
(the buffer must not grow without bound if Postgres stays down). Fixing it
properly for *all* backends would instead mean changing `backupTrades` to only
splice on success — a `server.js` change with wider blast radius.
