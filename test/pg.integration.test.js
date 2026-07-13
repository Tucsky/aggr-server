const test = require('node:test')
const assert = require('node:assert')

const RUN_DB = !!process.env.PG_TEST
const PgStorage = require('../src/storage/pg')

test(
  'connect() creates schema and is idempotent',
  { skip: RUN_DB ? false : 'set PG_TEST=1 (and start docker-compose.timescale.yml)' },
  async () => {
    const s = new PgStorage()

    try {
      await s.connect()
      // second call must not throw (idempotent DDL)
      await s.connect()

      const { rows: t } = await s.pool.query('SELECT to_regclass(\'public.trades\') AS reg')
      assert.equal(t[0].reg, 'trades')

      const { rows: v } = await s.pool.query(
        'SELECT count(*)::int AS n FROM timescaledb_information.continuous_aggregates WHERE view_name = \'trades_1m\''
      )
      assert.equal(v[0].n, 1)

      const { rows: idx } = await s.pool.query(
        'SELECT count(*)::int AS n FROM pg_indexes WHERE indexname = \'trades_market_time_idx\''
      )
      assert.equal(idx[0].n, 1)

      const { rows: jobs } = await s.pool.query(
        'SELECT count(*)::int AS n FROM timescaledb_information.jobs WHERE proc_name IN (\'policy_refresh_continuous_aggregate\',\'policy_compression\',\'policy_retention\')'
      )
      assert.ok(jobs[0].n >= 3, 'expected refresh + compression + retention policies')
    } finally {
      await s.pool.end()
    }
  }
)

test(
  'save() inserts raw trades that trades_1m aggregates correctly',
  { skip: RUN_DB ? false : 'set PG_TEST=1' },
  async () => {
    const s = new PgStorage()
    await s.connect()

    // isolate this test's market and clean any prior rows
    const market = 'TEST:UNIT'

    try {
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
        'CALL refresh_continuous_aggregate(\'trades_1m\', $1::timestamptz, $2::timestamptz)',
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
    } finally {
      await s.pool.end()
    }
  }
)

test('save([]) resolves without a pool', async () => {
  const s = new PgStorage()
  await s.save([]) // must not throw even though connect() never ran
})
