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

    const { rows: t } = await s.pool.query('SELECT to_regclass(\'public.trades\') AS reg')
    assert.equal(t[0].reg, 'trades')

    const { rows: v } = await s.pool.query(
      'SELECT count(*)::int AS n FROM timescaledb_information.continuous_aggregates WHERE view_name = \'trades_1m\''
    )
    assert.equal(v[0].n, 1)

    await s.pool.end()
  }
)
