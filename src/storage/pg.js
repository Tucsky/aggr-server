const { Pool } = require('pg')
const config = require('../config')

const COLUMNS = 'time,market,price,size,side,liquidation'

class PgStorage {
  constructor() {
    this.name = 'pg'
    // 'trade' (like files.js): pg is a raw-trade writer and does not serve
    // aggr's GET /historical. Declaring 'point' would make an api-enabled pg
    // node be selected for /historical and return an empty 200 from the
    // stubbed fetch() instead of an honest 501. Flip to 'point' if fetch() is
    // ever implemented to serve trades_1m.
    this.format = 'trade'
    this.pool = null
  }

  async connect() {
    if (!this.pool) {
      this.pool = new Pool({
        host: config.pgHost,
        port: config.pgPort,
        user: config.pgUser,
        password: config.pgPassword,
        database: config.pgDatabase
      })

      this.pool.on('error', err => {
        console.error(`[storage/${this.name}] idle pool client error`, err)
      })
    }

    // one statement per query(): continuous-aggregate DDL cannot run inside
    // the implicit transaction node-postgres wraps multi-statement strings in
    for (const statement of PgStorage.SCHEMA_STATEMENTS) {
      await this.pool.query(statement)
    }

    console.log(`[storage/${this.name}] schema ready on ${config.pgDatabase}`)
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
    const step = batchSize > 0 ? batchSize : trades.length

    for (let i = 0; i < trades.length; i += step) {
      const slice = trades.slice(i, i + step)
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

  async save(trades) {
    if (!trades || !trades.length) {
      return
    }

    const batches = PgStorage.buildInsertBatches(trades, config.pgBatchSize)
    const client = await this.pool.connect()

    try {
      await client.query('BEGIN')
      for (const batch of batches) {
        await client.query(batch.text, batch.values)
      }
      await client.query('COMMIT')
    } catch (err) {
      try {
        await client.query('ROLLBACK')
      } catch (_rollbackErr) {
        // ignore rollback failure; surface the original error
      }
      throw err
    } finally {
      client.release()
    }
  }

  async fetch() {
    // weaver reads Postgres directly; aggr's /historical is not served here
    return { format: this.format, results: [] }
  }
}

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

  'SELECT create_hypertable(\'trades\', \'time\', if_not_exists => TRUE)',

  'CREATE INDEX IF NOT EXISTS trades_market_time_idx ON trades (market, time DESC)',

  `CREATE MATERIALIZED VIEW IF NOT EXISTS trades_1m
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
    WITH NO DATA`,

  `SELECT add_continuous_aggregate_policy('trades_1m',
    start_offset => INTERVAL '10 minutes',
    end_offset   => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE)`,

  // CREATE MATERIALIZED VIEW IF NOT EXISTS is a no-op on an already-existing
  // view, so this converges already-deployed databases onto real-time
  // aggregation too; harmless no-op on a freshly created view
  'ALTER MATERIALIZED VIEW trades_1m SET (timescaledb.materialized_only = false)',

  'ALTER TABLE trades SET (timescaledb.compress, timescaledb.compress_segmentby = \'market\')',

  'SELECT add_compression_policy(\'trades\', INTERVAL \'1 day\', if_not_exists => TRUE)',

  'SELECT add_retention_policy(\'trades\', INTERVAL \'30 days\', if_not_exists => TRUE)'
]

module.exports = PgStorage
