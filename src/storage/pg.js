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
