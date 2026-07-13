const test = require('node:test')
const assert = require('node:assert')
const PgStorage = require('../src/storage/pg')

test('constructor sets contract fields and no pool', () => {
  const s = new PgStorage()
  assert.equal(s.name, 'pg')
  assert.equal(s.format, 'trade')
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
