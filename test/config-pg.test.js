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
