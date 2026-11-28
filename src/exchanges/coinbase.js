const Exchange = require('../exchange')
const axios = require('axios')
const { getHms, sleep } = require('../helper')

class Coinbase extends Exchange {
  constructor() {
    super()

    this.id = 'COINBASE'

    this.endpoints = {
      PRODUCTS: [
        'https://api.coinbase.com/api/v3/brokerage/market/products?product_type=SPOT',
        // US futures (venue cde), e.g. BIP-20DEC30-CDE "BTC Perp". INTX perps (*-PERP-INTX) stopped
        // trading on Advanced Trade on 2026-10-01 (INTX moved to Deribit) and are no longer listed.
        'https://api.coinbase.com/api/v3/brokerage/market/products?product_type=FUTURE'
      ]
    }

    this.url = pair => {
      if (this.isFuture(pair)) {
        return 'wss://advanced-trade-ws.coinbase.com'
      }

      return 'wss://ws-feed.exchange.coinbase.com'
    }
  }

  /**
   * Futures only trade on Advanced Trade (websocket and REST); spot uses the Exchange feed.
   * @param {string} pair
   */
  isFuture(pair) {
    return !!(this.types && this.types[pair] === 'future')
  }

  formatProducts(response) {
    const products = []
    const types = {}
    // contract size of futures (BIP = 0.01 BTC): trade sizes are in contracts
    const specs = {}

    const [spotResponse, futureResponse] = response

    if (spotResponse && spotResponse.products && spotResponse.products.length) {
      for (const product of spotResponse.products) {
        if (product.status !== 'online') {
          continue
        }

        if (product.alias) {
          // Skip alias-only products like LTC-USDC
          continue
        }

        products.push(product.product_id)
      }
    }

    if (
      futureResponse &&
      futureResponse.products &&
      futureResponse.products.length
    ) {
      for (const product of futureResponse.products) {
        if (product.trading_disabled) {
          continue
        }

        const contractSize = +(
          product.future_product_details &&
          product.future_product_details.contract_size
        )

        products.push(product.product_id)
        types[product.product_id] = 'future'
        specs[product.product_id] = contractSize > 0 ? contractSize : 1
      }
    }

    return {
      products,
      types,
      specs
    }
  }

  /**
   * Sub
   * @param {WebSocket} api
   * @param {string} pair
   */
  async subscribe(api, pair) {
    if (!(await super.subscribe.apply(this, arguments))) {
      return
    }

    const isFuture = this.isFuture(pair)

    api.send(
      JSON.stringify({
        type: 'subscribe',
        ...(isFuture
          ? {
            channel: 'market_trades',
            product_ids: [pair]
          }
          : {
            channels: [{ name: 'matches', product_ids: [pair] }]
          })
      })
    )

    if (isFuture) {
      // this websocket api have a limit of about 10 messages per second.
      await sleep(100 * this.apis.length)
    }
  }

  /**
   * Unsub
   * @param {WebSocket} api
   * @param {string} pair
   */
  async unsubscribe(api, pair) {
    if (!(await super.unsubscribe.apply(this, arguments))) {
      return
    }

    const isFuture = this.isFuture(pair)

    api.send(
      JSON.stringify({
        type: 'unsubscribe',
        ...(isFuture
          ? {
            channel: 'market_trades',
            product_ids: [pair]
          }
          : {
            channels: [{ name: 'matches', product_ids: [pair] }]
          })
      })
    )

    if (isFuture) {
      // this websocket api have a limit of about 10 messages per second.
      await sleep(100 * this.apis.length)
    }
  }

  onMessage(event, api) {
    const json = JSON.parse(event.data)

    if (json) {
      if (json.type === 'match') {
        return this.emitTrades(api.id, [
          this.formatTrade(json, json.product_id)
        ])
      } else if (json.channel === 'market_trades') {
        return this.emitTrades(
          api.id,
          json.events.reduce((acc, event) => {
            if (event.type === 'update') {
              acc.push(
                ...event.trades.map(trade =>
                  this.formatTrade(trade, trade.product_id)
                )
              )
            }

            return acc
          }, [])
        )
      }
    }
  }

  formatTrade(trade, pair) {
    return {
      exchange: this.id,
      pair: pair,
      timestamp: +new Date(trade.time),
      price: +trade.price,
      // futures sizes are contracts: convert to base units
      size: +trade.size * ((this.specs && this.specs[pair]) || 1),
      // both feeds report the maker side (checked on BTC-USD: same side for the same trade ids)
      side: trade.side === 'buy' || trade.side === 'BUY' ? 'sell' : 'buy'
    }
  }
  async getMissingTrades(range, totalRecovered = 0) {
    const isFuture = this.isFuture(range.pair)
    let endpoint
    if (isFuture || !range.earliestTradeId) {
      endpoint = `https://api.coinbase.com/api/v3/brokerage/market/products/${range.pair
      }/ticker?limit=100&end=${Math.round(range.to / 1000)}&start=${Math.round(
        range.from / 1000
      )}`

      // If close to current time, wait to allow trades to accumulate
      if (+new Date() - range.to < 10000) {
        await sleep(10000)
      }
    } else {
      endpoint = `https://api.exchange.coinbase.com/products/${range.pair}/trades?limit=1000&after=${range.earliestTradeId}`
    }

    try {
      const response = await axios.get(endpoint)
      const rawData = Array.isArray(response.data)
        ? response.data
        : response.data.trades || []
      if (!rawData.length) {
        console.log(
          `[${this.id}.recoverMissingTrades] no more trades for ${range.pair}`
        )
        return totalRecovered
      }

      const trades = rawData
        .map(trade => this.formatTrade(trade, range.pair))
        .filter(a => a.timestamp >= range.from + 1 && a.timestamp < range.to)

      if (trades.length) {
        this.emitTrades(null, trades)
        totalRecovered += trades.length
        range.to = trades[trades.length - 1].timestamp
      }

      const remainingMissingTime = range.to - range.from

      const earliestRawTrade = rawData[rawData.length - 1]
      const earliestTradeTime = +new Date(earliestRawTrade.time)

      if (!range.earliestTradeId) {
        if (
          trades.length &&
          remainingMissingTime > 1000 &&
          earliestTradeTime >= range.from
        ) {
          range.earliestTradeId = parseInt(earliestRawTrade.trade_id, 10)
          console.log(
            `[${this.id}.recoverMissingTrades] +${trades.length} ${range.pair
            } ... switching to Exchange API (${getHms(
              remainingMissingTime
            )} remaining)`
          )
          await this.waitBeforeContinueRecovery()
          return this.getMissingTrades(range, totalRecovered)
        } else {
          console.log(
            `[${this.id}.recoverMissingTrades] +${trades.length} ${range.pair
            } (${getHms(remainingMissingTime)} remaining)`
          )
          return totalRecovered
        }
      }

      if (range.earliestTradeId) {
        if (trades.length && remainingMissingTime > 1000 && earliestTradeTime >= range.from) {
          range.earliestTradeId = earliestRawTrade.trade_id
          console.log(
            `[${this.id}.recoverMissingTrades] +${trades.length} ${range.pair
            } ... but there's more (${getHms(remainingMissingTime)} remaining)`
          )
          await this.waitBeforeContinueRecovery()
          return this.getMissingTrades(range, totalRecovered)
        } else {
          // No more needed or no more available
          console.log(
            `[${this.id}.recoverMissingTrades] +${trades.length} ${range.pair
            } (${getHms(remainingMissingTime)} remaining)`
          )
          return totalRecovered
        }
      }
    } catch (err) {
      console.error(
        `[${this.id}] failed to get missing trades on ${range.pair}`,
        err.message
      )
      return totalRecovered
    }
  }
}

module.exports = Coinbase
