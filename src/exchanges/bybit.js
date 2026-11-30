const Exchange = require('../exchange')
const axios = require('axios')
const { getHms } = require('../helper')

const SPOT_PAIR_REGEX = /-SPOT$/
const TRADE_TOPIC_REGEX = /^publicTrade\./
const SPOT_WS = 'wss://stream.bybit.com/v5/public/spot'
const LINEAR_WS = 'wss://stream.bybit.com/v5/public/linear'
const INVERSE_WS = 'wss://stream.bybit.com/v5/public/inverse'
const RECENT_TRADE_REST = 'https://api.bybit.com/v5/market/recent-trade'

class Bybit extends Exchange {
  constructor() {
    super()

    this.id = 'BYBIT'

    // 600 req / 5s per IP (default 250ms recovery delay is well within it)
    // exceeding it returns 403 "access too frequent" and requires waiting at least 10 minutes
    // https://bybit-exchange.github.io/docs/v5/rate-limit
    this.recoveryRateLimitBackoff = 1000 * 60 * 10

    this.endpoints = {
      PRODUCTS: [
        // linear/inverse are paginated (default page 500, max 1000): without `limit` the linear list
        // stopped at 500 of ~950 instruments and pairs like SOLUSDT never connected. Spot is not paginated.
        'https://api.bybit.com/v5/market/instruments-info?category=spot', // BTCUSDT -> BTCUSDT-SPOT
        'https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000', // BTCUSDT, BTCPERP, BTC-03NOV23
        'https://api.bybit.com/v5/market/instruments-info?category=inverse&limit=1000' // BTCUSD, BTCUSDH24
      ]
    }

    this.url = pair => {
      if (this.types[pair] === 'spot') {
        return SPOT_WS
      }

      if (this.types[pair] === 'linear') {
        return LINEAR_WS
      }

      return INVERSE_WS
    }
  }

  formatProducts(response) {
    const products = []
    const types = {}

    for (let data of response) {
      const type = ['spot', 'linear', 'inverse'][response.indexOf(data)]

      if (data.result.nextPageCursor) {
        console.error(
          `[${this.id}.formatProducts] ${type} instruments truncated at ${data.result.list.length} (more pages exist): pairs past this page won't connect`
        )
      }

      for (const product of data.result.list) {
        const symbol = `${product.symbol}${type === 'spot' ? '-SPOT' : ''}`

        products.push(symbol)
        types[symbol] = type
      }
    }

    return {
      products,
      types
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

    const isSpot = this.types[pair] === 'spot'
    const realPair = isSpot ? pair.replace(SPOT_PAIR_REGEX, '') : pair
    const topics = [
      `publicTrade.${realPair}`,
    ]

    if (!isSpot) {
      topics.push(`allLiquidation.${realPair}`)
    }

    api.send(
      JSON.stringify({
        'op': 'subscribe',
        args: topics
      })
    )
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

    const isSpot = this.types[pair] === 'spot'
    const realPair = isSpot ? pair.replace(SPOT_PAIR_REGEX, '') : pair
    const topics = [
      `publicTrade.${realPair}`,
    ]

    if (!isSpot) {
      topics.push(`allLiquidation.${realPair}`)
    }

    api.send(
      JSON.stringify({
        'op': 'unsubscribe',
        args: topics
      })
    )
  }

  formatTrade(trade, isSpot) {
    let size = +trade.v
    let pair = trade.s

    if (!isSpot && this.types[trade.s] === 'inverse') {
      size /= trade.p
    } else if (isSpot) {
      pair += '-SPOT'
    }

    return {
      exchange: this.id,
      pair,
      timestamp: +trade.T,
      price: +trade.p,
      size,
      side: trade.S === 'Buy' ? 'buy' : 'sell'
    }
  }

  formatLiquidation(liquidation) {
    let size = +liquidation.v

    if (this.types[liquidation.s] === 'inverse') {
      size /= liquidation.p
    }

    return {
      exchange: this.id,
      pair: liquidation.s,
      timestamp: +liquidation.T,
      size,
      price: +liquidation.p,
      side: liquidation.S === 'Buy' ? 'sell' : 'buy',
      liquidation: true
    }
  }

  onMessage(event, api) {
    const json = JSON.parse(event.data)

    if (!json.data || !json.topic) {
      return
    }

    if (TRADE_TOPIC_REGEX.test(json.topic)) {
      const isSpot = api.url === SPOT_WS

      return this.emitTrades(
        api.id,
        json.data.map(trade => this.formatTrade(trade, isSpot))
      )
    } else {
      return this.emitLiquidations(
        api.id,
        json.data.map(liquidation => this.formatLiquidation(liquidation))
      )
    }
  }

  async getMissingTrades(range, totalRecovered = 0) {
    const type = this.types[range.pair]
    const isSpot = type === 'spot'
    const limit = isSpot ? 60 : 1000
    const realPair = isSpot ? range.pair.replace(SPOT_PAIR_REGEX, '') : range.pair
    const endpoint = `${RECENT_TRADE_REST}?category=${this.types[range.pair]}&symbol=${realPair}&limit=${limit}`

    return axios
      .get(endpoint)
      .then(response => {
        if (response.data.result.list.length) {
          const trades = response.data.result.list
            .filter(trade => trade.time > range.from && trade.time <= range.to)
            .map(trade => this.formatTrade({
              T: trade.time,
              s: trade.symbol,
              p: trade.price,
              v: trade.size,
              S: trade.side,
            }, isSpot))

          if (trades.length) {
            this.emitTrades(null, trades)

            totalRecovered += trades.length
            range.to = trades[trades.length - 1].timestamp
          }

          const remainingMissingTime = range.to - range.from

          if (
            trades.length &&
            remainingMissingTime > 500
          ) {
            console.log(
              `[${this.id}.recoverMissingTrades] +${trades.length} ${
                range.pair
              } ... and should be more (${getHms(remainingMissingTime)} remaining)`
            )
          } else {
            console.log(
              `[${this.id}.recoverMissingTrades] +${trades.length} ${range.pair}`
            )
          }
        }

        return totalRecovered
      })
      .catch(err => this.handleMissingTradesError(err, range, totalRecovered))
  }

  onApiCreated(api) {
    this.startKeepAlive(api, { op: 'ping' }, 20000)
  }

  onApiRemoved(api) {
    this.stopKeepAlive(api)
  }
}

module.exports = Bybit
