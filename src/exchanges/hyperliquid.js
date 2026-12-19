const Exchange = require('../exchange')
const { readProducts, saveProducts } = require('../services/catalog')
const axios = require('axios')

// HIP-3 builder-deployed perp dexes to list alongside native perps
// their coins are namespaced by dex (xyz:NVDA)
const HIP3_DEXES = ['xyz']

class Hyperliquid extends Exchange {
  constructor() {
    super()
    this.id = 'HYPERLIQUID'

    this.endpoints = {
      PRODUCTS: 'https://api.hyperliquid.xyz/info'
    }
  }

  async getUrl() {
    return 'wss://api.hyperliquid.xyz/ws'
  }

  // Custom getProducts implementation for POST API
  async getProducts(forceRefreshProducts = false) {
    let formatedProducts

    // Load from cache if not forcing refresh
    if (!forceRefreshProducts) {
      try {
        formatedProducts = await readProducts(this.id)
      } catch (error) {
        console.error(`[${this.id}/getProducts] failed to read products`, error)
      }

      if (
        formatedProducts &&
        (!formatedProducts.dexes ||
          formatedProducts.dexes.join() !== HIP3_DEXES.join())
      ) {
        // cached with another set of dexes
        formatedProducts = null
      }
    }

    // Fetch new products if no cache available
    if (!formatedProducts) {
      try {
        console.log(`[${this.id}] fetching products via POST API`)

        const responses = []

        for (const dex of [null, ...HIP3_DEXES]) {
          const response = await axios.post(
            this.endpoints.PRODUCTS,
            dex ? { type: 'meta', dex } : { type: 'meta' },
            {
              headers: { 'Content-Type': 'application/json' }
            }
          )

          responses.push(response.data)
        }

        formatedProducts = this.formatProducts(responses) || []

        // Save to cache
        await saveProducts(this.id, formatedProducts)
        console.log(
          `[${this.id}] saved ${
            formatedProducts.products?.length || 0
          } products`
        )
      } catch (error) {
        console.error(
          `[${this.id}/getProducts] failed to fetch products`,
          error.message
        )
        throw error
      }
    }

    // Set products to instance
    if (formatedProducts && formatedProducts.products) {
      this.products = formatedProducts.products
    }

    return this.products
  }

  formatProducts(responses) {
    const products = []

    for (const meta of responses) {
      if (meta && meta.universe) {
        for (const product of meta.universe) {
          products.push(product.name)
        }
      }
    }

    console.log(`[${this.id}] formatted ${products.length} products`)
    return { products, dexes: HIP3_DEXES }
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

    if (!api.ignoreWelcomeMessage) {
      api.ignoreWelcomeMessage = {}
    }

    // the first trades message after subscribing replays the 30 latest trades
    api.ignoreWelcomeMessage[pair] = true

    api.send(
      JSON.stringify({
        method: 'subscribe',
        subscription: {
          type: 'trades',
          coin: pair
        }
      })
    )

    return true
  }

  /**
   * Sub
   * @param {WebSocket} api
   * @param {string} pair
   */
  async unsubscribe(api, pair) {
    if (api.ignoreWelcomeMessage) {
      delete api.ignoreWelcomeMessage[pair]
    }

    if (!(await super.unsubscribe.apply(this, arguments))) {
      return
    }

    api.send(
      JSON.stringify({
        method: 'unsubscribe',
        subscription: {
          type: 'trades',
          coin: pair
        }
      })
    )

    return true
  }

  onMessage(event, api) {
    const json = JSON.parse(event.data)

    if (json && json.channel === 'trades' && json.data.length) {
      const pair = json.data[0].coin

      if (api.ignoreWelcomeMessage && api.ignoreWelcomeMessage[pair]) {
        delete api.ignoreWelcomeMessage[pair]
        return
      }

      return this.emitTrades(
        api.id,
        json.data.map(trade => this.formatTrade(trade))
      )
    }
  }

  formatTrade(trade) {
    return {
      exchange: this.id,
      pair: trade.coin,
      timestamp: +new Date(trade.time),
      price: +trade.px,
      size: +trade.sz,
      side: trade.side === 'B' ? 'buy' : 'sell'
    }
  }
}

module.exports = Hyperliquid
