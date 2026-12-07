const Exchange = require('../exchange')
const {
  readProducts,
  saveProducts,
  setHyperliquidSpotPairLabels
} = require('../services/catalog')
const axios = require('axios')

function buildSpotPairLabels(spotMeta) {
  const labels = {}

  if (!spotMeta?.tokens?.length || !spotMeta?.universe?.length) {
    return labels
  }

  for (const product of spotMeta.universe) {
    if (product.isDelisted) {
      continue
    }

    const base = spotMeta.tokens[product.tokens[0]]
    const quote = spotMeta.tokens[product.tokens[1]]

    if (base && quote) {
      labels[product.name] = `${base.name}/${quote.name}`
    }
  }

  return labels
}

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

  async getProducts(forceRefreshProducts = false) {
    let formatedProducts

    if (!forceRefreshProducts) {
      try {
        formatedProducts = await readProducts(this.id)
      } catch (error) {
        console.error(`[${this.id}/getProducts] failed to read products`, error)
      }
    }

    if (formatedProducts) {
      if (formatedProducts.spotPairLabels) {
        setHyperliquidSpotPairLabels(formatedProducts.spotPairLabels)
      }
    } else {
      try {
        console.log(`[${this.id}] fetching products via POST API`)

        const [perpResponse, spotResponse] = await Promise.all([
          axios.post(
            this.endpoints.PRODUCTS,
            { type: 'meta' },
            { headers: { 'Content-Type': 'application/json' } }
          ),
          axios.post(
            this.endpoints.PRODUCTS,
            { type: 'spotMeta' },
            { headers: { 'Content-Type': 'application/json' } }
          )
        ])

        formatedProducts = this.formatProducts([
          perpResponse.data,
          spotResponse.data
        ])

        if (formatedProducts?.spotPairLabels) {
          setHyperliquidSpotPairLabels(formatedProducts.spotPairLabels)
        }

        await saveProducts(this.id, formatedProducts)
        console.log(
          `[${this.id}] saved ${formatedProducts.products?.length || 0} products`
        )
      } catch (error) {
        console.error(
          `[${this.id}/getProducts] failed to fetch products`,
          error.message
        )
        throw error
      }
    }

    if (formatedProducts && formatedProducts.products) {
      this.products = formatedProducts.products
    }

    return this.products
  }

  formatProducts(responses) {
    const products = []
    const perpResponse = Array.isArray(responses) ? responses[0] : responses
    const spotResponse = Array.isArray(responses) ? responses[1] : null
    let spotPairLabels = {}

    if (perpResponse?.universe?.length) {
      for (const product of perpResponse.universe) {
        if (!product.isDelisted) {
          products.push(product.name)
        }
      }
    }

    if (spotResponse?.universe?.length) {
      spotPairLabels = buildSpotPairLabels(spotResponse)

      for (const product of spotResponse.universe) {
        if (!product.isDelisted) {
          products.push(product.name)
        }
      }
    }

    console.log(`[${this.id}] formatted ${products.length} products`)
    return { products, spotPairLabels }
  }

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

    if (json && json.channel === 'trades') {
      const pair = json.data.length && json.data[0].coin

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

  onApiCreated(api) {
    this.startKeepAlive(api, { method: 'ping' }, 20000)
  }

  onApiRemoved(api) {
    this.stopKeepAlive(api)
  }
}

module.exports = Hyperliquid
