const EventEmitter = require('events')
const WebSocket = require('websocket').w3cwebsocket
const config = require('./config')

const { ID, getHms, sleep, humanReadyState } = require('./helper')
const {
  readProducts,
  fetchProducts,
  saveProducts
} = require('./services/catalog')
const {
  connections,
  recovering,
  dumpConnections
} = require('./services/connections')

require('./typedef')

class Exchange extends EventEmitter {
  constructor() {
    super()

    /**
     * ping timers
     * @type {{[url: string]: number}}
     */
    this.keepAliveIntervals = {}

    /**
     * active websocket apis
     * @type {WebSocket[]}
     */
    this.apis = []

    /**
     * promises of ws. opens
     * @type {{[apiId: string]: {promise: Promise<void>, resolver: Function}}}
     */
    this.connecting = {}

    /**
     * promises of ws. closes
     * @type {{[apiId: string]: {promise: Promise<void>, resolver: Function}}}
     */
    this.disconnecting = {}

    /**
     * Operations timeout id by operationId
     * @type {{[operationId: string]: number]}}
     */
    this.scheduledOperations = {}

    /**
     * Operation timeout delay by operationId
     * @type {{[operationId: string]: number]}}
     */
    this.scheduledOperationsDelays = {}

    /**
     * Promises of api reconnection
     * @type {{[apiId: string]: WebSocket]}}
     */
    this.promisesOfApiReconnections = {}

    /**
     * @type {number}
     */
    this.failedConnections = 0

    /**
     * Max connections per apis
     * @type {number}
     */
    this.maxConnectionsPerApi = 50

    /**
     * Pending recovery ranges
     * @type {{pair: string, from: number, to: number}[]}
     */
    this.recoveryRanges = []
  }

  /**
   * Get exchange equivalent for a given pair
   * @param {string} pair
   */
  isMatching(pair) {
    if (!this.products || !this.products.length) {
      console.debug(
        `[${this.id}.isMatching] couldn't match ${pair}, exchange has no products`
      )
      return false
    }

    if (this.products.indexOf(pair) === -1) {
      console.debug(`[${this.id}.isMatching] couldn't match ${pair}`)

      const caseInsencitiveMatch = this.products.filter(
        exchangePair =>
          exchangePair.toLowerCase().replace(/[^a-z]/g, '') ===
          pair.toLowerCase().replace(/[^a-z]/g, '')
      )

      if (caseInsencitiveMatch.length) {
        console.debug(
          `\t did you write it correctly ? (found ${caseInsencitiveMatch.join(
            ', '
          )})`
        )
      }

      return false
    }

    return true
  }

  /**
   * Get exchange ws url
   */
  getUrl(pair) {
    if (typeof this.url === 'function') {
      return this.url(pair)
    }

    return Promise.resolve(this.url)
  }

  /**
   * Link exchange to a pair
   * @param {string} pair
   * @returns {Promise<WebSocket>}
   */
  async link(pair) {
    pair = pair.replace(/[^:]*:/, '')

    if (!this.isMatching(pair)) {
      throw new Error(
        `${pair} did NOT match with any existing symbol on ${this.id}`
      )
    }

    console.debug(`[${this.id}.link] connecting ${pair}`)

    const api = await this.resolveApi(pair)

    let promiseOfApiOpen

    if (api && this.connecting[api.id]) {
      // need to init new ws connection
      promiseOfApiOpen = this.connecting[api.id].promise
    } else {
      // api already opened
      promiseOfApiOpen = Promise.resolve(true)
    }

    try {
      if (!(await promiseOfApiOpen)) {
        return
      }
    } catch (error) {
      console.log(`[${this.id}.link] error before api opened`, error.message)
    }

    return new Promise(resolve => {
      let timeout

      const connectedEventHandler = connectedPair => {
        if (connectedPair === pair) {
          clearTimeout(timeout)
          this.off('connected', connectedEventHandler)

          resolve()
        }
      }

      this.on('connected', connectedEventHandler)

      timeout = setTimeout(() => {
        /*console.error(
          `[${this.id}/link] ${pair} connected event never fired`
        )*/
        connectedEventHandler(pair)
      }, 10000)
    })
  }

  async resolveApi(pair) {
    const url = await this.getUrl(pair)
    let api = this.getActiveApiByUrl(url)

    if (!api) {
      api = this.createWs(url, pair)
    } else {
      console.debug(
        `[${this.id}.resolveApi] use existing api (api is ${humanReadyState(
          api.readyState
        )})`
      )
    }

    if (api._pending.indexOf(pair) !== -1) {
      console.warn(
        `[${this.id}.resolveApi] ${pair}'s api is already connecting to ${pair}`
      )
      return
    }

    if (api._connected.indexOf(pair) !== -1) {
      console.warn(
        `[${this.id}.resolveApi] ${pair}'s api is already connected to ${pair}`
      )
      return
    }

    api._pending.push(pair)

    if (api.readyState === WebSocket.OPEN) {
      this.schedule(
        () => {
          this.subscribePendingPairs(api)
        },
        'subscribe-' + api.url,
        1000
      )
    }

    return api
  }

  createWs(url, _pair) {
    const api = new WebSocket(url)
    api.id = ID()

    console.log(
      `[${this.id}.createWs] initiate new ws connection ${url} (${api.id})`
    )

    api.binaryType = 'arraybuffer'

    api._connected = []
    api._pending = []

    this.apis.push(api)

    api._send = api.send
    api.send = data => {
      if (api.readyState !== WebSocket.OPEN) {
        console.debug(
          `[${this.id}.createWs] attempted to send data to an non-OPEN websocket api`,
          data
        )
        return
      }

      if (!/ping|pong/i.test(data)) {
        console.debug(
          `[${this.id}.createWs] sending ${data.substring(0, 64)}${
            data.length > 64 ? '...' : ''
          } to ${api.url}`
        )
      }

      api._send.apply(api, [data])
    }

    api.onmessage = event => {
      try {
        const wasBadData = !this.onMessage(event, api)

        if (
          wasBadData &&
          event.data &&
          /\b(unrecognized|failure|invalid|error|expired|cannot|exceeded|error|alert|bad|please|warning)\b/.test(
            event.data
          )
        ) {
          console.error(`[${this.id}] error message intercepted\n`, event.data)
        }
      } catch (error) {
        console.error(`[${this.id}] failed to parse ws message\n`, error.message)
      }
    }

    api.onopen = event => {
      this.onOpen(event, api)
    }

    api.onclose = event => {
      this.onClose(event, api)
    }

    api.onerror = event => {
      this.onError(event, api)

      if (event.target.readyState === WebSocket.CLOSING) {
        this.onClose(event, api)
      }
    }

    this.connecting[api.id] = {}

    this.connecting[api.id].promise = new Promise((resolve, reject) => {
      this.connecting[api.id].resolver = success => {
        if (success) {
          this.onApiCreated(api)
          resolve(api)
        } else {
          reject(
            new Error(
              'Failed to establish a websocket connection with exchange'
            )
          )
        }
      }
    })

    return api
  }

  async subscribePendingPairs(api) {
    console.debug(
      `[${this.id}.subscribePendingPairs] subscribe to ${
        api._pending.length
      } pairs of api ${api.url} (${api._pending.join(', ')})`
    )

    const pairsToConnect = api._pending.slice()

    for (const pair of pairsToConnect) {
      try {
        await this.subscribe(api, pair)
      } catch (error) {
        console.error(
          `[${this.id} failed to subscribe pair ${pair}: \n`,
          error.message
        )
      }
    }
  }

  /**
   * Unlink a pair
   * @param {string} pair
   * @param {boolean} skipSending skip sending unsusbribe message
   * @returns {Promise<void>}
   */
  async unlink(pair, skipSending = false) {
    pair = pair.replace(/[^:]*:/, '')

    const api = this.getActiveApiByPair(pair)

    if (!api) {
      return
    }

    if (
      api._connected.indexOf(pair) === -1 &&
      api._pending.indexOf(pair) === -1
    ) {
      return
    }

    console.debug(
      `[${this.id}.unlink] disconnecting ${pair} ${
        skipSending ? '(skip sending)' : ''
      }`
    )

    await this.unsubscribe(api, pair, skipSending)

    if (!api._connected.length) {
      console.debug(
        `[${this.id}.unlink] ${pair}'s api is now empty (trigger close api)`
      )
      return this.removeWs(api)
    } else {
      return
    }
  }

  /**
   * Get active websocket api by pair
   * @param {string} pair
   * @returns {WebSocket}
   */
  getActiveApiByPair(pair) {
    for (let i = 0; i < this.apis.length; i++) {
      if (
        this.apis[i]._connected.indexOf(pair) !== -1 ||
        this.apis[i]._pending.indexOf(pair) !== -1
      ) {
        return this.apis[i]
      }
    }
  }

  /**
   * Get active websocket api by url
   * @param {string} url
   * @returns {WebSocket}
   */
  getActiveApiByUrl(url) {
    for (let i = 0; i < this.apis.length; i++) {
      if (
        this.apis[i].readyState < 2 &&
        this.apis[i].url === url &&
        (!this.maxConnectionsPerApi ||
          this.apis[i]._connected.length + this.apis[i]._pending.length <
            this.maxConnectionsPerApi)
      ) {
        return this.apis[i]
      }
    }
  }

  /**
   * Close websocket api
   * @param {WebSocket} api
   * @returns {Promise<void>}
   */
  removeWs(api) {
    let promiseOfClose

    if (api.readyState !== WebSocket.CLOSED) {
      if (api._connected.length) {
        throw new Error('cannot unbind api that still has pairs linked to it')
      }

      console.debug(`[${this.id}.removeWs] close api ${api.id}`)

      this.disconnecting[api.id] = {}

      this.disconnecting[api.id].promise = new Promise((resolve, reject) => {
        this.disconnecting[api.id].resolver = success =>
          success ? resolve() : reject()

        if (api.readyState < WebSocket.CLOSING) {
          api.close()
        }
      })

      promiseOfClose = this.disconnecting[api.id].promise

      setTimeout(() => {
        // do NOT wait for exchange to close it
        this.onClose(
          {
            code: 'none',
            reason: 'forced close'
          },
          api
        )
      })
    } else {
      promiseOfClose = Promise.resolve()
    }

    return promiseOfClose.then(() => {
      console.log(`[${this.id}] remove api ${api.url}`)
      this.onApiRemoved(api)
      this.apis.splice(this.apis.indexOf(api), 1)
    })
  }

  /**
   * Reconnect api
   * @param {WebSocket} api
   * @param {String?} reason
   */
  async reconnectApi(api, reason) {
    if (this.promisesOfApiReconnections[api.id]) {
      return this.promisesOfApiReconnections[api.id]
    }

    api.onmessage = null

    console.debug(
      `[${this.id}.reconnectApi] reconnect api ${api.id}${
        reason ? ' reason: ' + reason : ''
      } (url: ${api.url}, _connected: ${api._connected.join(
        ', '
      )}, _pending: ${api._pending.join(', ')})`
    )

    const pairsToReconnect = [...api._pending, ...api._connected]

    const affectedConnections = {}

    for (const pair of pairsToReconnect) {
      const key = this.id + ':' + pair
      const connection = connections[key]

      if (connection) {
        affectedConnections[key] = connection
      }
    }

    dumpConnections(affectedConnections)

    this.promisesOfApiReconnections[api.id] = this.reconnectPairs(
      pairsToReconnect
    ).then(() => {
      console.log(
        `[${this.id}.reconnectApi] done reconnecting api (was ${api.id}${
          reason ? ' because of ' + reason : ''
        })`
      )
      delete this.promisesOfApiReconnections[api.id]
    })

    return this.promisesOfApiReconnections[api.id]
  }

  registerRangeForRecovery(range) {
    console.log(
      `[${this.id}.registerRangeForRecovery] register range (${range.pair}: ${new Date(+range.from).toISOString()}, ${new Date(+range.to).toISOString()}, ${getHms(range.from - range.to)}, ${range.missEstimate} estimated miss)`
    )

    this.recoveryRanges.push(range)

    if (!recovering[this.id]) {
      this.recoverNextRange()
    }
  }

  /**
   * Register a range for async recovery
   * @param {Connection} connection to recover
   */
  recoverSinceLastTrade(connection) {
    if (!connection.timestamp) {
      return
    }

    if (connection.lastConnectionMissEstimate < 10) {
      // too much chance to be zero recovery so we skip to avoid being 429'd because of those
      return
    }

    const now = Date.now()

    const range = {
      pair: connection.pair,
      from: connection.timestamp,
      to: now,
      missEstimate: connection.lastConnectionMissEstimate
    }

    this.registerRangeForRecovery(range)
  }

  async recoverNextRange(sequencial) {
    if (!this.recoveryRanges.length || (recovering[this.id] && !sequencial)) {
      if (!this.recoveryRanges.length) {
        console.log(`[${this.id}] no more range to recover`)
        if (sequencial) {
          console.log(
            `[${this.id}] recoverNextRange was called sequentially yet no recoveryRanges are left to recover (impossible case)`
          )
          delete recovering[this.id]
        }
      }
      return
    }

    recovering[this.id] = true

    // space requests out (also covers the first range after the queue went idle)
    // and honor any rate limit backoff
    await this.waitForNextRecoveryRequest()

    const range = this.recoveryRanges.shift()

    if (typeof range.originalFrom === 'undefined') {
      // remember the range as first registered, so requeued ranges keep track of the whole span
      range.originalFrom = range.from
      range.originalTo = range.to
    }

    const originalRange = {
      from: range.originalFrom,
      to: range.originalTo
    }
    const missingTime = originalRange.to - originalRange.from

    console.log(
      `[${this.id}.recoverTrades] get missing trades for ${
        range.pair
      } (expecting ${range.missEstimate} on a ${getHms(
        missingTime
      )} blackout going from ${new Date(range.from)
        .toISOString()
        .split('T')
        .pop()} to ${new Date(range.to).toISOString().split('T').pop()}${
        range.rateLimitRetries
          ? `, retry #${range.rateLimitRetries} after rate limit`
          : ''
      })`
    )

    try {
      // include trades recovered before a rate limit interrupted this range
      const recoveredCount =
        ((await this.getMissingTrades(range)) || 0) +
        (range.recoveredBeforeRateLimit || 0)

      this.nextRecoveryRequestAt = Date.now() + this.getRecoveryRequestDelay()

      if (recoveredCount) {
        console.info(
          `[${this.id}.recoverTrades] recovered ${recoveredCount} (expected ${
            range.missEstimate
          }) trades on ${this.id}:${range.pair} (${getHms(
            missingTime - (range.to - range.from)
          )} recovered out of ${getHms(missingTime)} | ${getHms(
            range.to - range.from
          )} remaining)`
        )
      } else {
        console.info(
          `[${this.id}.recoverTrades] 0 trade recovered on ${
            range.pair
          } (expected ${range.missEstimate} for ${getHms(
            missingTime
          )} blackout)`
        )
      }

      // shrink overlapping ranges
      for (let i = 0; i < this.recoveryRanges.length; i++) {
        const nextRange = this.recoveryRanges[i]

        if (nextRange.pair === range.pair) {
          // range might have been created while this one was recovering
          // ensure no dupes
          nextRange.from = Math.max(nextRange.from, originalRange.to)
          nextRange.to = Math.max(nextRange.to, originalRange.to)

          if (nextRange.from > nextRange.to) {
            console.log(
              `[${this.id}.registerRangeForRecovery] splice range (${nextRange.pair}, #${i})`
            )
            this.recoveryRanges.splice(i--, 1)
            continue
          } else {
            console.log(
              `[${this.id}.registerRangeForRecovery] shrinked range (${nextRange.pair}, #${i}: ${new Date(+nextRange.from).toISOString()}, ${new Date(+nextRange.to).toISOString()})`
            )
          }
        }
      }
    } catch (error) {
      if (this.isRateLimitError(error)) {
        this.onRecoveryRateLimited(range, error)
      } else {
        this.nextRecoveryRequestAt =
          Date.now() + this.getRecoveryRequestDelay()

        console.error(
          `[${this.id}.recoverTrades] something went wrong while recovering ${range.pair}'s missing trades`,
          error.message
        )
      }
    }

    if (!this.recoveryRanges.length) {
      console.log(`[${this.id}] no more range to recover`)

      delete recovering[this.id]
    } else {
      return this.recoverNextRange(true)
    }
  }

  /**
   * Back off after a rate limit and put the unfinished range back at the front of the queue
   * (range.from / range.to were already moved by getMissingTrades, so progress is kept)
   * @param {{pair: string, from: number, to: number, rateLimitRetries?: number}} range
   * @param {Error} error
   */
  onRecoveryRateLimited(range, error) {
    range.rateLimitRetries = (range.rateLimitRetries || 0) + 1
    range.recoveredBeforeRateLimit =
      (range.recoveredBeforeRateLimit || 0) + (error.totalRecovered || 0)

    const backoff = this.getRateLimitBackoff(error, range.rateLimitRetries)
    const status = error.response ? error.response.status : 'n/a'
    const progress = error.totalRecovered
      ? ` after recovering ${error.totalRecovered} trades`
      : ''

    this.nextRecoveryRequestAt = Math.max(
      this.nextRecoveryRequestAt || 0,
      Date.now() + backoff
    )

    if (range.rateLimitRetries > config.recoveryMaxRetries) {
      console.error(
        `[${this.id}.recoverTrades] rate limited (HTTP ${status}) on ${
          range.pair
        }${progress}, giving up on this range after ${
          range.rateLimitRetries - 1
        } retries (${getHms(range.to - range.from)} left unrecovered from ${new Date(
          range.from
        ).toISOString()}). Pausing ${this.id} recovery for ${getHms(backoff)}`
      )
      return
    }

    console.warn(
      `[${this.id}.recoverTrades] rate limited (HTTP ${status}) on ${
        range.pair
      }${progress}: ${error.message}. Pausing ${this.id} recovery for ${getHms(
        backoff
      )} then retrying (${range.rateLimitRetries}/${
        config.recoveryMaxRetries
      }, ${getHms(range.to - range.from)} remaining)`
    )

    this.recoveryRanges.unshift(range)
  }

  /**
   * Reconnect pairs
   * @param {string[]} pairs (local)
   * @returns {Promise<any>}
   */
  async reconnectPairs(pairs) {
    const pairsToReconnect = pairs.slice(0, pairs.length)

    console.info(
      `[${this.id}.reconnectPairs] reconnect pairs ${pairsToReconnect.join(
        ','
      )}`
    )

    console.debug(
      `[${this.id}.reconnectPairs] unlinking ${pairsToReconnect.length} pairs`
    )

    for (let pair of pairsToReconnect) {
      await this.unlink(this.id + ':' + pair, true)
    }

    const promisesOfSubscriptions = []

    console.debug(
      `[${this.id}.reconnectPairs] linking ${pairsToReconnect.length} pairs`
    )

    for (let pair of pairsToReconnect) {
      promisesOfSubscriptions.push(this.link(this.id + ':' + pair))
    }

    console.info(
      `[${this.id}.reconnectPairs] reconnect pairs ${pairsToReconnect.join(
        ','
      )}`
    )

    return Promise.all(promisesOfSubscriptions)
  }

  /**
   * Ensure product are fetched then connect to given pairs
   * @returns {Promise<any>}
   */
  async getProductsAndConnect(pairs, forceRefreshProducts = false) {
    try {
      await this.getProducts(forceRefreshProducts)
    } catch (_error) {
      this.scheduledOperationsDelays.getProducts = this.schedule(
        () => {
          this.getProductsAndConnect(pairs, forceRefreshProducts)
        },
        'getProducts',
        4000,
        1.5,
        1000 * 60 * 3
      )

      return
    }

    for (let pair of pairs) {
      try {
        this.link(pair)
      } catch (error) {
        console.error(error.message)
        // pair mismatch
      }
    }
  }

  /**
   * Get exchange products
   * @returns {Promise<void>}
   */
  async getProducts(forceRefreshProducts = false) {
    let formatedProducts

    if (!forceRefreshProducts) {
      try {
        formatedProducts = await readProducts(this.id)
      } catch (error) {
        console.error(`[${this.id}/getProducts] failed to read products`, error)
      }
    }

    if (!formatedProducts) {
      try {
        const rawProducts = await fetchProducts(this.id, this.endpoints)

        if (this.scheduledOperationsDelays.getProducts) {
          delete this.scheduledOperationsDelays.getProducts
        }

        if (rawProducts) {
          formatedProducts = this.formatProducts(rawProducts) || []

          await saveProducts(this.id, formatedProducts)
        }
      } catch (error) {
        console.error(
          `[${this.id}/getProducts] failed to fetch products`,
          error.message
        )

        throw error
      }
    }

    if (formatedProducts) {
      if (
        typeof formatedProducts === 'object' &&
        Object.prototype.hasOwnProperty.call(formatedProducts, 'products')
      ) {
        for (let key in formatedProducts) {
          this[key] = formatedProducts[key]
        }
      } else {
        this.products = formatedProducts
      }
    } else {
      console.error(
        `[${this.id}/getProducts] no stored products / no defined api endpoint`
      )

      this.products = null
    }
  }

  /**
   * Fire when a new websocket connection is created
   * @param {WebSocket} api WebSocket instance
   */
  onApiCreated(_api) {
    // should be overrided by exchange class
  }

  /**
   * Fire when a new websocket connection has been removed
   * @param {WebSocket} api WebSocket instance
   */
  onApiRemoved(_api) {
    // should be overrided by exchange class
  }

  /**
   * Fire when a new websocket connection received something
   * @param {Event} event
   * @param {WebSocket} api WebSocket instance
   */
  onMessage(_event, _api) {
    // should be overrided by exchange class
  }

  /**
   * Fire when a new websocket connection opened
   * @param {Event} event
   * @param {string[]} pairs pairs attached to ws at opening
   */
  async onOpen(event, api) {
    const pairs = [...api._pending, ...api._connected]

    console.debug(
      `[${this.id}.onOpen] opened api ${api.id} (${pairs.join(', ')})`
    )

    this.failedConnections = 0

    if (this.connecting[api.id]) {
      this.connecting[api.id].resolver(true)
      delete this.connecting[api.id]

      await sleep(50)
    }

    this.subscribePendingPairs(api)

    this.emit('open', api.id, pairs)
  }

  /**
   * Fire when a new websocket connection reported an error
   * @param {Event} event
   * @param {string[]} pairs
   */
  onError(event, api) {
    const pairs = [...api._pending, ...api._connected]

    console.error(
      `[${this.id}.onError] ${pairs.join(',')}'s api errored`,
      event.message
    )
  }

  /**
   * Fire when a new websocket connection closed
   * @param {Event} event
   * @param {string[]} pairs
   */
  async onClose(event, api) {
    if (api._closeWasHandled) {
      // prevent double handling
      return
    }

    api._closeWasHandled = true

    if (this.connecting[api.id]) {
      this.failedConnections++
      const delay = 1000 * this.failedConnections
      console.debug(
        `[${this.id}] api refused connection, sleeping ${
          delay / 1000
        }s before trying again`
      )
      await sleep(delay)
      this.connecting[api.id].resolver(false)
      delete this.connecting[api.id]
    }

    if (this.disconnecting[api.id]) {
      this.disconnecting[api.id].resolver(true)
      delete this.disconnecting[api.id]
    }

    const pairs = [...api._pending, ...api._connected]

    console.log(`[${this.id}] ${pairs.join(',')}'s api closed`)

    this.emit('close', api.id, pairs, event)
  }

  /**
   *
   * @param {any} data products from HTTP response
   */
  formatProducts(data) {
    // should be overrided by exchange class

    return data
  }

  /**
   * Sub
   * @param {WebSocket} api
   * @param {string} pair
   */
  async subscribe(api, pair) {
    if (!this.markPairAsConnected(api, pair)) {
      // pair is already attached
      return false
    }

    this.emit('connected', pair, api.id, api._connected.length)

    return true
  }

  /**
   * Unsubscribe
   * @param {WebSocket} api
   * @param {string} pair
   * @param {boolean} skipSending skip sending unsusbribe message
   * @returns {boolean}
   */
  async unsubscribe(api, pair, skipSending) {
    if (!this.markPairAsDisconnected(api, pair)) {
      // pair is already detached
      return false
    }

    this.emit('disconnected', pair, api.id, api._connected.length)

    return !skipSending && api.readyState === WebSocket.OPEN
  }

  /**
   * Emit trade to server
   * @param {string} source api id
   * @param {Trade[]} trades
   */
  emitTrades(source, trades) {
    if (!trades || !trades.length) {
      return null
    }

    this.emit('trades', trades, source)

    return true
  }

  /**
   * Emit liquidations to server
   * @param {string} source api id
   * @param {Trade[]} trades
   */
  emitLiquidations(source, trades) {
    if (!trades || !trades.length) {
      return null
    }

    this.emit('liquidations', trades, source)

    return true
  }

  startKeepAlive(api, payload = { event: 'ping' }, every = 30000) {
    if (this.keepAliveIntervals[api.id]) {
      this.stopKeepAlive(api.id)
    }

    console.debug(`[${this.id}] setup keepalive for ws ${api.url} (${api.id})`)

    this.keepAliveIntervals[api.id] = setInterval(() => {
      if (api.readyState === WebSocket.OPEN) {
        const message = typeof payload === 'function'
          ? JSON.stringify(payload())
          : typeof payload === 'string'
            ? payload
            : JSON.stringify(payload)

        api.send(
          message
        )
      }
    }, every)
  }

  stopKeepAlive(api) {
    if (!this.keepAliveIntervals[api.id]) {
      return
    }

    console.debug(`[${this.id}] stop keepalive for ws ${api.url} (${api.id})`)

    clearInterval(this.keepAliveIntervals[api.id])
    delete this.keepAliveIntervals[api.id]
  }

  schedule(
    operationFunction,
    operationId,
    minDelay,
    delayMultiplier,
    maxDelay,
    currentDelay
  ) {
    if (this.scheduledOperations[operationId]) {
      clearTimeout(this.scheduledOperations[operationId])
    }

    if (typeof currentDelay === 'undefined') {
      currentDelay = this.scheduledOperationsDelays[operationId]
    }

    currentDelay = Math.max(minDelay, currentDelay || 0)

    this.scheduledOperations[operationId] = setTimeout(() => {
      delete this.scheduledOperations[operationId]

      operationFunction()
    }, currentDelay)

    currentDelay *= delayMultiplier || 1

    if (typeof maxDelay === 'number' && minDelay > 0) {
      currentDelay = Math.min(maxDelay, currentDelay)
    }

    return currentDelay
  }

  markPairAsConnected(api, pair) {
    const pendingIndex = api._pending.indexOf(pair)

    if (pendingIndex !== -1) {
      api._pending.splice(pendingIndex, 1)
    } else {
      console.warn(
        `[${this.id}.markPairAsConnected] ${pair} appears to be NOT connecting anymore (prevent undesired subscription)`
      )
      return false
    }

    const connectedIndex = api._connected.indexOf(pair)

    if (connectedIndex !== -1) {
      return false
    }

    api._connected.push(pair)

    return true
  }

  markPairAsDisconnected(api, pair) {
    const pendingIndex = api._pending.indexOf(pair)

    if (pendingIndex !== -1) {
      // this shouldn't happen most of the time
      // but unlink(pair) can be called before during a ws.open which is the case we handle here

      console.debug(
        `[${this.id}.markPairAsDisconnected] ${pair} was NOT yet connected to api (prevent unsubscription of non connected pair)`
      )

      api._pending.splice(pendingIndex, 1)

      return false
    }

    const connectedIndex = api._connected.indexOf(pair)

    if (connectedIndex === -1) {
      console.debug(
        `[${this.id}.markPairAsDisconnected] ${pair} was NOT found in in the _connected list (prevent double unsubscription)`
      )
      return false
    }

    api._connected.splice(connectedIndex, 1)

    console.debug(
      `[${this.id}.markPairAsDisconnected] ${pair} removed from _connected list`
    )

    return true
  }

  /**
   * Delay between 2 recovery requests to this exchange, for this process
   * @returns {number} ms
   */
  getRecoveryRequestDelay() {
    const overrides = config.recoveryRequestDelays || {}
    let delay = overrides[this.id]

    if (typeof delay !== 'number') {
      delay =
        typeof this.recoveryRequestDelay === 'number'
          ? this.recoveryRequestDelay
          : config.recoveryRequestDelay
    }

    return (
      Math.max(0, delay || 0) * Math.max(1, config.recoveryProcessesPerIp || 1)
    )
  }

  /**
   * Wait between requests to prevent 429 HTTP errors, with optional backoff
   * @param {number} multiplier Multiplier for retry backoff (default: 1)
   * @returns {Promise<void>}
   */
  waitBeforeContinueRecovery(multiplier = 1) {
    const delay = this.getRecoveryRequestDelay() * multiplier
    if (!delay) {
      return Promise.resolve()
    }

    return sleep(delay)
  }

  /**
   * Wait until the next recovery request is allowed (request delay or rate limit backoff)
   * @returns {Promise<void>}
   */
  waitForNextRecoveryRequest() {
    const wait = (this.nextRecoveryRequestAt || 0) - Date.now()

    if (wait <= 0) {
      return Promise.resolve()
    }

    return sleep(wait)
  }

  /**
   * Is the error a sign we are hitting the exchange's rate limit
   * (HTTP 429/418, or a rate limit error in the body for exchanges answering 200/403)
   * Override in exchange for specific cases
   * @param {Error} error
   * @returns {boolean}
   */
  isRateLimitError(error) {
    if (!error) {
      return false
    }

    if (error.rateLimited) {
      return true
    }

    const response = error.response

    if (response && (response.status === 429 || response.status === 418)) {
      return true
    }

    let body = ''

    if (response && typeof response.data !== 'undefined') {
      try {
        body =
          typeof response.data === 'string'
            ? response.data
            : JSON.stringify(response.data)
      } catch (_err) {
        // ignore
      }
    }

    return /ERR_RATE_LIMIT|ratelimit|rate limit|too many (requests|visits)|too frequent|apiLimitExceeded|EService: ?Throttled|"code":"50011"/i.test(
      `${error.message || ''} ${body.slice(0, 1000)}`
    )
  }

  /**
   * Retry-After header in ms (0 if absent)
   * @param {Error} error
   * @returns {number}
   */
  getRetryAfter(error) {
    const headers = error && error.response && error.response.headers

    if (!headers) {
      return 0
    }

    const value =
      typeof headers.get === 'function'
        ? headers.get('retry-after')
        : headers['retry-after'] || headers['Retry-After']

    if (value === null || typeof value === 'undefined' || value === '') {
      return 0
    }

    if (!isNaN(+value)) {
      return Math.max(0, +value * 1000)
    }

    const date = Date.parse(value)

    if (!isNaN(date)) {
      return Math.max(0, date - Date.now())
    }

    return 0
  }

  /**
   * How long to pause recovery after a rate limit
   * max(Retry-After, minimum backoff doubled on each attempt), never less than the minimum
   * @param {Error} error
   * @param {number} attempt 1 for the first rate limit of a range
   * @returns {number} ms
   */
  getRateLimitBackoff(error, attempt = 1) {
    const minimum = Math.max(
      config.recoveryRateLimitBackoff || 0,
      this.recoveryRateLimitBackoff || 0
    )
    const exponential = Math.min(
      minimum * Math.pow(2, Math.max(0, attempt - 1)),
      Math.max(minimum, 1000 * 60 * 30)
    )

    // small jitter so collectors sharing the IP don't resume in lockstep
    return (
      Math.max(this.getRetryAfter(error), exponential) +
      Math.round(Math.random() * 0.1 * minimum)
    )
  }

  /**
   * For getMissingTrades' catch: rate limit errors are rethrown (with the number of trades recovered
   * so far) so recoverNextRange can back off and requeue the range, other errors are logged
   * and the range ends there.
   * @param {Error} error
   * @param {{pair: string}} range
   * @param {number} totalRecovered
   * @returns {number} totalRecovered
   */
  handleMissingTradesError(error, range, totalRecovered = 0) {
    if (this.isRateLimitError(error)) {
      if (typeof error.totalRecovered === 'undefined') {
        // set by the deepest (last) page only, outer pages see the same error again
        error.totalRecovered = totalRecovered
      }

      throw error
    }

    console.error(
      `[${this.id}] failed to get missing trades on ${range.pair}`,
      error.message
    )

    return totalRecovered
  }
}

module.exports = Exchange
