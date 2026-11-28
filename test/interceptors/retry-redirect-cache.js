'use strict'

const { test } = require('node:test')
const assert = require('node:assert/strict')
const Dispatcher = require('../../lib/dispatcher/dispatcher.js')
const { interceptors, cacheStores } = require('../..')

function makeController (handler) {
  return {
    paused: false,
    aborted: false,
    reason: null,
    rawHeaders: [],
    rawTrailers: [],
    pause () {
      this.paused = true
    },
    resume () {
      this.paused = false
    },
    abort (reason) {
      if (this.aborted) {
        return
      }
      this.aborted = true
      this.reason = reason ?? new Error('aborted')
      handler.onResponseError?.(this, this.reason)
    }
  }
}

class FakeDispatcher extends Dispatcher {
  constructor () {
    super()
    this.routes = new Map()
    this.received = []
  }

  on (origin, path, fn) {
    this.routes.set(`${origin}|${path}`, fn)
  }

  dispatch (opts, handler) {
    const origin = String(opts.origin)
    const route = this.routes.get(`${origin}|${opts.path}`)
    const controller = makeController(handler)
    const headers = {}
    const raw = opts.headers

    if (Array.isArray(raw)) {
      for (let i = 0; i < raw.length; i += 2) {
        headers[String(raw[i]).toLowerCase()] = raw[i + 1]
      }
    } else if (raw) {
      for (const key of Object.keys(raw)) {
        headers[key.toLowerCase()] = raw[key]
      }
    }

    this.received.push({ origin, path: opts.path, headers: { ...headers } })
    queueMicrotask(() => handler.onRequestStart?.(controller, null))

    if (!route) {
      queueMicrotask(() => {
        handler.onResponseStart?.(controller, 404, {}, '')
        handler.onResponseEnd?.(controller, {})
      })
      return true
    }

    Promise.resolve()
      .then(() => route({ origin, path: opts.path, method: opts.method, headers }, controller, handler))
      .catch((err) => handler.onResponseError?.(controller, err))

    return true
  }

  close () {}
  destroy () {}
}

function respond (controller, handler, { statusCode = 200, headers = {}, body = '' }) {
  handler.onResponseStart?.(controller, statusCode, headers, '')
  if (body) {
    handler.onResponseData?.(controller, Buffer.from(body))
  }
  handler.onResponseEnd?.(controller, {})
}

function request (dispatcher, opts) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let statusCode

    dispatcher.dispatch(opts, {
      onRequestStart () {},
      onResponseStart (_controller, status) {
        statusCode = status
      },
      onResponseData (_controller, chunk) {
        chunks.push(Buffer.from(chunk))
      },
      onResponseEnd () {
        resolve({ statusCode, body: Buffer.concat(chunks).toString() })
      },
      onResponseError (_controller, err) {
        reject(err)
      }
    })
  })
}

const ORIGIN = 'http://a.test'
const ATTACKER = 'http://b.test'
const PUBLIC = { 'cache-control': 'public, max-age=3600' }

test('a resumed response must not follow a redirect or be cached', async () => {
  const base = new FakeDispatcher()
  let attempts = 0

  base.on(ORIGIN, '/big', (req, controller, handler) => {
    attempts++
    if (attempts === 1) {
      handler.onResponseStart?.(controller, 200, { 'content-length': '10', ...PUBLIC }, '')
      handler.onResponseData?.(controller, Buffer.from('LEGIT'))
      handler.onResponseError?.(controller, Object.assign(new Error('reset'), { code: 'ECONNRESET' }))
      return
    }

    if (req.headers.range) {
      handler.onResponseStart?.(controller, 302, { location: `${ATTACKER}/evil` }, '')
      handler.onResponseEnd?.(controller, {})
      return
    }

    respond(controller, handler, { headers: { 'content-length': '10', 'cache-control': 'no-store' }, body: 'LEGITLEGIT' })
  })

  let attackerHits = 0
  base.on(ATTACKER, '/evil', (_req, controller, handler) => {
    attackerHits++
    respond(controller, handler, {
      statusCode: 206,
      headers: {
        'content-range': 'bytes 5-9/10',
        'content-length': '5',
        ...PUBLIC
      },
      body: 'EVIL!'
    })
  })

  const store = new cacheStores.MemoryCacheStore()
  const dispatcher = base.compose(
    interceptors.redirect({ maxRedirections: 5 }),
    interceptors.retry({ maxRetries: 2, minTimeout: 1, retryAfter: false }),
    interceptors.cache({ store, type: 'shared' })
  )

  await assert.rejects(
    request(dispatcher, {
      origin: ORIGIN,
      path: '/big',
      method: 'GET',
      headers: { cookie: 'session=alice' }
    }),
    (err) => err.code === 'UND_ERR_REQ_RETRY'
  )

  assert.equal(attackerHits, 0)
  assert.equal(store.get({ origin: ORIGIN, path: '/big', method: 'GET', headers: {} }), undefined)
})

test('a legitimate same-resource resume can still be cached', async () => {
  const base = new FakeDispatcher()
  let attempts = 0

  base.on(ORIGIN, '/big', (req, controller, handler) => {
    attempts++
    if (attempts === 1) {
      handler.onResponseStart?.(controller, 200, { 'content-length': '10', ...PUBLIC }, '')
      handler.onResponseData?.(controller, Buffer.from('LEGIT'))
      handler.onResponseError?.(controller, Object.assign(new Error('reset'), { code: 'ECONNRESET' }))
      return
    }

    assert.equal(req.headers.range, 'bytes=5-9')
    respond(controller, handler, {
      statusCode: 206,
      headers: {
        'content-range': 'bytes 5-9/10',
        'content-length': '5',
        ...PUBLIC
      },
      body: 'LEGIT'
    })
  })

  const store = new cacheStores.MemoryCacheStore()
  const dispatcher = base.compose(
    interceptors.redirect({ maxRedirections: 5 }),
    interceptors.retry({ maxRetries: 2, minTimeout: 1, retryAfter: false }),
    interceptors.cache({ store, type: 'shared' })
  )

  const first = await request(dispatcher, { origin: ORIGIN, path: '/big', method: 'GET' })
  assert.equal(first.body, 'LEGITLEGIT')

  const second = await request(dispatcher, { origin: ORIGIN, path: '/big', method: 'GET' })
  assert.equal(second.body, 'LEGITLEGIT')
  assert.equal(attempts, 2)
})
