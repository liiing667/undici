'use strict'

const { tspl } = require('@matteo.collina/tspl')
const { test } = require('node:test')
const { errors } = require('..')
const Request = require('../lib/core/request')

// Every ASCII control character that is not HTAB (0x09). The request line
// and each header field are serialized verbatim onto the wire, so allowing
// any of these would let a caller split the message or inject fields. DEL
// (0x7f) is included: although it sits after the SP-~ printable range, it is
// still an ASCII control character.
const controlChars = []
for (let code = 0x00; code <= 0x1f; code++) {
  if (code !== 0x09) {
    controlChars.push(code)
  }
}
controlChars.push(0x7f)

const noopHandler = new Proxy({}, { get: () => () => {} })
const origin = 'http://localhost:1'

function assertRejected (t, opts, expectedMessage) {
  t.throws(
    () => new Request(origin, { path: '/', method: 'GET', ...opts }, noopHandler),
    (err) => err instanceof errors.InvalidArgumentError && err.message === expectedMessage
  )
}

test('upgrade option rejects every control character', (t) => {
  t = tspl(t, { plan: controlChars.length })

  for (const code of controlChars) {
    const char = String.fromCharCode(code)
    assertRejected(t, { upgrade: `websocket${char}injected` }, 'invalid upgrade header')
  }
})

test('header values reject every control character', (t) => {
  t = tspl(t, { plan: controlChars.length * 2 })

  for (const code of controlChars) {
    const char = String.fromCharCode(code)

    assertRejected(
      t,
      { headers: { 'x-test': `a${char}b` } },
      'invalid x-test header'
    )

    assertRejected(
      t,
      { headers: ['x-test', ['ok', `a${char}b`]] },
      'invalid x-test header'
    )
  }
})

test('request path rejects every control character', (t) => {
  t = tspl(t, { plan: controlChars.length })

  for (const code of controlChars) {
    const char = String.fromCharCode(code)
    assertRejected(t, { path: `/${char}injected` }, 'invalid request path')
  }
})

test('request method rejects every control character', (t) => {
  t = tspl(t, { plan: controlChars.length })

  for (const code of controlChars) {
    const char = String.fromCharCode(code)
    assertRejected(t, { method: `GE${char}T` }, 'invalid request method')
  }
})

test('CR and LF cannot split the upgrade option into a second request', (t) => {
  t = tspl(t, { plan: 4 })

  const smugglingPayloads = [
    'websocket\r\n\r\nGET /smuggled HTTP/1.1\r\nHost: example',
    'websocket\rinjected: yes',
    'websocket\ninjected: yes',
    'websocket\r\ninjected: yes'
  ]

  for (const upgrade of smugglingPayloads) {
    assertRejected(t, { upgrade }, 'invalid upgrade header')
  }
})

test('valid field values are still accepted', (t) => {
  t = tspl(t, { plan: 4 })

  // Legitimate values that the control-character rejection must continue to
  // allow: protocol tokens, ordinary request targets, HTAB and obs-text
  // inside field values.
  const cases = [
    { path: '/', method: 'GET', upgrade: 'websocket' },
    { path: '/', method: 'GET', upgrade: 'h2c' },
    { path: '/a%20b?x=1&y=2', method: 'GET' },
    { path: '/', method: 'GET', headers: { 'x-tab': 'a\tb', 'x-obs': 'a\xffb' } }
  ]

  for (const opts of cases) {
    t.doesNotThrow(() => new Request(origin, opts, noopHandler))
  }
})
