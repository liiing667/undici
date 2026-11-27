'use strict'

const { test } = require('node:test')
const { EventEmitter } = require('node:events')
const { ByteParser } = require('../../lib/web/websocket/receiver')
const { states, opcodes } = require('../../lib/web/websocket/constants')

function createRecordingHandler () {
  const events = []

  const socket = new EventEmitter()
  socket.destroyed = false
  socket.writableNeedDrain = false
  socket.write = () => true
  socket.destroy = () => {
    socket.destroyed = true
  }

  const handler = {
    readyState: states.OPEN,
    socket,
    controller: {
      abort: () => events.push('abort')
    },
    closeState: new Set(),
    onMessage: (type, data) => events.push(`message:${data.length}`),
    onPing: () => events.push('ping'),
    onPong: () => {},
    onSocketClose: () => events.push('close')
  }

  return { handler, events }
}

// Build the 8 extended payload-length octets for a 64-bit length frame.
function extendedLength64 (upper, lower) {
  const buffer = Buffer.alloc(8)
  buffer.writeUInt32BE(upper >>> 0, 0)
  buffer.writeUInt32BE(lower >>> 0, 4)
  return buffer
}

function frame64 (opcode, upper, lower, payload = Buffer.alloc(0)) {
  return Buffer.concat([
    Buffer.from([0x80 | opcode, 127]),
    extendedLength64(upper, lower),
    payload
  ])
}

test('rejects a payload length of 2^63 without accumulating a bogus length', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  // 0x80000000_00000000: the historical `(upper << 8) + lower` arithmetic
  // overflowed this to 0, so the parser waited forever for payload bytes.
  parser.write(frame64(opcodes.BINARY, 0x80000000, 0))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      t.assert.ok(handler.socket.destroyed)
      resolve()
    })
  })
})

test('rejects the exact overflow proof-of-concept frame immediately', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  // Binary, FIN, 64-bit length 0x0080000000000001. Under the old
  // `(upper << 8) + lower` formula this collapsed to a 1-byte payload, so
  // the parser treated the next byte as a new frame instead of failing.
  parser.write(Buffer.from([
    0x82, 0x7f,
    0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01
  ]))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      t.assert.ok(handler.socket.destroyed)
      resolve()
    })
  })
})

test('rejects the maximum unsigned 64-bit payload length', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  parser.write(frame64(opcodes.BINARY, 0xffffffff, 0xffffffff))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      resolve()
    })
  })
})

test('rejects any non-zero upper length word, including 2^32', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  parser.write(frame64(opcodes.BINARY, 1, 0))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      resolve()
    })
  })
})

test('rejects a lower word above 2^31 - 1 even when the upper word is zero', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  parser.write(frame64(opcodes.BINARY, 0, 2 ** 31))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      resolve()
    })
  })
})

test('still rejects an out of range length when the payload limit is disabled', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler, null, { maxPayloadSize: 0 })

  t.after(() => parser.destroy())

  parser.write(frame64(opcodes.BINARY, 0x80000000, 0))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      resolve()
    })
  })
})

test('accepts a large but in-range frame delivered across multiple writes', (t) => {
  const { handler, events } = createRecordingHandler()
  // Disable the message-size limit so the 1000-byte frame is accepted solely
  // on the basis of its (valid) declared frame length.
  const parser = new ByteParser(handler, null, { maxPayloadSize: 0 })

  t.after(() => parser.destroy())

  parser.write(Buffer.concat([
    Buffer.from([0x80 | opcodes.BINARY, 127]),
    extendedLength64(0, 1000)
  ]))
  parser.write(Buffer.alloc(400, 1))
  parser.write(Buffer.alloc(600, 2))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['message:1000'])
      t.assert.ok(!handler.socket.destroyed)
      resolve()
    })
  })
})

test('continues to assemble an in-range fragmented message', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler, null, { maxPayloadSize: 0 })

  t.after(() => parser.destroy())

  // First fragment: binary, FIN clear, 1000 bytes declared with a 64-bit header.
  parser.write(Buffer.concat([
    Buffer.from([opcodes.BINARY, 127]),
    extendedLength64(0, 1000),
    Buffer.alloc(1000, 1)
  ]))
  // Final continuation fragment, another 1000 bytes.
  parser.write(Buffer.concat([
    Buffer.from([0x80 | opcodes.CONTINUATION, 127]),
    extendedLength64(0, 1000),
    Buffer.alloc(1000, 2)
  ]))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['message:2000'])
      resolve()
    })
  })
})

test('fails a fragmented message whose second frame declares 2^63', (t) => {
  const { handler, events } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  parser.write(Buffer.concat([
    Buffer.from([opcodes.BINARY, 3]),
    Buffer.from('abc')
  ]))
  parser.write(frame64(opcodes.CONTINUATION, 0x80000000, 0))

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.deepStrictEqual(events, ['abort'])
      resolve()
    })
  })
})

test('stops buffering input after the connection has failed', (t) => {
  const { handler } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  const invalid = frame64(opcodes.BINARY, 0x80000000, 0)

  parser.write(invalid)
  const bufferedAfterFailure = parser.writableLength

  for (let i = 0; i < 10; i += 1) {
    parser.write(invalid)
  }

  return new Promise((resolve) => {
    setImmediate(() => {
      t.assert.strictEqual(bufferedAfterFailure, 0)
      t.assert.strictEqual(parser.writableLength, 0)
      resolve()
    })
  })
})

test('releases the write callback when a frame fails validation', (t) => {
  const { handler } = createRecordingHandler()
  const parser = new ByteParser(handler)

  t.after(() => parser.destroy())

  return new Promise((resolve) => {
    parser.write(frame64(opcodes.BINARY, 0x80000000, 0), (error) => {
      t.assert.ifError(error)
      resolve()
    })
  })
})
