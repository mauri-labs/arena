/** Arena HTTP lobby. Keep the generic arbitrary-object writer out of games. */
import { decodeControl } from './msgpack.js'

const te = new TextEncoder()
const fields = ['game', 'action', 'code', 'member', 'seats', 'firstSeat']

function fail() {
  throw new Error('Invalid lobby message')
}

/** UTF-8 encode with 65535-byte cap; reject oversized input before encode when obvious. */
function utf8bytes(s) {
  if (s.length > 0xffff) fail()
  const b = te.encode(s)
  if (b.length > 0xffff) fail()
  return b
}

function strSize(n) {
  return (n <= 31 ? 1 : n <= 0xff ? 2 : 3) + n
}

function putStr(buf, o, b) {
  const n = b.length
  if (n <= 31) buf[o++] = 0xa0 | n
  else if (n <= 0xff) {
    buf[o++] = 0xd9
    buf[o++] = n
  } else {
    buf[o++] = 0xda
    buf[o++] = n >>> 8
    buf[o++] = n & 0xff
  }
  buf.set(b, o)
  return o + n
}

function putKey(buf, o, key) {
  const n = key.length
  buf[o++] = 0xa0 | n
  for (let i = 0; i < n; i++) buf[o++] = key.charCodeAt(i)
  return o
}

/**
 * Encode a lobby request map: fixed fields game/action/code/member/seats/firstSeat.
 * undefined omitted; watch never on wire. seats in 2..8; firstSeat in 0|1.
 * @param {Record<string, unknown>} body
 * @returns {Uint8Array}
 */
export function encodeLobby(body) {
  if (!body || typeof body.game !== 'string' || typeof body.action !== 'string') fail()
  const values = []
  let size = 1
  for (const key of fields) {
    let value = body[key]
    if (value === undefined) continue
    if (key === 'seats' || key === 'firstSeat') {
      if (key === 'seats' ? !Number.isInteger(value) || value < 2 || value > 8
                          : value !== 0 && value !== 1) fail()
      size++
    } else {
      if (typeof value !== 'string') fail()
      value = utf8bytes(value)
      size += strSize(value.length)
    }
    values.push(key, value)
    size += 1 + key.length
  }
  const buf = new Uint8Array(size)
  buf[0] = 0x80 | (values.length / 2)
  let offset = 1
  for (let i = 0; i < values.length; i += 2) {
    offset = putKey(buf, offset, values[i])
    const value = values[i + 1]
    if (typeof value === 'number') buf[offset++] = value
    else offset = putStr(buf, offset, value)
  }
  return buf
}

export function decodeLobby(bytes) {
  if (bytes.byteLength > 1024 * 1024) fail()
  return decodeControl(bytes)
}
