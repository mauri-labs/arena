import test from 'node:test'
import assert from 'node:assert/strict'
import { createPeerLink } from './peer-link.js'

const TURN = [{ urls: 'turn:relay.example.invalid', username: 'u', credential: 'c' }]
const NativePeerConnection = globalThis.RTCPeerConnection
const flush = () => new Promise(resolve => setImmediate(resolve))

function candidate(type, address, related) {
  const relatedPart = related ? ` raddr ${related} rport 9` : ''
  const line = `candidate:1 1 UDP 1 ${address} 9 typ ${type}${relatedPart}`
  return {
    type,
    candidate: line,
    sdpMid: '0',
    sdpMLineIndex: 0,
    toJSON() {
      return { candidate: line, sdpMid: '0', sdpMLineIndex: 0 }
    }
  }
}

function sdp(kind) {
  return [
    'v=0',
    'o=- 0 0 IN IP4 192.168.0.5',
    's=-',
    't=0 0',
    'c=IN IP4 192.168.0.5',
    'a=candidate:1 1 UDP 1 192.168.0.5 9 typ host',
    'a=candidate:2 1 UDP 1 203.0.113.8 9 typ srflx raddr 192.168.0.5 rport 9',
    'a=candidate:3 1 UDP 1 198.51.100.9 9 typ relay raddr 192.168.0.5 rport 9',
    `a=${kind}`
  ].join('\r\n')
}

class MockChannel {
  constructor(label, options = {}) {
    this.label = label
    this.ordered = options.ordered !== false
    this.maxRetransmits = options.maxRetransmits
    this.maxPacketLifeTime = options.maxPacketLifeTime
    this.readyState = 'connecting'
    this.bufferedAmount = 0
    this.binaryType = 'blob'
    this.sent = []
    this.hold = false
    this.pair = null
  }
  send(data) {
    if (this.readyState !== 'open') throw Error('closed channel')
    const bytes = data instanceof Uint8Array ? data.slice() : new Uint8Array(data)
    this.sent.push(bytes)
    this.bufferedAmount += bytes.byteLength
    if (this.hold) return
    const peer = this.pair
    queueMicrotask(() => {
      this.bufferedAmount = Math.max(0, this.bufferedAmount - bytes.byteLength)
      if (peer && peer.readyState === 'open') {
        peer.onmessage?.({ data: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) })
      }
    })
  }
  close() {
    if (this.readyState === 'closed') return
    this.readyState = 'closed'
    this.onclose?.()
  }
  open() {
    this.readyState = 'open'
    this.onopen?.()
  }
}

function installRtc(t) {
  const world = { pcs: [], answerer: null }
  const previous = globalThis.RTCPeerConnection
  class MockPeerConnection {
    constructor(config) {
      this.config = config
      this.localDescription = null
      this.remoteDescription = null
      this.connectionState = 'new'
      this.iceConnectionState = 'new'
      this.signalingState = 'stable'
      this.added = []
      this.channels = []
      this.closed = false
      world.pcs.push(this)
    }
    createDataChannel(label, options) {
      const local = new MockChannel(label, options)
      this.channels.push(local)
      if (world.answerer && world.answerer !== this) {
        const remote = new MockChannel(label, options)
        local.pair = remote
        remote.pair = local
        world.answerer.channels.push(remote)
        queueMicrotask(() => world.answerer.ondatachannel?.({ channel: remote }))
      }
      return local
    }
    async createOffer() { return { type: 'offer', sdp: sdp('offer') } }
    async createAnswer() { return { type: 'answer', sdp: sdp('answer') } }
    async setLocalDescription(description) {
      this.localDescription = { type: description.type, sdp: description.sdp }
      this.signalingState = description.type === 'offer' ? 'have-local-offer' : 'stable'
    }
    async setRemoteDescription(description) {
      this.remoteDescription = { type: description.type, sdp: description.sdp }
      this.signalingState = description.type === 'offer' ? 'have-remote-offer' : 'stable'
    }
    async addIceCandidate(value) { this.added.push(value) }
    close() {
      if (this.closed) return
      this.closed = true
      this.connectionState = 'closed'
      this.iceConnectionState = 'closed'
      this.onconnectionstatechange?.()
    }
    fail() {
      this.connectionState = 'failed'
      this.iceConnectionState = 'failed'
      this.onconnectionstatechange?.()
      this.oniceconnectionstatechange?.()
    }
    emitCandidate(value) { this.onicecandidate?.({ candidate: value }) }
  }
  globalThis.RTCPeerConnection = MockPeerConnection
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous
    else delete globalThis.RTCPeerConnection
  })
  return world
}

function linkOptions(overrides = {}) {
  return {
    initiator: true,
    iceServers: TURN,
    relayOnly: true,
    signal() {},
    authorize: () => true,
    ...overrides
  }
}

function once(assign) {
  return new Promise(resolve => assign(resolve))
}

function withDeadline(promise, ms, label) {
  let timer
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(Error(label)), ms)
  })
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer))
}

test('relay-only start uses caller TURN, redacts direct SDP and never adds default ICE', async t => {
  const world = installRtc(t)
  const signals = []
  const link = createPeerLink(linkOptions({
    iceServers: TURN,
    signal: message => signals.push(message)
  }))
  await link.start()
  const pc = world.pcs[0]
  assert.equal(pc.config.iceTransportPolicy, 'relay')
  assert.deepEqual(pc.config.iceServers, TURN)
  assert.equal(pc.channels[0].label, 'reliable')
  assert.equal(pc.channels[0].ordered, true)
  assert.equal(pc.channels[1].label, 'latest')
  assert.equal(pc.channels[1].ordered, false)
  assert.equal(pc.channels[1].maxRetransmits, 0)
  const description = signals.find(message => message.description).description
  assert.equal(description.type, 'offer')
  assert.equal(description.sdp.includes('typ host'), false)
  assert.equal(description.sdp.includes('typ srflx'), false)
  assert.equal(description.sdp.includes('192.168.0.5'), false)
  assert.equal(description.sdp.includes('203.0.113.8'), false)
  assert.match(description.sdp, /typ relay/)
  assert.match(description.sdp, /raddr 0\.0\.0\.0/)
  pc.emitCandidate(candidate('host', '192.168.0.5'))
  pc.emitCandidate(candidate('srflx', '203.0.113.8', '192.168.0.5'))
  pc.emitCandidate(candidate('relay', '198.51.100.9', '192.168.0.5'))
  pc.emitCandidate(null)
  await flush()
  const kinds = signals.filter(message => 'candidate' in message).map(message => message.candidate)
  assert.equal(kinds.length, 2)
  assert.match(kinds[0].candidate, /typ relay/)
  assert.equal(kinds[0].candidate.includes('192.168.0.5'), false)
  assert.match(kinds[0].candidate, /raddr 0\.0\.0\.0/)
  assert.equal(kinds[1], null)
  link.close()
})

test('relay-only refuses to gather without TURN and stays silent on direct paths', async t => {
  const world = installRtc(t)
  const signals = []
  const link = createPeerLink(linkOptions({
    iceServers: [{ urls: 'stun:stun.example.invalid' }],
    signal: message => signals.push(message)
  }))
  await assert.rejects(link.start(), /relay required/)
  assert.equal(world.pcs.length, 0)
  assert.deepEqual(signals, [])
})

test('non-relay mode keeps caller ICE servers and shares gathered candidates', async t => {
  const world = installRtc(t)
  const signals = []
  const iceServers = [{ urls: 'stun:stun.example.invalid' }]
  const link = createPeerLink(linkOptions({
    relayOnly: false,
    iceServers,
    signal: message => signals.push(message)
  }))
  await link.start()
  assert.equal(world.pcs[0].config.iceTransportPolicy, 'all')
  assert.deepEqual(world.pcs[0].config.iceServers, iceServers)
  world.pcs[0].emitCandidate(candidate('host', '192.168.0.5'))
  await flush()
  assert.match(signals.at(-1).candidate.candidate, /typ host/)
  link.close()
})

test('answerer queues trickle candidates until the offer is applied', async t => {
  const world = installRtc(t)
  const signals = []
  const link = createPeerLink(linkOptions({
    initiator: false,
    signal: message => signals.push(message)
  }))
  await link.start()
  const pc = world.pcs[0]
  const early = candidate('relay', '198.51.100.9')
  await link.receive({ candidate: { candidate: early.candidate, sdpMid: '0', sdpMLineIndex: 0 } })
  assert.equal(pc.added.length, 0)
  await link.receive({
    description: { type: 'offer', sdp: sdp('offer') }
  })
  assert.equal(pc.remoteDescription.type, 'offer')
  assert.equal(pc.added.length, 1)
  assert.match(pc.added[0].candidate, /typ relay/)
  const answer = signals.find(message => message.description).description
  assert.equal(answer.type, 'answer')
  assert.equal(answer.sdp.includes('typ host'), false)
  assert.equal(answer.sdp.includes('192.168.0.5'), false)
  link.close()
})

test('paired links exchange reliable and latest frames after both channels open', async t => {
  const world = installRtc(t)
  const inboxA = []
  const inboxB = []
  let openedA = 0
  let openedB = 0
  const a = createPeerLink(linkOptions({
    initiator: true,
    signal: message => b.receive(message),
    onFrame: (bytes, latest) => inboxA.push([Array.from(bytes), latest]),
    onOpen: () => { openedA++ }
  }))
  const b = createPeerLink(linkOptions({
    initiator: false,
    signal: message => a.receive(message),
    onFrame: (bytes, latest) => inboxB.push([Array.from(bytes), latest]),
    onOpen: () => { openedB++ }
  }))
  await b.start()
  world.answerer = world.pcs[0]
  await a.start()
  await flush()
  await flush()
  const initiator = world.pcs[1]
  const answerer = world.pcs[0]
  for (const channel of [...initiator.channels, ...answerer.channels]) channel.open()
  await flush()
  assert.equal(openedA, 1)
  assert.equal(openedB, 1)
  assert.equal(answerer.channels[0].ordered, true)
  assert.equal(answerer.channels[1].ordered, false)
  assert.equal(answerer.channels[1].maxRetransmits, 0)
  assert.equal(a.send(Uint8Array.of(1, 2, 3)), true)
  assert.equal(a.send(Uint8Array.of(9), true), true)
  await flush()
  assert.deepEqual(inboxB, [[[1, 2, 3], false], [[9], true]])
  assert.equal(b.send(Uint8Array.of(4, 5)), true)
  await flush()
  assert.deepEqual(inboxA, [[[4, 5], false]])
  a.close()
  b.close()
})

test('pressure sheds latest frames and pauses reliable admission without dropping accepted bytes', async t => {
  const world = installRtc(t)
  const drained = []
  const link = createPeerLink(linkOptions({ maxBufferedBytes: 4, onDrain: lane => drained.push(lane) }))
  await link.start()
  const pc = world.pcs[0]
  for (const channel of pc.channels) channel.open()
  pc.channels[0].hold = true
  pc.channels[1].hold = true
  assert.equal(link.send(Uint8Array.of(1, 2, 3, 4)), true)
  assert.equal(link.send(Uint8Array.of(5)), false)
  assert.equal(pc.channels[0].sent.length, 1)
  assert.equal(link.send(Uint8Array.of(6, 7, 8, 9), true), true)
  assert.equal(link.send(Uint8Array.of(1), true), false)
  assert.equal(pc.channels[1].sent.length, 1)
  assert.equal(link.send(new Uint8Array(65537)), false)
  pc.channels[0].bufferedAmount = 0
  pc.channels[0].onbufferedamountlow()
  assert.deepEqual(drained, [false])
  assert.equal(link.send(Uint8Array.of(5)), true)
  link.close()
})

test('authorize gates start, send and receive and fails closed', async t => {
  const world = installRtc(t)
  let rights = false
  const frames = []
  let closed = 0
  const link = createPeerLink(linkOptions({
    authorize: () => rights,
    onFrame: bytes => frames.push(bytes),
    onClose: () => { closed++ }
  }))
  await assert.rejects(link.start(), /unauthorized/)
  rights = true
  await link.start()
  const pc = world.pcs[0]
  for (const channel of pc.channels) channel.open()
  rights = false
  assert.equal(link.send(Uint8Array.of(1)), false)
  assert.equal(closed, 1)
  assert.equal(pc.closed, true)
  rights = true
  const inbound = createPeerLink(linkOptions({
    authorize: () => rights,
    onFrame: bytes => frames.push(Array.from(bytes)),
    onClose: () => { closed++ }
  }))
  await inbound.start()
  const second = world.pcs[1]
  for (const channel of second.channels) channel.open()
  rights = false
  second.channels[0].onmessage({ data: Uint8Array.of(7).buffer })
  assert.deepEqual(frames, [])
  assert.equal(second.closed, true)
  inbound.close()
})

test('failed RTC state closes channels once and ignores later work', async t => {
  const world = installRtc(t)
  let closed = 0
  const link = createPeerLink(linkOptions({ onClose: () => { closed++ } }))
  await link.start()
  const pc = world.pcs[0]
  for (const channel of pc.channels) channel.open()
  pc.fail()
  assert.equal(closed, 1)
  assert.equal(pc.closed, true)
  assert.equal(pc.channels.every(channel => channel.readyState === 'closed'), true)
  assert.equal(link.send(Uint8Array.of(1)), false)
  await assert.rejects(link.receive({ candidate: null }), /closed/)
  link.close()
  assert.equal(closed, 1)
})

test('relay-only ignores inbound direct candidates and unknown channels', async t => {
  const world = installRtc(t)
  const link = createPeerLink(linkOptions({ initiator: false }))
  await link.start()
  const pc = world.pcs[0]
  await link.receive({ description: { type: 'offer', sdp: sdp('offer') } })
  await link.receive({ candidate: { candidate: candidate('host', '10.0.0.2').candidate, sdpMid: '0', sdpMLineIndex: 0 } })
  await link.receive({ candidate: { candidate: candidate('relay', '198.51.100.4').candidate, sdpMid: '0', sdpMLineIndex: 0 } })
  assert.equal(pc.added.length, 1)
  assert.match(pc.added[0].candidate, /typ relay/)
  const stray = new MockChannel('chat')
  pc.ondatachannel({ channel: stray })
  assert.equal(stray.readyState, 'closed')
  link.close()
})

test('missing WebRTC and missing authorize fail closed before any signal', async t => {
  const previous = globalThis.RTCPeerConnection
  delete globalThis.RTCPeerConnection
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous
  })
  const signals = []
  const missing = createPeerLink(linkOptions({ signal: message => signals.push(message) }))
  await assert.rejects(missing.start(), /webrtc unavailable/)
  const unbound = createPeerLink(linkOptions({
    authorize: undefined,
    signal: message => signals.push(message)
  }))
  await assert.rejects(unbound.start(), /unauthorized/)
  assert.deepEqual(signals, [])
})

test('revoked rights stop signaling emit, candidate share and channel open', async t => {
  const world = installRtc(t)
  let rights = true
  const signals = []
  let opened = 0
  let closed = 0
  const Base = globalThis.RTCPeerConnection
  globalThis.RTCPeerConnection = class extends Base {
    async createOffer() {
      rights = false
      return super.createOffer()
    }
  }
  const blocked = createPeerLink(linkOptions({
    authorize: () => rights,
    signal: message => signals.push(message),
    onOpen: () => { opened++ },
    onClose: () => { closed++ }
  }))
  await assert.rejects(blocked.start(), /unauthorized/)
  assert.deepEqual(signals, [])
  assert.equal(opened, 0)
  assert.equal(closed, 1)

  rights = true
  globalThis.RTCPeerConnection = Base
  const link = createPeerLink(linkOptions({
    authorize: () => rights,
    signal: message => signals.push(message),
    onOpen: () => { opened++ },
    onClose: () => { closed++ }
  }))
  await link.start()
  const pc = world.pcs.at(-1)
  signals.length = 0
  rights = false
  pc.emitCandidate(candidate('relay', '198.51.100.9', '10.0.0.8'))
  await flush()
  assert.deepEqual(signals, [])
  assert.equal(pc.closed, true)

  rights = true
  const opening = createPeerLink(linkOptions({
    authorize: () => rights,
    onOpen: () => { opened++ },
    onClose: () => { closed++ }
  }))
  await opening.start()
  const second = world.pcs.at(-1)
  rights = false
  for (const channel of second.channels) channel.open()
  assert.equal(opened, 0)
  assert.equal(second.closed, true)
})

test('pending receive promises stay bounded and overflow fails closed', async t => {
  const world = installRtc(t)
  let closed = 0
  const link = createPeerLink(linkOptions({
    initiator: false,
    onClose: () => { closed++ }
  }))
  await link.start()
  const pc = world.pcs[0]
  let release
  const gate = new Promise(resolve => { release = resolve })
  pc.setRemoteDescription = () => gate
  const first = link.receive({ description: { type: 'offer', sdp: sdp('offer') } })
  const queued = []
  for (let i = 0; i < 63; i++) queued.push(link.receive({ candidate: null }))
  await assert.rejects(link.receive({ candidate: null }), /signal overflow/)
  assert.equal(closed, 1)
  assert.equal(pc.closed, true)
  release()
  await first.catch(() => {})
  await Promise.all(queued.map(item => item.catch(() => {})))
})

test('SDP and candidate lengths are rejected before apply or queue', async t => {
  const world = installRtc(t)
  const link = createPeerLink(linkOptions({ initiator: false }))
  await link.start()
  const pc = world.pcs[0]
  const hugeCandidate = {
    candidate: `candidate:1 1 UDP 1 198.51.100.9 9 typ relay ${'x'.repeat(2048)}`,
    sdpMid: '0',
    sdpMLineIndex: 0
  }
  await assert.rejects(link.receive({ candidate: hugeCandidate }), /invalid candidate/)
  assert.equal(pc.added.length, 0)
  await assert.rejects(
    link.receive({ description: { type: 'offer', sdp: `${'v=0\r\n'.repeat(20000)}a=offer` } }),
    /invalid description/
  )
  assert.equal(pc.remoteDescription, null)
  await link.receive({
    candidate: { candidate: candidate('relay', '198.51.100.9').candidate, sdpMid: '0', sdpMLineIndex: 0 }
  })
  assert.equal(pc.added.length, 0)
  await link.receive({ description: { type: 'offer', sdp: sdp('offer') } })
  assert.equal(pc.added.length, 1)
  link.close()
})

test('remote reliable stays ordered and latest keeps no retries', async t => {
  const world = installRtc(t)
  const link = createPeerLink(linkOptions({ initiator: false }))
  await link.start()
  const pc = world.pcs[0]
  const unordered = new MockChannel('reliable', { ordered: false })
  pc.ondatachannel({ channel: unordered })
  assert.equal(unordered.readyState, 'closed')
  assert.equal(pc.closed, true)

  const retrying = createPeerLink(linkOptions({ initiator: false }))
  await retrying.start()
  const second = world.pcs[1]
  const latest = new MockChannel('latest', { ordered: false })
  second.ondatachannel({ channel: latest })
  assert.equal(latest.readyState, 'closed')
  assert.equal(second.closed, true)

  const orderedLatest = createPeerLink(linkOptions({ initiator: false }))
  await orderedLatest.start()
  const third = world.pcs[2]
  const badLatest = new MockChannel('latest', { ordered: true, maxRetransmits: 0 })
  third.ondatachannel({ channel: badLatest })
  assert.equal(badLatest.readyState, 'closed')
  assert.equal(third.closed, true)

  const ok = createPeerLink(linkOptions({ initiator: false }))
  await ok.start()
  const fourth = world.pcs[3]
  const reliable = new MockChannel('reliable', { ordered: true })
  const freshLatest = new MockChannel('latest', { ordered: false, maxPacketLifeTime: 0 })
  fourth.ondatachannel({ channel: reliable })
  fourth.ondatachannel({ channel: freshLatest })
  reliable.open()
  freshLatest.open()
  assert.equal(reliable.readyState, 'open')
  assert.equal(freshLatest.readyState, 'open')
  ok.close()
})

test('native Chromium peers exchange frames on local ICE', {
  skip: typeof NativePeerConnection !== 'function'
}, async t => {
  const previous = globalThis.RTCPeerConnection
  globalThis.RTCPeerConnection = NativePeerConnection
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous
    else delete globalThis.RTCPeerConnection
  })
  const inboxA = []
  const inboxB = []
  let resolveOpenA
  let resolveOpenB
  let resolveFrameA
  let resolveFrameB
  const openA = once(resolve => { resolveOpenA = resolve })
  const openB = once(resolve => { resolveOpenB = resolve })
  const frameA = once(resolve => { resolveFrameA = resolve })
  const frameB = once(resolve => { resolveFrameB = resolve })
  const a = createPeerLink(linkOptions({
    initiator: true,
    relayOnly: false,
    iceServers: [],
    signal: message => b.receive(message).catch(() => {}),
    onFrame: (bytes, latest) => {
      inboxA.push([Array.from(bytes), latest])
      resolveFrameA()
    },
    onOpen: () => resolveOpenA()
  }))
  const b = createPeerLink(linkOptions({
    initiator: false,
    relayOnly: false,
    iceServers: [],
    signal: message => a.receive(message).catch(() => {}),
    onFrame: (bytes, latest) => {
      inboxB.push([Array.from(bytes), latest])
      resolveFrameB()
    },
    onOpen: () => resolveOpenB()
  }))
  t.after(() => {
    a.close()
    b.close()
  })
  await b.start()
  await a.start()
  await withDeadline(Promise.all([openA, openB]), 8000, 'chromium open deadline')
  assert.equal(a.send(Uint8Array.of(1, 2, 3)), true)
  assert.equal(b.send(Uint8Array.of(4, 5)), true)
  await withDeadline(Promise.all([frameA, frameB]), 8000, 'chromium frame deadline')
  assert.deepEqual(inboxB, [[[1, 2, 3], false]])
  assert.deepEqual(inboxA, [[[4, 5], false]])
})
