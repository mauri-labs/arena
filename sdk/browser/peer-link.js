// Opt-in experimental WebRTC adapter. The caller owns signaling, ICE servers,
// seat binding and authorization. This module never contacts a default endpoint.

const RELIABLE = 'reliable'
const LATEST = 'latest'
const MAX_FRAME_BYTES = 65536
const MAX_PENDING_CANDIDATES = 64
const MAX_PENDING_SIGNALS = 64
const MAX_SDP_CHARS = 65536
const MAX_CANDIDATE_CHARS = 2048
const MAX_SDP_MID_CHARS = 256
const MAX_UFRAG_CHARS = 256
const DEFAULT_BUFFERED_BYTES = 262144

function asBytes(data) {
  if (data instanceof Uint8Array) return data
  if (data instanceof ArrayBuffer) return new Uint8Array(data)
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
  }
  return null
}

function copyBytes(view) {
  const out = new Uint8Array(view.byteLength)
  out.set(view)
  return out
}

function turnUrl(value) {
  return typeof value === 'string' && /^(turns?):/i.test(value)
}

function hasTurn(iceServers) {
  if (!Array.isArray(iceServers)) return false
  for (const server of iceServers) {
    const urls = server && server.urls
    if (turnUrl(urls)) return true
    if (Array.isArray(urls) && urls.some(turnUrl)) return true
  }
  return false
}

function candidateType(candidate) {
  if (!candidate) return null
  const line = typeof candidate === 'string' ? candidate : candidate.candidate
  if (typeof line === 'string' && line) {
    const match = /\styp\s([a-z]+)/i.exec(line)
    if (match) return match[1].toLowerCase()
  }
  if (typeof candidate.type === 'string' && candidate.type) return candidate.type
  return null
}

function isRelayCandidate(candidate) {
  return candidateType(candidate) === 'relay'
}

function withinLength(value, max) {
  return value == null || (typeof value === 'string' && value.length <= max)
}

function candidateFits(candidate) {
  if (candidate == null) return true
  if (typeof candidate === 'string') return candidate.length <= MAX_CANDIDATE_CHARS
  if (typeof candidate !== 'object') return false
  if (!withinLength(candidate.candidate, MAX_CANDIDATE_CHARS)) return false
  if (!withinLength(candidate.sdpMid, MAX_SDP_MID_CHARS)) return false
  if (!withinLength(candidate.usernameFragment, MAX_UFRAG_CHARS)) return false
  if (candidate.sdpMLineIndex != null) {
    const index = candidate.sdpMLineIndex
    if (!Number.isInteger(index) || index < 0 || index > 65535) return false
  }
  return true
}

function sdpFits(sdp) {
  return typeof sdp === 'string' && sdp.length <= MAX_SDP_CHARS
}

function redactRelatedAddress(line) {
  if (typeof line !== 'string') return line
  return line
    .replace(/\sraddr\s+\S+/gi, ' raddr 0.0.0.0')
    .replace(/\srport\s+\S+/gi, ' rport 0')
}

function candidatePayload(candidate, relayOnly) {
  if (candidate == null) return null
  const json = typeof candidate.toJSON === 'function' ? candidate.toJSON() : candidate
  const line = typeof json.candidate === 'string' && relayOnly
    ? redactRelatedAddress(json.candidate)
    : json.candidate
  return {
    candidate: line,
    sdpMid: json.sdpMid,
    sdpMLineIndex: json.sdpMLineIndex,
    usernameFragment: json.usernameFragment
  }
}

function redactSdp(sdp) {
  if (typeof sdp !== 'string') return sdp
  const lines = sdp.split(/\r\n|\n|\r/)
  const out = []
  for (const line of lines) {
    if (line.startsWith('a=candidate:') && !/\styp\srelay(?:\s|$)/i.test(line)) continue
    if (line.startsWith('a=candidate:')) {
      out.push(redactRelatedAddress(line))
      continue
    }
    if (line.startsWith('c=IN IP4 ') || line.startsWith('c=IN IP6 ')) {
      out.push('c=IN IP4 0.0.0.0')
      continue
    }
    if (line.startsWith('o=')) {
      out.push(line.replace(/IN IP[46] \S+$/i, 'IN IP4 0.0.0.0'))
      continue
    }
    out.push(line)
  }
  return out.join('\r\n')
}

function publicDescription(description, relayOnly) {
  if (!description || !sdpFits(description.sdp)) return null
  return {
    type: description.type,
    sdp: relayOnly ? redactSdp(description.sdp) : description.sdp
  }
}

function publicRemoteDescription(description, relayOnly) {
  if (!description || typeof description !== 'object') return null
  if (description.type !== 'offer' && description.type !== 'answer') return null
  if (!sdpFits(description.sdp)) return null
  return {
    type: description.type,
    sdp: relayOnly ? redactSdp(description.sdp) : description.sdp
  }
}

function unsetReliability(value) {
  return value == null
}

function reliableChannel(channel) {
  return channel.ordered === true
    && unsetReliability(channel.maxRetransmits)
    && unsetReliability(channel.maxPacketLifeTime)
}

function latestChannel(channel) {
  if (channel.ordered !== false) return false
  const noRetransmits = channel.maxRetransmits === 0 && unsetReliability(channel.maxPacketLifeTime)
  const noLifetime = channel.maxPacketLifeTime === 0 && unsetReliability(channel.maxRetransmits)
  return noRetransmits || noLifetime
}

function acceptableChannel(channel, isLatest) {
  return isLatest ? latestChannel(channel) : reliableChannel(channel)
}

export function createPeerLink({
  initiator,
  iceServers = [],
  relayOnly = true,
  signal,
  onFrame,
  onClose,
  onOpen,
  onDrain,
  authorize,
  maxBufferedBytes = DEFAULT_BUFFERED_BYTES
} = {}) {
  let started = false
  let closed = false
  let opened = false
  let remoteReady = false
  let pendingSignals = 0
  let pendingEmits = 0
  let pc
  let reliable
  let latest
  let receiveChain = Promise.resolve()
  const pendingCandidates = []
  const servers = Array.isArray(iceServers) ? iceServers.slice() : []
  const bufferLimit = Number.isFinite(maxBufferedBytes) && maxBufferedBytes > 0
    ? maxBufferedBytes
    : DEFAULT_BUFFERED_BYTES

  function allowed() {
    try {
      return typeof authorize === 'function' && authorize() === true
    } catch {
      return false
    }
  }

  function guard() {
    if (closed) return false
    if (!allowed()) {
      finish()
      return false
    }
    return true
  }

  function emit(payload) {
    if (pendingEmits >= MAX_PENDING_SIGNALS) {
      finish()
      return Promise.reject(Error('signal overflow'))
    }
    pendingEmits++
    return Promise.resolve().then(() => {
      if (closed) return
      if (!allowed()) {
        finish()
        throw Error('unauthorized')
      }
      if (payload && payload.description && !publicDescription(payload.description, false)) {
        finish()
        throw Error('invalid description')
      }
      if (payload && 'candidate' in payload && payload.candidate && !candidateFits(payload.candidate)) {
        return
      }
      return signal(payload)
    }).finally(() => {
      pendingEmits = Math.max(0, pendingEmits - 1)
    })
  }

  function detachChannel(channel) {
    if (!channel) return
    channel.onopen = null
    channel.onmessage = null
    channel.onclose = null
    channel.onerror = null
    channel.onbufferedamountlow = null
    try { if (channel.readyState !== 'closed') channel.close() } catch {}
  }

  function finish() {
    if (closed) return
    closed = true
    opened = false
    pendingCandidates.length = 0
    detachChannel(reliable)
    detachChannel(latest)
    reliable = undefined
    latest = undefined
    if (pc) {
      pc.onicecandidate = null
      pc.ondatachannel = null
      pc.onconnectionstatechange = null
      pc.oniceconnectionstatechange = null
      pc.onnegotiationneeded = null
      try { pc.close() } catch {}
      pc = undefined
    }
    try { onClose?.() } catch {}
  }

  function maybeOpen() {
    if (closed || opened) return
    if (!guard()) return
    if (reliable?.readyState === 'open' && latest?.readyState === 'open') {
      opened = true
      try { onOpen?.() } catch { finish() }
    }
  }

  function deliver(data, isLatest) {
    if (closed) return
    if (!allowed()) {
      finish()
      return
    }
    const view = asBytes(data)
    if (!view || view.byteLength > MAX_FRAME_BYTES) {
      finish()
      return
    }
    try { onFrame?.(copyBytes(view), isLatest === true) } catch { finish() }
  }

  function bindChannel(channel, isLatest) {
    if (closed || !guard()) {
      try { channel.close() } catch {}
      return
    }
    if (!acceptableChannel(channel, isLatest)) {
      try { channel.close() } catch {}
      finish()
      return
    }
    if (isLatest) latest = channel
    else reliable = channel
    channel.binaryType = 'arraybuffer'
    channel.bufferedAmountLowThreshold = Math.max(0, Math.min(0xffffffff, bufferLimit - MAX_FRAME_BYTES))
    channel.onbufferedamountlow = () => {
      if (opened && guard()) {
        try { onDrain?.(isLatest) } catch { finish() }
      }
    }
    channel.onopen = () => { if (!closed) maybeOpen() }
    channel.onclose = () => { if (!closed) finish() }
    channel.onerror = () => { if (!closed) finish() }
    channel.onmessage = event => {
      if (closed) return
      const data = event.data
      if (typeof Blob === 'function' && data instanceof Blob) {
        if (data.size > MAX_FRAME_BYTES) return finish()
        data.arrayBuffer().then(
          buffer => deliver(buffer, isLatest),
          () => finish()
        )
        return
      }
      deliver(data, isLatest)
    }
    if (channel.readyState === 'open') maybeOpen()
  }

  function onRemoteChannel(event) {
    const channel = event && event.channel
    if (!channel || closed) {
      try { channel?.close() } catch {}
      return
    }
    if (!guard()) {
      try { channel.close() } catch {}
      return
    }
    if (channel.label === RELIABLE && !reliable) bindChannel(channel, false)
    else if (channel.label === LATEST && !latest) bindChannel(channel, true)
    else {
      try { channel.close() } catch {}
    }
  }

  function acceptCandidate(candidate) {
    if (candidate == null) return true
    if (typeof candidate !== 'object') return false
    if (!candidateFits(candidate)) return false
    if (!relayOnly) return true
    if (candidate.candidate == null || candidate.candidate === '') return true
    return isRelayCandidate(candidate)
  }

  async function addCandidate(candidate) {
    if (closed || !pc) return
    if (!guard()) return
    if (candidate != null && !candidateFits(candidate)) throw Error('invalid candidate')
    if (!acceptCandidate(candidate)) return
    if (!remoteReady) {
      if (pendingCandidates.length >= MAX_PENDING_CANDIDATES) {
        finish()
        throw Error('candidate overflow')
      }
      pendingCandidates.push(candidate)
      return
    }
    if (candidate == null) {
      try { await pc.addIceCandidate(null) } catch {}
      return
    }
    await pc.addIceCandidate(candidate)
  }

  async function applyRemoteDescription(description) {
    await pc.setRemoteDescription(description)
    remoteReady = true
    const queued = pendingCandidates.splice(0, pendingCandidates.length)
    for (const candidate of queued) await addCandidate(candidate)
  }

  async function handleSignal(message) {
    if (closed) throw Error('closed')
    if (!started) throw Error('not started')
    if (!allowed()) {
      finish()
      throw Error('unauthorized')
    }
    if (!message || typeof message !== 'object') throw Error('invalid signal')
    if (message.description) {
      const description = publicRemoteDescription(message.description, relayOnly)
      if (!description) throw Error('invalid description')
      if (description.type === 'offer') {
        if (initiator || pc.remoteDescription) throw Error('unexpected offer')
        await applyRemoteDescription(description)
        if (!guard()) throw Error('unauthorized')
        const answer = await pc.createAnswer()
        if (!guard()) throw Error('unauthorized')
        await pc.setLocalDescription(answer)
        if (!guard()) throw Error('unauthorized')
        const local = publicDescription(pc.localDescription, relayOnly)
        if (!local) {
          finish()
          throw Error('invalid description')
        }
        await emit({ description: local })
        return
      }
      if (!initiator || pc.remoteDescription) throw Error('unexpected answer')
      await applyRemoteDescription(description)
      return
    }
    if ('candidate' in message) {
      if (message.candidate != null && !candidateFits(message.candidate)) {
        throw Error('invalid candidate')
      }
      await addCandidate(message.candidate)
      return
    }
    throw Error('invalid signal')
  }

  function watchState() {
    const failed = state => state === 'failed' || state === 'closed'
    pc.onconnectionstatechange = () => {
      if (!closed && pc && failed(pc.connectionState)) finish()
    }
    pc.oniceconnectionstatechange = () => {
      if (!closed && pc && failed(pc.iceConnectionState)) finish()
    }
  }

  async function start() {
    if (closed) throw Error('closed')
    if (started) throw Error('started')
    if (typeof signal !== 'function') throw Error('signal required')
    if (initiator !== true && initiator !== false) throw Error('initiator required')
    if (!allowed()) throw Error('unauthorized')
    if (typeof relayOnly !== 'boolean') throw Error('invalid relay policy')
    if (relayOnly && !hasTurn(servers)) throw Error('relay required')
    const Peer = globalThis.RTCPeerConnection
    if (typeof Peer !== 'function') throw Error('webrtc unavailable')
    started = true
    try {
      pc = new Peer({
        iceServers: servers,
        iceTransportPolicy: relayOnly ? 'relay' : 'all'
      })
      watchState()
      pc.onicecandidate = event => {
        if (closed) return
        if (!guard()) return
        const candidate = event && event.candidate
        if (candidate && !candidateFits(candidate)) return
        if (candidate && relayOnly && !isRelayCandidate(candidate)) return
        emit({ candidate: candidatePayload(candidate, relayOnly) }).catch(finish)
      }
      if (initiator) {
        bindChannel(pc.createDataChannel(RELIABLE, { ordered: true }), false)
        bindChannel(pc.createDataChannel(LATEST, { ordered: false, maxRetransmits: 0 }), true)
        const offer = await pc.createOffer()
        if (!guard()) throw Error('unauthorized')
        await pc.setLocalDescription(offer)
        if (!guard()) throw Error('unauthorized')
        const local = publicDescription(pc.localDescription, relayOnly)
        if (!local) {
          finish()
          throw Error('invalid description')
        }
        await emit({ description: local })
      } else {
        pc.ondatachannel = onRemoteChannel
      }
    } catch (error) {
      finish()
      throw error
    }
  }

  function receive(message) {
    if (closed) return Promise.reject(Error('closed'))
    if (pendingSignals >= MAX_PENDING_SIGNALS) {
      finish()
      return Promise.reject(Error('signal overflow'))
    }
    pendingSignals++
    const run = receiveChain.then(() => handleSignal(message), () => handleSignal(message))
    receiveChain = run.then(() => {}, () => {}).then(() => {
      pendingSignals = Math.max(0, pendingSignals - 1)
    })
    return run
  }

  function send(bytes, latestFrame = false) {
    if (closed || !opened) return false
    if (!allowed()) {
      finish()
      return false
    }
    const view = asBytes(bytes)
    if (!view || view.byteLength > MAX_FRAME_BYTES) return false
    const channel = latestFrame ? latest : reliable
    if (!channel || channel.readyState !== 'open') return false
    if (channel.bufferedAmount + view.byteLength > bufferLimit) return false
    try {
      channel.send(copyBytes(view))
      return true
    } catch {
      finish()
      return false
    }
  }

  function close() {
    finish()
  }

  return { start, receive, send, close }
}
