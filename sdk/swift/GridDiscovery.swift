import CryptoKit
import Foundation
import Network

/// Local Bonjour TCP mesh. Payloads stay opaque ASCII already sealed by the caller.
public class GridDiscovery {
  private let available: () -> Void
  private let message: (String) -> Void
  private let prefix: String?

  private var phase: Phase = .idle
  private var localName: String = ""
  private var listener: NWListener?
  private var browser: NWBrowser?
  private var peers: [Peer] = []
  private var seen: Set<NWBrowser.Result> = []
  private var deferred: Set<String> = []

  public init(topic: String, available: @escaping () -> Void, message: @escaping (String) -> Void) {
    self.available = available
    self.message = message
    self.prefix = GridDiscoveryWire.topicPrefix(topic)
  }

  deinit {
    listener?.cancel()
    browser?.cancel()
    for peer in peers { peer.connection.cancel() }
  }

  public func start() {
    onMain { self.startOnMain() }
  }

  public func send(_ text: String) {
    onMain { self.sendOnMain(text) }
  }

  public func stop() {
    onMain { self.stopOnMain() }
  }

  private func startOnMain() {
    guard phase == .idle, let prefix, !prefix.isEmpty else { return }
    phase = .running
    localName = GridDiscoveryWire.serviceName(prefix: prefix)
    let params = GridDiscoveryWire.parameters()
    do {
      let listener = try NWListener(using: params)
      listener.service = NWListener.Service(
        name: localName, type: GridDiscoveryWire.serviceType, domain: GridDiscoveryWire.domain)
      listener.newConnectionHandler = { [weak self] connection in
        self?.accept(connection)
      }
      listener.stateUpdateHandler = { [weak self] state in
        guard let self, self.phase == .running else { return }
        if case .failed = state { self.haltListener() }
      }
      listener.serviceRegistrationUpdateHandler = { [weak self] change in
        guard let self, self.phase == .running else { return }
        if case .add(let endpoint) = change, case .service(let name, _, _, _) = endpoint {
          self.localName = name
          self.dropMisdirected()
          self.considerSeen()
        }
      }
      self.listener = listener
      listener.start(queue: .main)
    } catch {
      haltListener()
    }

    let browser = NWBrowser(
      for: .bonjour(type: GridDiscoveryWire.serviceType, domain: GridDiscoveryWire.domain),
      using: params)
    browser.browseResultsChangedHandler = { [weak self] results, _ in
      guard let self, self.phase == .running else { return }
      self.seen = results
      self.deferred.removeAll()
      self.considerSeen()
    }
    browser.stateUpdateHandler = { [weak self] state in
      guard let self, self.phase == .running else { return }
      if case .failed = state { self.haltBrowser() }
    }
    self.browser = browser
    browser.start(queue: .main)
  }

  private func sendOnMain(_ text: String) {
    guard phase == .running, let packet = GridDiscoveryWire.encode(text) else { return }
    let ready = peers.filter { $0.ready }
    for peer in ready { enqueue(peer, packet) }
  }

  private func stopOnMain() {
    guard phase != .stopped else { return }
    phase = .stopped
    haltBrowser()
    haltListener()
    let held = peers
    peers.removeAll()
    for peer in held {
      peer.connection.stateUpdateHandler = nil
      peer.connection.cancel()
      peer.queue.removeAll()
      peer.queuedBytes = 0
      peer.ready = false
      peer.sending = false
    }
    seen.removeAll()
    deferred.removeAll()
    localName = ""
  }

  private func haltListener() {
    listener?.newConnectionHandler = nil
    listener?.stateUpdateHandler = nil
    listener?.serviceRegistrationUpdateHandler = nil
    listener?.cancel()
    listener = nil
  }

  private func haltBrowser() {
    browser?.browseResultsChangedHandler = nil
    browser?.stateUpdateHandler = nil
    browser?.cancel()
    browser = nil
  }

  private func considerSeen() {
    guard phase == .running, let prefix, let localId = localIdentity(prefix) else { return }
    for result in seen { consider(result, prefix: prefix, localId: localId) }
  }

  private func consider(_ result: NWBrowser.Result, prefix: String, localId: String) {
    guard case .service(let name, let type, _, _) = result.endpoint else { return }
    guard GridDiscoveryWire.sameServiceType(type) else { return }
    guard let remoteId = GridDiscoveryWire.identity(name, prefix: prefix) else { return }
    guard remoteId != localId else { return }
    guard !deferred.contains(remoteId) else { return }
    guard GridDiscoveryWire.shouldDial(local: localId, remote: remoteId) else { return }
    guard peers.count < GridDiscoveryWire.maxPeers else { return }
    if peers.contains(where: { $0.remoteId == remoteId || $0.endpoint == result.endpoint }) { return }
    let connection = NWConnection(to: result.endpoint, using: GridDiscoveryWire.parameters())
    attach(connection, remoteId: remoteId, endpoint: result.endpoint)
  }

  private func accept(_ connection: NWConnection) {
    guard phase == .running, peers.count < GridDiscoveryWire.maxPeers else {
      connection.cancel()
      return
    }
    if peers.contains(where: { $0.endpoint == connection.endpoint }) {
      connection.cancel()
      return
    }
    attach(connection, remoteId: nil, endpoint: connection.endpoint)
  }

  private func attach(_ connection: NWConnection, remoteId: String?, endpoint: NWEndpoint) {
    let peer = Peer(connection: connection, remoteId: remoteId, endpoint: endpoint)
    peers.append(peer)
    connection.stateUpdateHandler = { [weak self, weak peer] state in
      guard let self, let peer else { return }
      self.onState(peer, state)
    }
    connection.start(queue: .main)
  }

  private func onState(_ peer: Peer, _ state: NWConnection.State) {
    guard phase == .running, peers.contains(where: { $0 === peer }) else { return }
    switch state {
    case .ready:
      guard !peer.ready else { return }
      peer.ready = true
      available()
      guard phase == .running, peers.contains(where: { $0 === peer }) else { return }
      readHeader(peer)
    case .failed, .cancelled:
      drop(peer)
    default:
      break
    }
  }

  private func readHeader(_ peer: Peer) {
    readExact(peer, GridDiscoveryWire.headerBytes) { [weak self] header in
      guard let self, self.phase == .running else { return }
      guard let length = GridDiscoveryWire.decodeLength(header) else {
        self.drop(peer)
        return
      }
      self.readExact(peer, length) { [weak self] body in
        guard let self, self.phase == .running else { return }
        guard let text = GridDiscoveryWire.decodeBody(body) else {
          self.drop(peer)
          return
        }
        self.message(text)
        guard self.phase == .running, self.peers.contains(where: { $0 === peer }) else { return }
        self.readHeader(peer)
      }
    }
  }

  private func readExact(_ peer: Peer, _ need: Int, got: Data = Data(), then: @escaping (Data) -> Void) {
    guard phase == .running, peers.contains(where: { $0 === peer }) else { return }
    let remain = need - got.count
    guard remain > 0 else {
      then(got)
      return
    }
    peer.connection.receive(minimumIncompleteLength: 1, maximumLength: remain) {
      [weak self, weak peer] data, _, complete, error in
      guard let self, let peer, self.phase == .running else { return }
      guard self.peers.contains(where: { $0 === peer }) else { return }
      if error != nil {
        self.drop(peer)
        return
      }
      var next = got
      if let data, !data.isEmpty { next.append(data) }
      if next.count == need {
        then(next)
        return
      }
      if complete || next.count > need || data == nil || data?.isEmpty == true {
        self.drop(peer)
        return
      }
      self.readExact(peer, need, got: next, then: then)
    }
  }

  private func enqueue(_ peer: Peer, _ packet: Data) {
    guard peer.ready, peers.contains(where: { $0 === peer }) else { return }
    if peer.queuedBytes + packet.count > GridDiscoveryWire.maxQueuedBytes {
      drop(peer)
      return
    }
    peer.queue.append(packet)
    peer.queuedBytes += packet.count
    flush(peer)
  }

  private func flush(_ peer: Peer) {
    guard phase == .running, peer.ready, !peer.sending, let packet = peer.queue.first else { return }
    peer.sending = true
    peer.connection.send(content: packet, completion: .contentProcessed { [weak self, weak peer] error in
      guard let self, let peer, self.phase == .running else { return }
      guard self.peers.contains(where: { $0 === peer }) else { return }
      peer.sending = false
      if error != nil {
        self.drop(peer)
        return
      }
      if !peer.queue.isEmpty {
        let sent = peer.queue.removeFirst()
        peer.queuedBytes -= sent.count
      }
      self.flush(peer)
    })
  }

  private func drop(_ peer: Peer) {
    guard let index = peers.firstIndex(where: { $0 === peer }) else { return }
    peers.remove(at: index)
    peer.connection.stateUpdateHandler = nil
    peer.connection.cancel()
    peer.queue.removeAll()
    peer.queuedBytes = 0
    peer.ready = false
    peer.sending = false
    if let remoteId = peer.remoteId { deferred.insert(remoteId) }
    considerSeen()
  }

  private func dropMisdirected() {
    guard let prefix, let localId = localIdentity(prefix) else { return }
    let stale = peers.filter { peer in
      guard let remoteId = peer.remoteId else { return false }
      return remoteId == localId || !GridDiscoveryWire.shouldDial(local: localId, remote: remoteId)
    }
    for peer in stale { drop(peer) }
  }

  private func localIdentity(_ prefix: String) -> String? {
    GridDiscoveryWire.identity(localName, prefix: prefix)
  }

  private func onMain(_ work: @escaping () -> Void) {
    if Thread.isMainThread { work() }
    else { DispatchQueue.main.async(execute: work) }
  }
}

private enum Phase {
  case idle, running, stopped
}

private final class Peer {
  let connection: NWConnection
  let remoteId: String?
  let endpoint: NWEndpoint
  var ready = false
  var sending = false
  var queue: [Data] = []
  var queuedBytes = 0

  init(connection: NWConnection, remoteId: String?, endpoint: NWEndpoint) {
    self.connection = connection
    self.remoteId = remoteId
    self.endpoint = endpoint
  }
}

enum GridDiscoveryWire {
  static let serviceType = "_mauri-grid._tcp"
  static let domain = "local."
  static let maxPeers = 10
  static let maxPacket = 24576
  static let headerBytes = 4
  static let maxQueuedBytes = (maxPacket + headerBytes) * 4
    static let idLength = 12

  static func parameters() -> NWParameters {
    let tcp = NWProtocolTCP.Options()
    tcp.noDelay = true
    let params = NWParameters(tls: nil, tcp: tcp)
    params.acceptLocalOnly = true
    params.includePeerToPeer = true
    return params
  }

  static func topicPrefix(_ topic: String) -> String? {
    let trimmed = topic.trimmingCharacters(in: .whitespacesAndNewlines)
    guard !trimmed.isEmpty else { return nil }
    let digest = SHA256.hash(data: Data(trimmed.utf8))
    let prefix = digest.prefix(12).map { String(format: "%02x", $0) }.joined()
    return prefix.count == 24 ? prefix : nil
  }

  static func serviceName(prefix: String) -> String {
    var bytes = [UInt8](repeating: 0, count: idLength / 2)
    for i in bytes.indices { bytes[i] = UInt8.random(in: 0...255) }
    let id = bytes.map { String(format: "%02x", $0) }.joined()
    return prefix + "-" + id
  }

  static func sameServiceType(_ type: String) -> Bool {
    let trimmed = type.hasSuffix(".") ? String(type.dropLast()) : type
    return trimmed == serviceType
  }

  static func identity(_ name: String, prefix: String) -> String? {
    let head = prefix + "-"
    guard name.hasPrefix(head) else { return nil }
    let rest = name.dropFirst(head.count)
    guard rest.count >= idLength else { return nil }
    let id = rest.prefix(idLength)
    guard id.allSatisfy(isHex) else { return nil }
    let suffix = rest.dropFirst(idLength)
    if !suffix.isEmpty {
      guard suffix.first == " " || suffix.first == "(" else { return nil }
    }
    return prefix + "-" + id
  }

  static func sameTopic(_ name: String, prefix: String) -> Bool {
    identity(name, prefix: prefix) != nil
  }

  static func shouldDial(local: String, remote: String) -> Bool {
    local < remote
  }

  static func encode(_ text: String) -> Data? {
    guard let body = asciiBody(text) else { return nil }
    var packet = Data(count: headerBytes + body.count)
    let n = UInt32(body.count)
    packet[0] = UInt8((n >> 24) & 0xff)
    packet[1] = UInt8((n >> 16) & 0xff)
    packet[2] = UInt8((n >> 8) & 0xff)
    packet[3] = UInt8(n & 0xff)
    packet.replaceSubrange(headerBytes..<(headerBytes + body.count), with: body)
    return packet
  }

  static func decodeLength(_ header: Data) -> Int? {
    guard header.count == headerBytes else { return nil }
    let bytes = [UInt8](header)
    let n = (UInt32(bytes[0]) << 24)
      | (UInt32(bytes[1]) << 16)
      | (UInt32(bytes[2]) << 8)
      | UInt32(bytes[3])
    guard n >= 1, n <= UInt32(maxPacket) else { return nil }
    return Int(n)
  }

  static func decodeBody(_ body: Data) -> String? {
    guard body.count >= 1, body.count <= maxPacket else { return nil }
    guard body.allSatisfy({ $0 < 0x80 }) else { return nil }
    return String(bytes: body, encoding: .ascii)
  }

  static func asciiBody(_ text: String) -> Data? {
    guard !text.isEmpty else { return nil }
    var body = Data()
    body.reserveCapacity(text.utf8.count)
    for scalar in text.unicodeScalars {
      guard scalar.isASCII else { return nil }
      body.append(UInt8(scalar.value))
    }
    guard body.count >= 1, body.count <= maxPacket else { return nil }
    return body
  }

  private static func isHex(_ ch: Character) -> Bool {
    ("0"..."9").contains(ch) || ("a"..."f").contains(ch)
  }
}
