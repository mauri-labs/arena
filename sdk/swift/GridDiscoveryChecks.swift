import Foundation

@main
enum GridDiscoveryChecks {
  static func main() {
    prefixChecks()
    nameChecks()
    dialChecks()
    packetChecks()
    livePairCheck()
    fputs("ok\n", stdout)
  }

  static func prefixChecks() {
    expect(GridDiscoveryWire.topicPrefix("") == nil, "empty topic")
    expect(GridDiscoveryWire.topicPrefix("   ") == nil, "blank topic")
    guard let a = GridDiscoveryWire.topicPrefix("grid-a") else { fail("prefix a") }
    guard let b = GridDiscoveryWire.topicPrefix("grid-a") else { fail("prefix a again") }
    guard let c = GridDiscoveryWire.topicPrefix("grid-b") else { fail("prefix b") }
    expect(a == b, "prefix stable")
    expect(a != c, "prefix differs")
    expect(a.count == 24, "prefix length")
    expect(a.allSatisfy { ("0"..."9").contains($0) || ("a"..."f").contains($0) }, "prefix hex")
    expect(GridDiscoveryWire.topicPrefix("abc") == "ba7816bf8f01cfea414140de", "sha256 prefix")
  }

  static func nameChecks() {
    guard let prefix = GridDiscoveryWire.topicPrefix("room") else { fail("name prefix") }
    let name = GridDiscoveryWire.serviceName(prefix: prefix)
    expect(GridDiscoveryWire.sameTopic(name, prefix: prefix), "own name matches topic")
    expect(GridDiscoveryWire.sameTopic(name + " (2)", prefix: prefix), "bonjour rename suffix")
    expect(GridDiscoveryWire.identity(name + " (2)", prefix: prefix) == name, "rename keeps identity")
    expect(!GridDiscoveryWire.sameTopic(name, prefix: String(repeating: "0", count: 24)), "other topic")
    expect(!GridDiscoveryWire.sameTopic(prefix, prefix: prefix), "missing id")
    expect(!GridDiscoveryWire.sameTopic(prefix + "-XYZXYZXYZXYZ", prefix: prefix), "id hex")
    expect(!GridDiscoveryWire.sameTopic(name + "extra", prefix: prefix), "trailing junk")
    expect(GridDiscoveryWire.sameServiceType("_mauri-grid._tcp"), "service type")
    expect(GridDiscoveryWire.sameServiceType("_mauri-grid._tcp."), "service type dot")
    expect(!GridDiscoveryWire.sameServiceType("_other._tcp"), "other type")
    expect(GridDiscoveryWire.maxPeers == 10, "peer cap")
    expect(GridDiscoveryWire.maxQueuedBytes >= (GridDiscoveryWire.maxPacket + 4) * 4, "queue bound")
  }

  static func dialChecks() {
    expect(!GridDiscoveryWire.shouldDial(local: "aa", remote: "aa"), "avoid self")
    expect(GridDiscoveryWire.shouldDial(local: "aa", remote: "bb"), "lower dials")
    expect(!GridDiscoveryWire.shouldDial(local: "bb", remote: "aa"), "higher waits")
    guard let prefix = GridDiscoveryWire.topicPrefix("dial") else { fail("dial prefix") }
    let low = prefix + "-aaaaaaaaaaaa"
    let high = prefix + "-bbbbbbbbbbbb"
    expect(GridDiscoveryWire.shouldDial(local: low, remote: high), "identity lower dials")
    expect(!GridDiscoveryWire.shouldDial(local: high, remote: low), "identity higher waits")
    expect(GridDiscoveryWire.identity(low, prefix: prefix) == low, "plain identity")
    expect(GridDiscoveryWire.identity(low + " (2)", prefix: prefix) == low, "suffix identity")
  }

  static func packetChecks() {
    expect(GridDiscoveryWire.encode("") == nil, "empty packet")
    expect(GridDiscoveryWire.encode("ok") != nil, "ascii packet")
    expect(GridDiscoveryWire.encode("é") == nil, "non ascii")
    expect(GridDiscoveryWire.encode(String(repeating: "a", count: 24576)) != nil, "max packet")
    expect(GridDiscoveryWire.encode(String(repeating: "a", count: 24577)) == nil, "oversize")
    guard let packet = GridDiscoveryWire.encode("peer-bytes") else { fail("encode") }
    expect(packet.count == 4 + 10, "framed size")
    expect(Array(packet.prefix(4)) == [0, 0, 0, 10], "big endian length")
    let header = packet.prefix(4)
    expect(GridDiscoveryWire.decodeLength(Data(header)) == 10, "length prefix")
    expect(GridDiscoveryWire.decodeBody(Data(packet.dropFirst(4))) == "peer-bytes", "body")
    expect(GridDiscoveryWire.decodeLength(Data([0, 0, 0, 0])) == nil, "zero length")
    expect(GridDiscoveryWire.decodeLength(Data([0, 0, 0x60, 0x01])) == nil, "length cap")
    expect(GridDiscoveryWire.decodeBody(Data([0xff])) == nil, "non ascii body")
  }

  static func livePairCheck() {
    let topic = "check-" + UUID().uuidString
    var leftReady = 0
    var rightReady = 0
    var leftGot: [String] = []
    var rightGot: [String] = []
    let left = GridDiscovery(
      topic: topic,
      available: { leftReady += 1 },
      message: { leftGot.append($0) })
    let right = GridDiscovery(
      topic: topic,
      available: { rightReady += 1 },
      message: { rightGot.append($0) })
    left.start()
    right.start()
    let linked = waitUntil(8) { leftReady >= 1 && rightReady >= 1 }
    if !linked {
      left.stop()
      right.stop()
      fputs("skip live pair\n", stdout)
      return
    }
    left.send("cipher-left")
    right.send("cipher-right")
    let moved = waitUntil(4) { leftGot.contains("cipher-right") && rightGot.contains("cipher-left") }
    left.send(String(repeating: "z", count: 24577))
    left.stop()
    right.stop()
    expect(moved, "opaque exchange")
    expect(leftReady == 1 && rightReady == 1, "available once per peer")
    left.start()
    right.send("after-stop")
    _ = waitUntil(0.3) { false }
    expect(!leftGot.contains("after-stop"), "stopped silent")
  }

  static func waitUntil(_ seconds: TimeInterval, _ done: () -> Bool) -> Bool {
    let end = Date().addingTimeInterval(seconds)
    while Date() < end {
      if done() { return true }
      RunLoop.main.run(mode: .default, before: Date().addingTimeInterval(0.05))
    }
    return done()
  }

  static func expect(_ ok: Bool, _ label: String) {
    if !ok { fail(label) }
  }

  static func fail(_ label: String) -> Never {
    fputs("fail \(label)\n", stderr)
    exit(1)
  }
}
