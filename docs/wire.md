# Match transport

For direct HTTP/3, see [standalone admission](standalone.md#transport) and the [ordered stream format](https://github.com/mauri-labs/multiplayer-sdk/blob/b431eddca5957f4275cbda6444352f1b001299fe/docs/wire.md#direct-webtransport-for-ordered-matches). Both transports use the same admission and reliable codec. With inputDelivery set to latest, negotiated binary matches use datagrams for absolute targets and independent applied-position acknowledgements.

## WebSocket negotiation

Offer `arena.protobuf.v1` and `arena.json.v1`. A release with `multiplayer.wireSchema` negotiates Protobuf only and never JSON for that match. Without a wire schema, JSON is available only when the game ID is listed in `MAURI_LOBBY_JSON_GAMES`. Any other combination rejects the handshake. When both encodings are allowed and the client offers both, a room can mix Protobuf and JSON seats plus spectator clients. Forward Sec-WebSocket-Protocol through reverse proxies.

Use the [browser client](../sdk/browser/match-v1.js) for automatic negotiation or select `encoding: "json"` or `encoding: "protobuf"` explicitly. For a custom transport, create one JS WireCodec or Rust [arena_wire::Codec](../sdk/wire/src/lib.rs) per socket and call encode and decode in delivery order. Generate native bindings from [arena.proto](../sdk/wire/arena.proto) and the game schema below. The discarded experimental generic binary format is unsupported. Upgrade binary clients together or select JSON during migration.

## Connection sequence

1. Send one Frame per binary message, or one JSON object per text message. Authenticate within five seconds using auth, ticket and protocol 1. The ticket is a URL-safe base64 MessagePack claim map plus HMAC-SHA256 signature. Arena rejects legacy JSON ticket payloads. The protocol number selects match semantics independently of encoding.
2. For Protobuf, the first server message is schema. It binds matchId, immutable release and typed field descriptors to this connection. Check the expected match and release before accepting state. A generated client can compare descriptors against its bundled definitions. Never infer a schema from game ID alone. On incompatibility use JSON only when the release allows it, otherwise close with 4406.
3. Read state with tick, processedAck, optional ack and the recipient's view. Subsequent binary messages can omit matchId. Restore it from schema. The first state carries the complete round baseline for games using Round. Replace this baseline whenever round appears. Merge its fields into each independent view. A reconnect sends the schema and baseline again.
4. Send input with seq and payload. Start at processedAck + 1. On reconnect wait for the first state and replay the retained suffix above its processedAck in order. A sequence_gap error includes expectedSeq. Signal and reaction have no sequence number and may specify teamOnly.
5. Leave resigns. A disconnect permits recovery. Finished carries status and can include a player result. Observers receive public projections only. Binary clients see spectatorView as the observer's top-level projection. Arena removes this nested duplicate from player packets.

Client frames are limited to 16 KiB. JSON uses lower camel case and lowercase kinds. This is the original JSON contract, independent of ProtoJSON. Lobby HTTP defaults to MessagePack with per-game JSON opt-in. Launch context fields stay JSON-shaped in memory. The rules guest ABI uses MessagePack byte payloads for init, events, views and checkpoints.

## Two cumulative input cursors

| JSON | Protobuf | Meaning |
| --- | --- | --- |
| processedAck | processed_ack, field 25 | Last contiguous input consumed by the current simulation, including rule-level no-ops |
| ack | ack, field 8 | Last contiguous input covered by a committed recovery image or final result |

An example live frame can contain processedAck 84 and ack 60. Show the view,
release flow-control slots through 84 and keep commands 61 onward for replay.
If a replacement owner starts at 60, replay from 61. If the same owner still
has 84, replay only from 85. Re-read both cursors on every connection.
A fresh page lacks the old in-memory replay history. A crash can therefore
lose visible progress. Even successful replay can change simulation timing.

Live abort-only matches omit ack and need no durable replay buffer. Local
practice also has no persistent cursor. Spectators have no input stream.
Older hosts that only supply ack use it for both cursors. Upgrade clients
before switching hosts, particularly for abort-only games.

Browser onAck reports processing. onSavedAck reports persistence when present.
Both callbacks may repeat. A client may have 32 commands waiting for processing
and retain up to 512 commands total. During a long replay or a database stall
sendInput can return false. Retry actions or retain the latest continuous
control. Neither acknowledgement is a network-only latency measurement.

## Author a game schema

Set multiplayer.wireSchema in game.json. The CLI copies it into the hashed release manifest. Changing the schema produces a separate release. Existing matches keep their original mappings. For example, a two-player counter can use

```json
{
  "Input": {"amount": [1, "sint32"]},
  "View": {"count": [1, "uint32"]},
  "Round": {"score": [1, "uint32[]"]},
  "Result": {"winner": [1, "uint32?"]}
}
```

Generate the exact game messages with `node cli/match.mjs proto examples/tele-pong > game.proto`. Compile both files with your language's Protobuf tooling. The Frame fields payload, view, round and result contain serialized game.Input, game.View, game.Round and game.Result respectively. Round is optional and its field names must be disjoint from View. The wire contains numeric tags and typed values. Field names travel once in the schema handshake. Keep numbers stable and avoid reusing removed numbers.

Each field declaration contains a positive Protobuf number and a type. Use uint32, uint64, sint32, sint64, float, double, bool, string or a named record. Use finite numbers. Arrays append [] and nullable values append ?. A list wrapper holds repeated values at field 1 with packed numeric elements. A nullable wrapper holds an optional value at field 1. An empty nullable wrapper means explicit null. Omitted fields stay absent. These wrappers preserve empty collections, nested arrays and nullable elements. The envelope represents a null terminal result with null_result.

Include every possible input, result and projected field, including public spectator variants. Undeclared fields fail encoding. Publication checks schema structure and initial projections. Exercise later phases in game tests. Schema limits are 32 KiB, 64 messages and 24 nested value levels. No uploaded code runs in the transport.

JS returns bigint outside the safe Number integer range. Supply bigint for large integer inputs. Use strings for large IDs shared with ordinary JSON clients. The [protoc fixture](../sdk/wire/state.hex) covers integer boundaries, explicit null, false, packed scores and a round baseline in Rust and JS. The PostgreSQL test combines binary and JSON players with a binary observer.
