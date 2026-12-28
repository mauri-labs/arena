# Multiplayer architecture

See [standalone admission, transport and scheduling](standalone.md), the [rules ABI](../wit/rules.wit) and [browser client](../sdk/browser/match-v1.js). Native engine adapters need independent conformance checks.

## Unrated race groups

For random opponents POST to `/unrated/{release}/{count}` with 2–8 seats.
The origin and release must match the configured race. Subscribe once to the
HTTP event stream. Each subscriber receives only its room and own admission
ticket. Closing the stream cancels a waiting place. A deadline of 90 seconds
and an aggregate limit of 256 pending players bound the queue. Two players
use the distributed router and larger groups use the grid.
The standard unrated UI prefers direct. Selecting the server at any seat
prevents peer negotiation. Official matches are outside this router.


[Grid rooms](../src/grid.rs) accept 3–8 seats on the experimental match
service. POST to `/grid/{release}/{count}` for a room and single-use seat
invitations. Connect to `/grid/{release}/{room}` using protocol 1 Protobuf.
Authentication consumes the invitation. Only that socket receives the
private return credential. Keep it out of invitations, logs and peer frames.

[Group control](../src/grid_control.rs) starts on server delivery. After
unanimous consent and connection of every pair of active seats, Arena delegates the 60 Hz
clock to seat 0 at a shared tick. In direct mode the room timer only enforces
deadlines. The owner submits 30 ordered rows per journal batch. Arena checks
the generation, sender, pacing and range. Clients acknowledge applied steps
and report digests every 30 steps. The owner lease lasts three seconds.

On owner loss, yield or expiry, freeze the old generation. Merge matching
journal prefixes from the remaining seats, replay gaps and reassign the
clock to the next connected seat if at least two consenting participants
remain. A link failure can leave the room on server delivery. A returning
socket replays from its confirmed cursor or from zero and cannot submit a
previous socket's recovery report. The original consent is valid for this
room only. After replay the group can negotiate new links with the current
owner. A server choice at start or a later withdrawal disables that transition
for the rest of the race. The recovery window is 90 steps. Rooms expire after ten minutes
in the lobby or thirty minutes in play. Process restart discards the server journal and return grants.
An activated WebRTC mesh can outlive the room. The SDK requires a strict
majority by default. Private unranked games may opt into independent branches
and readmit known devices over authenticated peer links. The larger branch
keeps its history, with lowest occupied seat breaking ties. A restarted
Arena does not adopt that history. No official result follows from it.

## Three independent contracts

1. **Rules ABI.** Arena hosts one isolated Wasm component per match. Init, advance, view, save and restore exchange MessagePack-encoded payloads on the JSON data model, bounded per [rules.wit](../wit/rules.wit). Keep initialization, advancement, per-seat views, checkpoints and restoration small. Put optional gameplay helpers above this interface.
2. **Match protocol.** A client joins a seat, sends commands and receives its view, events and results. Specify transport versions independently of each game's payload version and rules release. Document ordering, acknowledgements, reconnect, resync and terminal outcomes. Use portable values and stable IDs across languages. Keep scene graphs, graphics handles and engine object layouts local.
3. **Platform integration.** A host supplies launch context and optional identity, invitations and result delivery. Separate acquiring a seat from connecting to it. A standalone client must be able to join without an iframe or a particular social provider.

## Client engines

| Client | Integration direction |
|---|---|
| Mauri Engine | First-party Rust adapter. Feed snapshots into simulation and interpolation. Map local input to commands. |
| Canvas, Phaser, Three.js, other Web clients | Shared JS/TS match client with callbacks independent of rendering. |
| Godot | Web bridge to JS first, then a native GDScript or C# transport if needed. |
| Unity | Web bridge to JS first, then a native C# transport if needed. |

For Engine games, share portable simulation code between the client and server rules when it builds for the rules target. Keep graphics, sound and input on the client. Verify each shared module on the actual Wasm target. A Unity or Godot client can use separately authored Wasm rules. Games requiring their own dedicated engine process can use an external server.

## Match mechanics

Support event-driven turns, fixed-step simulation and games that switch between them. Use one clock and ordered command stream. Wake idle turns on input or deadlines. Make snapshot frequency independent of simulation frequency. Preserve deadlines, state version and random generator state across recovery.

Provide opt-in helpers for turns, simultaneous choices, phases, rounds, timers, teams, scoring and reproducible randomness. Keep game-specific victory rules, bot decisions and physics in the game. Add collection helpers only after examples demonstrate reuse. Expose public, team and private views by projecting authoritative state per recipient. Spectators receive an explicit spectator view.

Begin with quick match, private rooms, invitation codes, readiness, reconnect and rematch. Match reactions and team signals are transient events with audience and lifetime. Hosts own persistent friendships, communication preferences, moderation policy and message history.

## Acceptance

Use the same rules release for an Engine client and a plain Web client in one match. Test joining, ordering, private views, disconnect, recovery, final score and rematch. Keep language-neutral fixtures for every supported protocol version. Add Unity and Godot to the supported matrix only after real exported clients pass these checks.

[External allocation and result delivery](providers.md) are optional server integrations.

## Local bot sessions

Run `bun sdk/browser/build-local.mjs component.wasm client` after compiling the normal match-rules v1 component. Ship the three generated browser assets together. The extractor accepts a single self-contained core reactor. Components requiring host imports such as server map reads cannot run in this adapter. Only ship rules safe to distribute publicly.

Use `await localBot({tickHz,firstSeat})` from the generated local.js. Supply the returned context to `connectWithDiagnostics(connectMatch,options)`. The default asset is adjacent rules.wasm. Each match gets a new instance, seed, seat 0 and a bot at seat 1. The same init/advance/view ABI drives turn-based games (0 Hz), timers and fixed-step simulation. Hidden tabs pause. There is no ticket, persistence, spectator service or trusted result. Local play requires the client assets to have loaded. No socket fallback occurs on failure.

The optional stats=1 overlay reports browser frame cadence, observed tick progression and input acknowledgement latency. HTTP RTT is a separate uncached HEAD probe on the selected host, including HTTP overhead. Δ RTT is the absolute difference between consecutive probes. Neither measures one-way delay. The overlay helper is a licensed snapshot of Engine web/diagnostics.js.

## Regional routing (design only)

Today there is one deployment. Keep matchmaking and invitations global. A future lobby can rank healthy compatible regions by the highest measured player RTT, then capacity. Select once when forming the match. Store region, owner and immutable release with the match. Return the selected wsUrl in the existing context. Rejoins, spectators and renewed tickets resolve the same assignment. A region must have the pinned rules before accepting a match. Drain existing games during maintenance. Never silently move live state or convert a ranked match into local practice. Local bots bypass region selection entirely.

## Saving and recovery

Set multiplayer.saving in game.json. The CLI includes it in the immutable release.
The following example suits a fast unranked game.

```json
{
  "recovery": "checkpoint",
  "checkpointSchema": 1,
  "saving": { "strategy": "periodic", "intervalMs": 1000 }
}
```

| strategy | Capture and publication |
| --- | --- |
| none | No intermediate saves. Use recovery abort and omit checkpointSchema. An owner crash aborts the match. |
| periodic | Capture during active play every intervalMs (50–60000), on suspension and on changes while idle. Views stream immediately. |
| on-turn | Capture after each event batch, including commands, presence and timers. Publish after commit. Suitable when an input represents a turn. |
| on-event | Stream views and capture when the rules explicitly mark a milestone. Use this for multi-command turns, rounds and custom boundaries. |
| strict | Capture every simulation advance, including autonomous ticks. Publish only committed images. Budget for the extra writes and frames. |

All recoverable strategies require recovery checkpoint and a positive
checkpointSchema. Implement save and restore for the complete deterministic
state, including random state, turn, timers and private information. Ranked
matches require recovery and override the strategy to strict. Without saving,
abort selects none. Older checkpoint releases default to periodic at 250 ms
when both rates are at least 10 Hz and on-turn otherwise.

### Marking a milestone

In Rust return the following from advance at a round boundary.

```rust
return Ok(Some(dg_match_sdk::mechanics::checkpoint(true, None)));
```

The equivalent nonterminal rules response is
`{"$arena":{"checkpoint":true,"realtime":true,"wakeAtMs":null}}`.
Choose realtime and the next absolute timer just as for schedule. For a
sleeping turn game use checkpoint(false, next_deadline). Only trusted rules
can mark a save. A marker requests capture under any recoverable strategy.
Local practice ignores persistence markers. Its browser loop uses the configured
tick rate and does not implement server timer scheduling.

All recoverable matches also capture initial state. Streaming policies flush
on suspension. A safety image is requested after 256 new inputs from any seat
since capture, even without a milestone. Terminal results always commit before
publication, including none. Use the committed result for rewards.

### Ownership, latency and failure

Each match keeps one asynchronous write in flight and at most one newer full
image. A newer image can supersede an unpublished one, even in strict mode.
This is snapshot recovery, not an audit log. Each transaction checks the owner
lease. Finalization drains earlier writes. Independent transactions isolate
row locks and avoid coordinating all rooms for a synchronous dump.

The [wire contract](wire.md) separates processedAck from durable ack. Streaming
views can roll back after a crash. The configured interval is a target, not a
maximum rollback bound. A stalled database can delay recovery, exhaust client
replay space or cause loss of ownership. Never use a live frame as proof of an
award. No SQL migration is required.
