# Running games without a portal session

Activate a game release and set MAURI_LOBBY_ORIGIN to the public HTTPS base serving Arena. Local HTTP also works. That origin remains the HTTP gateway for `/lobby` and `/ws/{uuid}`. List enabled game IDs in MAURI_LOBBY_GAMES, separated by commas. Forward OPTIONS, POST and WebSocket upgrades on the gateway. Apply admission rate limits at the edge. MAURI_LOBBY_MAX_ROOMS defaults to 1024 per game including retained matches.

## Admission

POST to `/lobby` with `Content-Type: application/msgpack` and camelCase fields `game`, `action` and the table below. Responses use the same encoding. List a game in `MAURI_LOBBY_JSON_GAMES` to accept and return `application/json` instead. For example, a JSON create body is `{"game":"quiz","action":"create","seats":2}`. Share only the returned room code. Keep member and ticket private.

| Action | Additional fields | Effect |
|---|---|---|
| quick | optional seats | Join the oldest compatible public queue or start one |
| create | optional seats | Open an invitation room |
| join | code | Take a free seat |
| poll | code, member | Check readiness or renew access |
| cancel | code, member | Close a waiting room |
| rematch | code, member | Request the successor room after completion |
| bot | none | Start a two-seat game with rules controlling config.botSeat |
| watch | code | Request read-only access |

Joining indicates readiness. Save the latest code and member and poll while waiting. Waiting rooms expire after ten minutes and matched rooms after 24 hours. This queue has no skill ranking or persistent parties. Standalone results skip world callbacks. See [providers](providers.md) for external allocation and optional result delivery.

## Transport

With no `MAURI_WT_*` variables set, matches use WebSocket through the existing HTTP gateway. Lobby context includes `wsUrl` under that gateway. Never put user credentials in the URL.

Optional HTTP/3 direct match transport is a separate UDP listener. Configure all of `MAURI_WT_BIND` (fixed socket address), `MAURI_WT_CERT` and `MAURI_WT_KEY` (PEM paths), `MAURI_WT_ORIGIN` (exact trusted HTTPS browser Origin or HTTP on loopback), and `MAURI_WT_ENDPOINT` (exact direct HTTPS origin, no trailing slash). Any partial or malformed `MAURI_WT_*` set fails closed. `MAURI_WT_PIN` is optional standard Base64 of a DER SHA-256 certificate hash and is allowed only for a loopback `MAURI_WT_ENDPOINT` (short-lived P-256 certificates).

When enabled, lobby context also includes `wtUrl` as `https://host:assigned-port/wt/{uuid}` and optional `wtPin`. The client prefers a reliable bidirectional WebTransport stream, negotiates the wire codec before the ticket, and falls back to the gateway WebSocket if WebTransport is unsupported or stream and codec negotiation fails or exceeds 1.8 seconds. Direct failures cool down for 60 seconds before another attempt.

`MAURI_WT_SHARDS` sets 1–32 consecutive UDP listeners (default 1), starting
at the bind port and advertised HTTPS port respectively. Expose the entire
UDP range. The port offset equals the first 64 bits of the UUID in network
order modulo the listener count. The listener checks both the origin and
the assigned UUID. Keep this configuration stable while matches are live.
`MAURI_WT_RCVBUF` requests bytes per socket (default 4194304, 0 for OS default).
One current-thread Tokio runtime drives each listener. A bind failure stops
startup. Keep the returned endpoint guards alive until service shutdown.

`MAURI_SIM_THREADS` configures 1–64 simulation workers, defaulting to available
parallelism capped at four. The low 64 bits of the UUID select a fixed worker.
The main runtime coordinates sessions, leases, lobby and persistence.
`MAURI_PIN_THREADS=1` on Linux requires a different allowed logical CPU for each
simulation worker and each endpoint. Workers are assigned first, then listeners.
Default 0 leaves CPU placement to the OS. Pinning does not reserve exclusive CPUs.

For an absolute target such as a paddle position set `multiplayer.inputDelivery`
to `latest` in game.json and request the same option in connectMatch. This
requires binary schemas, positive tick and snapshot rates and streaming saving.
Only the reliable channel can carry control or durable command ordering.
For the independent applied-position acknowledgements see [wire](wire.md).

WebSocket clients offer both subprotocols. Arena pins Protobuf when the active release declares `wireSchema`, otherwise JSON only for games in `MAURI_LOBBY_JSON_GAMES`. See [negotiation](wire.md#websocket-negotiation).

Pin Arena by Git revision and import connectMatch from `@mauri/arena-client/match`, or serve `/sdk/match-v1.js`. Pass the returned context, a refreshContext callback returning fresh context from poll (watch for observers), and onState, onFinished and onStatus handlers. Use sendInput for game commands. The client restores the seat and resends retained commands beyond the current processedAck on reconnect. Dispose the connection when unloading the game.

Enable MAURI_LOBBY_BOTS and MAURI_LOBBY_SPECTATORS separately by game ID. Rules implement bot decisions. Observers receive only the explicit spectatorView projection from seat zero and public events. Never put hidden information in this projection.

Use react and signal with onReaction and onSignal for transient communication. Pass true as the second argument to restrict delivery to teammates. This requires a trusted numeric teams array in match configuration. Signals include ready, help, here, thanks and wait. Events are throttled and do not enter checkpoints.

## Rules and clocks

Use the [Rust helpers](../sdk/rust/src/mechanics.rs) or [finite-state TypeScript compiler](../sdk/typescript/README.md). See the tabletop examples for private information and simultaneous choices.

An event-driven release can set tickHz and snapshotHz to zero. Rust rules can return `Ok(Some(schedule(false, Some(deadline_ms))))` to suspend simulation until input, presence or a one-shot timer. The deadline uses absolute match milliseconds. Reissue the schedule after advancement and restore, keeping deadlines in checkpoints. Timer waits are bounded between 10 ms and 24 hours. Use schedule(false, None) to wait for events and schedule(true, None) to resume configured ticks. The reserved $arena control object leaves the match running. Ordinary outcomes finish it. Connection grace periods and lease maintenance still apply while simulation sleeps.

Choose a [saving strategy](multiplayer-design.md#saving-and-recovery) before publishing a release.
