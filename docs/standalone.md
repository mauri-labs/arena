# Running games without a portal session

Activate a game release and set DG_LOBBY_ORIGIN to the public HTTPS base serving Arena. Local HTTP also works. That origin remains the HTTP gateway for `/lobby` and `/ws/{uuid}`. List enabled game IDs in DG_LOBBY_GAMES, separated by commas. Forward OPTIONS, POST and WebSocket upgrades on the gateway. Apply admission rate limits at the edge. DG_LOBBY_MAX_ROOMS defaults to 1024 per game including retained matches.

## Admission

POST JSON to `/lobby` with `game`, `action` and the fields below. For example, send `{"game":"quiz","action":"create","seats":2}`. Share only the returned room code. Keep member and ticket private.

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

With no `DG_WT_*` variables set, matches use WebSocket through the existing HTTP gateway. Lobby context includes `wsUrl` under that gateway. Never put user credentials in the URL.

Optional HTTP/3 direct match transport is a separate UDP listener. Configure all of `DG_WT_BIND` (fixed socket address), `DG_WT_CERT` and `DG_WT_KEY` (PEM paths), `DG_WT_ORIGIN` (exact trusted HTTPS browser Origin or HTTP on loopback), and `DG_WT_ENDPOINT` (exact direct HTTPS origin, no trailing slash). Any partial or malformed `DG_WT_*` set fails closed. `DG_WT_PIN` is optional standard Base64 of a DER SHA-256 certificate hash and is allowed only for a loopback `DG_WT_ENDPOINT` (short-lived P-256 certificates).

When enabled, lobby context also includes `wtUrl` as `{DG_WT_ENDPOINT}/wt/{uuid}` and optional `wtPin`. The client prefers a reliable bidirectional WebTransport stream, negotiates the wire codec before the ticket, and falls back to the gateway WebSocket if WebTransport is unsupported or stream and codec negotiation fails or exceeds 1.8 seconds. Direct failures cool down for 60 seconds before another attempt.

The browser prefers [Protobuf and negotiates JSON fallback](wire.md).

Pin Arena by Git revision and import connectMatch from `@mauri/arena-client/match`, or serve `/sdk/match-v1.js`. Pass the returned context, a refreshContext callback returning fresh context from poll (watch for observers), and onState, onFinished and onStatus handlers. Use sendInput for game commands. The client restores the seat and resends retained commands beyond the current processedAck on reconnect. Dispose the connection when unloading the game.

Enable DG_LOBBY_BOTS and DG_LOBBY_SPECTATORS separately by game ID. Rules implement bot decisions. Observers receive only the explicit spectatorView projection from seat zero and public events. Never put hidden information in this projection.

Use react and signal with onReaction and onSignal for transient communication. Pass true as the second argument to restrict delivery to teammates. This requires a trusted numeric teams array in match configuration. Signals include ready, help, here, thanks and wait. Events are throttled and do not enter checkpoints.

## Rules and clocks

Use the [Rust helpers](../sdk/rust/src/mechanics.rs) or [finite-state TypeScript compiler](../sdk/typescript/README.md). See the tabletop examples for private information and simultaneous choices.

An event-driven release can set tickHz and snapshotHz to zero. Rust rules can return `Ok(Some(schedule(false, Some(deadline_ms))))` to suspend simulation until input, presence or a one-shot timer. The deadline uses absolute match milliseconds. Reissue the schedule after advancement and restore, keeping deadlines in checkpoints. Timer waits are bounded between 10 ms and 24 hours. Use schedule(false, None) to wait for events and schedule(true, None) to resume configured ticks. The reserved $arena control object leaves the match running. Ordinary outcomes finish it. Connection grace periods and lease maintenance still apply while simulation sleeps.

Choose a [saving strategy](multiplayer-design.md#saving-and-recovery) before publishing a release.
