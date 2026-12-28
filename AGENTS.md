
## Release policy

Until the first Mauri portal beta, use pinned Git revisions for development. Keep existing releases. Do not publish new public packages or create release tags that trigger publication. Source changes, tests and ordinary commits may continue. Keep this project independently buildable and verify affected consumer contracts.

Follow [the multiplayer design](docs/multiplayer-design.md). Keep the match protocol independent of rendering, account providers and the host UI. Distinguish tested integrations from planned adapters.

Edit shared code in mauri-labs/multiplayer-sdk. The sdk and wit directories
are pinned exports for offline authoring and examples. Change multiplayer.rev
and both Cargo dependencies together, then run bash scripts/sync-sdk.sh update.
Keep registry, hosting, lobby, admission and result delivery here. Never depend
on a running Universe for standalone matches.

Before first launch, replace contracts in place across clients, servers, tests and docs. Remove previous formats, aliases and migration readers. Match sessions use protocol 1 only. First-party games require Protobuf. Arena developers may explicitly negotiate JSON. Preserve WebTransport and WebSocket for server connections. For approved unrated races of 2–8 players, including random matching, prefer WebRTC DataChannel with Protobuf v1. Default the race UI to direct without another prompt. Only exchange SDP or ICE if every seat has selected direct. Use Arena on a server selection, withdrawal or failure. Explicitly hosted standalone races may instead use direct pinned TLS WebSocket with Protobuf v1, without Arena. Use Bonjour DNS-SD only for discovery. Stop the standalone race on disconnect. Ranked and official results stay server-controlled. Peer transport grants no authority or rewards. Revisit compatibility after launch.

## No polling

Never poll for state changes or work, including long polling, sleep-and-read loops, periodic reconciliation or fallback polling during outages. This applies to clients, servers, SDKs, games and background workers. Treat existing polling as a defect.

Subscribe before taking a snapshot. Use owner events or local notifications, replay from a cursor or resync once after a detected gap. Fail closed when permissions are uncertain. Schedule one-shot actions for known deadlines. Keepalives and simulation ticks must not trigger state queries. Verify zero idle probes, recovery after a lost final event and restart.
