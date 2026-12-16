
## Release policy

Until the first Mauri portal beta, use pinned Git revisions for development. Keep existing releases. Do not publish new public packages or create release tags that trigger publication. Source changes, tests and ordinary commits may continue. Keep this project independently buildable and verify affected consumer contracts.

Follow [the multiplayer design](docs/multiplayer-design.md). Keep the match protocol independent of rendering, account providers and the host UI. Distinguish tested integrations from planned adapters.

Edit shared code in mauri-labs/multiplayer-sdk. The sdk and wit directories
are pinned exports for offline authoring and examples. Change multiplayer.rev
and both Cargo dependencies together, then run bash scripts/sync-sdk.sh update.
Keep registry, hosting, lobby, admission and result delivery here. Never depend
on a running Universe for standalone matches.

Before first launch, replace contracts in place across clients, servers, tests and docs. Remove previous formats, aliases and migration readers. Match sessions use protocol 1 only. First-party games require Protobuf. Arena developers may explicitly negotiate JSON. Preserve WebTransport and WebSocket. Revisit compatibility after launch.
