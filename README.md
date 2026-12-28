# Arena

[Run the disposable recovery and tabletop checks](docs/local-recovery.md)

A Rust multiplayer host for WebAssembly game rules. Each match runs an isolated component. PostgreSQL stores coordination and recovery data. S3-compatible storage holds versioned game assets.

For experimental player hosting see [private two-player rooms](docs/distributed.md).

Start with [standalone multiplayer](docs/standalone.md) and the [TypeScript rules example](sdk/typescript/README.md).

[Обслуживание матчей и восстановление](docs/housekeeping.md)

## Build and test

Use stable Rust, Node 24 and PostgreSQL 17 for integration tests.

```sh
rustup target add wasm32-wasip2
for game in tutorial-map tele-pong; do
  cargo build --locked --release --target wasm32-wasip2 --manifest-path examples/$game/Cargo.toml
  cargo test --locked --manifest-path examples/$game/Cargo.toml
done
cargo test --locked --all-targets
docker build -f deploy/Dockerfile .
```

Set MAURI_MATCH_TEST_DATABASE_URL to a disposable PostgreSQL database to exercise persistence. See the [CI workflow](.github/workflows/test.yml).

## Integration

The [WIT interface](wit/rules.wit) owns the rules ABI. Implement the [Rust Game trait](sdk/rust/src/lib.rs), export your rules and use the [browser SDK](sdk/browser/match-v1.js). The [tutorial](examples/tutorial-map) demonstrates per-seat views and checkpoint recovery.

Run the host with DATABASE_URL, MAURI_ADMIN_TOKEN, MAURI_TICKET_SECRET, MAURI_CLUB_URL (application callback base), S3_ENDPOINT, S3_BUCKET, S3_READ_KEY, S3_READ_SECRET, S3_WRITE_KEY and S3_WRITE_SECRET. Configure separate application and publishing credentials with MAURI_CLUB_TOKEN and MAURI_PUBLISH_TOKEN. Use a private network for the host. The default listener is 127.0.0.1:18841.

## Engine compatibility

Run `scripts/check-engine.sh /path/to/engine` with a checkout of [Engine](https://github.com/mauri-labs/engine). The tutorial emits two real seat views across a move and checkpoint restore. Engine consumes replay schema v1 and checks interpolation. The test runs natively. Arena itself has no renderer dependency.

MIT licensed. See [LICENSE](LICENSE).

## CLI

Use Bun 1.5.0. Create a game with `bun cli/match.mjs new ./my-game`. The generated project contains its own SDK and WIT files. Local previews require Docker Compose, AWS CLI, OpenSSL and Rust with wasm32-wasip2. Run `bun cli/match.mjs dev ./my-game` to launch one.

## Design roadmap

See the [multiplayer architecture](docs/multiplayer-design.md) for planned client adapters, reusable rules and host integration.

[Four playable reference games](examples/tabletop/README.md) · [Godot and Unity Web bridge samples](examples/web-bridges/README.md)

See [saving strategies and recovery](docs/multiplayer-design.md#saving-and-recovery) and [input acknowledgements](docs/wire.md#two-cumulative-input-cursors).

## Host boundary

[Multiplayer SDK](https://github.com/mauri-labs/multiplayer-sdk) owns the
execution step, Wasm isolation, checkpoint scheduling, metrics, wire formats,
author tools and clients. Arena owns match orchestration, PostgreSQL fencing,
release storage, lobby and delivery. Universe runs separately. The sdk and wit
trees are verified exports for offline CLI templates. Use multiplayer.rev and
scripts/sync-sdk.sh to update them. No Git submodules are required.

For a single host, set MAURI_ARTIFACT_DIR to an existing absolute directory on a
persistent private volume instead of configuring primary S3 credentials.
The same service identity reads and writes content-addressed objects. Back up
the directory together with PostgreSQL. Use shared storage for multiple hosts.

### Local 2D integration

The sibling Engine repository provides `ARENA_TABLETOP=1 bash qa/arena-recovery.sh` from the Engine root. It starts an isolated disposable PostgreSQL container on loopback, runs WebSocket lifecycle and crash recovery, checks Engine replay and plays the tabletop fixtures through the local server. It requires a local `postgres:17-alpine` image, Docker, psql, the WASI and browser targets and Chrome. First-party acceptance uses Protobuf v1. The optional mixed-format developer fixture in `examples/tabletop/acceptance.mjs` runs only when the server and runner explicitly opt in for that game.
