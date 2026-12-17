# Finite-state rules in TypeScript

Use this compiler for small deterministic games. The [take-away example](https://github.com/mauri-labs/arena/blob/main/examples/take-away/rules.ts) defines legal moves per seat, a public projection, a turn timeout and a winner.

From the Arena root with Node 24 and stable Rust, run

```sh
rustup target add wasm32-wasip2
tsc -p sdk/typescript
node sdk/typescript/build.mjs examples/take-away/rules.ts /tmp/rules.wasm
```

Type checking is optional and requires TypeScript 5.7 or newer. Node strips types during the build. Only build trusted modules, since imports run locally with your permissions. The output runs under the MessagePack guest ABI (`mauri:match-rules@1.0.0`). Deploy alongside your own client with equal minimum and maximum seats matching `players`, zero tick and snapshot rates, checkpoint recovery and schema 1.

Export a default game via `defineGame`. Use pure callbacks and plain JSON-shaped values. The compiler explores all reachable moves and timeouts twice and checks repeatability. Keep each row under 8 KiB and the graph within 4096 states. Compiled state rows are MessagePack. The guest ABI matches `mauri:match-rules@1.0.0` with MessagePack `list<u8>` for map reads, init, events, view, save and restore. For large boards, arbitrary input, random deals or continuous simulation use the [Rust SDK](../rust/src/lib.rs).

Play starts when all seats are online. Send `{action:"take1"}` to select a named transition. Missing moves have no effect. Each transition resets the optional timeout. The runtime adds `ready` and `deadlineMs` to each view. Return null from result until the game ends. State indices in checkpoints belong to the exact compiled release.

For typed transport, copy [the sample wire schema](https://github.com/mauri-labs/arena/blob/main/examples/take-away/wire-schema.json) into multiplayer.wireSchema for the take-away release. Adapt it to your fields for other games.
