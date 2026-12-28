# Measuring typed match frames

See the [wire contract](../wire.md) for the current format. Generate the exact Pong schema with `bun cli/match.mjs proto examples/tele-pong`.

Run `bun docs/compact/measure.mjs https://your-arena.example` against a test server with tele-pong bot admission enabled. This creates one bot match, samples state packets and leaves. The report separates schema overhead, first state, later states and equivalent JSON payloads. Counts exclude WebSocket, TLS and network headers. Compare identical game releases and stages when assessing changes.
