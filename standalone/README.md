# Embedded private rooms

This Rust library compiles the Arena distributed and grid handlers without the database or account services. Bind one private IPv4 interface per room. The caller provides a fresh TLS identity and an exact game origin. Only the WebSocket upgrade for the allocated room is reachable over the network. Room allocation runs inside the process. Never log the returned admission data, which includes every seat ticket.

Dropping Host shuts down the runtime and its connections. The host must remain running throughout the match. The room cannot issue official results. Run `cargo test --locked --manifest-path standalone/Cargo.toml` to check the same protocol and authority tests as the service.
