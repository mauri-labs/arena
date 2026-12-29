# Local Community Host supervision

The regional master is the authority for placement, room reservations, leases,
consent and official results. A Community Host runs one private room in a
separate [worker process](../examples/community.rs). The
[supervisor](../examples/community_supervisor.rs) is the in-process bridge from
the regional master to that worker. Its input is a trusted allocation assembled
by the master. Public room requests receive scope and generation checks before
the master submits a typed worker command.

## Start and stop

1. Place both owner and standby through the regional allocator. Persist their
   reservations, the active snapshot and the owner lease.
2. Assemble the allocation with the actual one-room demand, the verified local
   release's component and SHA-256, and the confirmed consent deadline. Start
   the worker using the absolute path of the built Community Host example.
   Keep one handle per room under the master's room mutation gate.
3. The supervisor verifies the exact snapshot and lease from the scoped store,
   the selected host's scope, consent and reserved quota, and the component
   digest. Its child receives just one bounded quota slice and a room-specific
   command set for WASM init, advance, view and checkpoint. The child starts
   with a cleared environment, a private temporary directory and binary pipes.
4. Deliver consent revocation and any loss of lease, generation or event-stream
   continuity to the worker with its invalidation signal. Await stop before
   installing a replacement. The supervisor cancels in-flight IPC, kills and
   reaps the child. It also watches for process exit and arms a one-shot timer
   for the earliest lease, consent, room envelope or process lifetime deadline.
   The worker receives zero idle state probes.

The bridge bounds controls and checkpoints to 64 KiB each and rules components
to 8 MiB. It admits one in-flight command and one queued command per worker.
Per-room bandwidth is charged against the worker's token bucket. The reservation
must cover the maximum WASM linear memory during restore and the bounded frame
buffers. The WASM host uses its pinned fuel and linear-memory limits. These are
application-level resource budgets. Whole-process RSS and OS sandbox policy
remain deployment work.

## Fenced handoff

The master requests a checkpoint at a known journal cursor. The supervisor
reads and verifies the returned bytes and exits the old generation at the end
of that command, before processing any queued command. The master persists
the checkpoint metadata, advances the durable lease through the authority
coordinator and commits the new owner's room snapshot. The master starts the
new worker with the same verified release, initializes it with the same match
configuration and passes the checkpoint receipt to the supervisor's handoff
restore operation. Restore checks the exact durable record, same scope, room,
issuer and run, adjacent generation, previous owner, cursor and WASM digest.
The master exposes the successor only after restore returns successfully.

The local handoff keeps the bounded bytes in the master until the successor
restores. The file store preserves checkpoint metadata and the lease fence.
A master restart without the bytes requires freezing the room. Recovery across
a master restart needs durable checkpoint bytes and a replayable journal.

## Local verification

Use stable Rust with the `wasm32-wasip2` target installed. Use the rustup
toolchain shims for both Cargo and rustc. From the Arena root:

```sh
export DG_AUTO_PUBLISH=0
export PATH="$HOME/.cargo/bin:$PATH"
rustup target add --toolchain stable wasm32-wasip2
rustup run stable cargo build --locked --release --target wasm32-wasip2 \
  --manifest-path examples/tic-tac-toe/Cargo.toml \
  --target-dir examples/tic-tac-toe/target
rustup run stable cargo build --locked --example community
rustup run stable cargo test --locked --test community_supervisor
```

The tests use the real Tic-Tac-Toe component and a temporary file store.
They verify real quota reservation, play through a move, compare the full seat
view across checkpoint and restore, reject cross-room commands and old
generations, revoke consent, stop on a loss event and reap an idle child at the
grant deadline. They also reject a changed component digest, forged lease,
oversized reservation and oversized command. This is local process acceptance.
