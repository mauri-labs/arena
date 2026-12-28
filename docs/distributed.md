# Private two-player rooms

The optional router delegates the order of input pairs to one player. Both
browsers simulate the same public state. Arena validates admission, binds each
connection to one seat, fences generations and forwards the simulation stream only in relay mode. The regular server-authoritative
match lifecycle and its transports are unchanged.

## Run on loopback

Use the exact game origin without a trailing slash and the same build identifier
as the client. The standalone example mounts the same router as the service.

```sh
MAURI_DUEL_ORIGIN=http://127.0.0.1:4178 \
MAURI_DUEL_RELEASE=local-test \
MAURI_DUEL_PORT=4180 cargo run --locked --example duel
cargo test --locked --all-targets
```

The main binary registers the routes only when `MAURI_DUEL_ORIGIN` is
set and requires `MAURI_DUEL_RELEASE` in that case. It retains its normal
database and registry requirements. The example binds only to 127.0.0.1.
Keep this test router isolated. Origin checks restrict browsers. Scripts
outside a browser can supply their own origin. Public deployment needs
authenticated admission, creation quotas, TLS and a routing strategy.

## Admission and lifetime

1. POST `/distributed/{release}` with the configured Origin and no body.
   The no-store response contains a random room ID, creator ticket and invite.
   Give the invite only to the second player via a private channel.
2. Open `/distributed/{release}/{room}` with the same Origin and WebSocket
   subprotocol `arena.protobuf.v1`. Send one binary auth frame under protocol 1
   within five seconds. Tickets are single-use. Keep them out of paths and logs.
3. Arena sends schema then seat. Each game sends `ready` after loading,
   or `ready-direct` after explicit consent to reveal network addresses.
   Only these two ready signals may attach a one-shot cost in the existing
   optional field `tick` (1–10000). A missing measurement is allowed. Zero,
   overflow and duplicate ready messages fail admission. The server binds
   each sample to its authenticated seat. At generation 1, tick 0, choose
   seat 1 only with two samples and a saving strictly above 3 units and
   15% of seat 0's cost. Otherwise choose seat 0. This self-report grants
   sequencing only and never authorizes ranked play. Both clients see
   the same ordered input stream. Only two direct opt-ins enable `direct`.
4. Only while authorized, forward `rtc:offer:` from seat 0, `rtc:answer:`
   from seat 1 and `rtc:ice:` between them. SDP is raw text, candidate
   fields use URI encoding. Bound each signal to 12,000 bytes and each
   sender to 64 negotiation signals. Do not log any of these messages.
   `relay` withdraws both sides for this room. Discard late candidates.
   If either client declines, skip all address exchange.
5. Until both seats signal `linked`, relay mode checks ownership,
   generation, monotonic sequence and tick, rate and the last 64 inputs
   per seat. An unchanged pair may refer to its predecessor with `same`.
6. On mutual link readiness, send `peer` with generation and last committed
   tick. Discard in-flight relay inputs and states. The host now sends
   ordered steps directly over RTC. The guest sends a cursor `checkpoint`
   every 30 steps. Arena validates the guest, generation, increasing tick
   and rate, updates a constant-time offset, and forwards the cursor to
   the owner. No per-tick publication or validation occurs on the server.
7. For direct handoff, freeze the owner at `pass`. Both seats receive the
   same tick. Only the guest can acknowledge it with `take`. Fence the old
   generation before assigning a new one. In relay mode use `yield`.
8. Downgrade an established route with `relay` carrying the last checkpoint.
   The owner declares its `resume` frontier and replays at most 240 steps.
   These steps have no server input history. They are bounded, untrusted,
   and checked against local history by the clients. Resume ordinary
   control validation beyond the replay frontier.
   After that suffix, both live controls must occur in their own seat's
   bounded history. The number of earlier ICE messages is irrelevant.
9. A direct disconnect ends the room and requests isolated play for the
   survivor. In relay mode notify departure and reassign a lost owner at
   the last committed step. Clients may opt in to continuing locally after
   loss of the whole coordinator. This never authorizes a shared result.
   The old room cannot be rejoined. A fresh peer session on a surviving
   local branch is outside Arena and never restores a ticket. The owner lease is four seconds, guest timeout and
   finish grace are eight seconds. Restart clears the registry.

A process holds at most 128 rooms and 384 upgraded sockets. Lobby expiry is
10 minutes and play is limited to 30 minutes. Each writer has 96 slots.
Gameplay packets are limited to 1024 bytes, signaling envelopes to 12,256 bytes.
Allow 180 inbound frames per socket per
one-second window. No database reads, remote state queries or polling run
on the tick path. All rooms share a process-local registry lock. This is a
small pilot without horizontal failover or throughput guarantees.

See [router](../src/distributed.rs), [wire contract](../src/distributed/wire.rs)
and [socket acceptance](../tests/distributed.rs).
