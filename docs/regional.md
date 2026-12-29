# Isolated regional room master (M4–M6)

The M4–M6 regional room master is the opt-in contract exported as `mauri_match_service::regional`. Canonical types and traits live in [`src/regional.rs`](../src/regional.rs). Durable I/O, leases, NATS, placement, registry and trust live beside it:

| Path | Role |
|---|---|
| [`src/regional/store.rs`](../src/regional/store.rs) | `FileScopedStore` |
| [`src/regional/authority.rs`](../src/regional/authority.rs) | `LeaseCoordinator` |
| [`src/regional/bus.rs`](../src/regional/bus.rs) | `NatsBus` |
| [`src/regional/placement.rs`](../src/regional/placement.rs) | `LatencyAllocator` |
| [`src/regional/registry.rs`](../src/regional/registry.rs) | `HostRegistry` |
| [`src/regional/trust.rs`](../src/regional/trust.rs) | `GrantVerifier`, `ResultTrustValidator` |

The loopback operator example is [`examples/regional.rs`](../examples/regional.rs) and [`examples/regional/api.rs`](../examples/regional/api.rs). It places rooms on consented hosts, fences a single owner, and publishes NATS events only after durable scoped state is committed.

Production match serving stays on [`src/main.rs`](../src/main.rs), [`src/matches*`](../src/matches.rs), [`sql/matches.sql`](../sql/matches.sql), [`src/distributed.rs`](../src/distributed.rs), [`src/providers.rs`](../src/providers.rs) and the main PostgreSQL database. Those paths keep their current admission, persistence and result delivery. The production binary does not read regional keys, mount regional routes or start NATS. This checkout documents an isolated local service. It does not record a production deployment of the regional master.

## Isolation boundary

Treat the module as an opt-in example service. Start it only with the regional environment keys below, a temporary data directory and a loopback NATS URL.

| Surface | Regional master | Production |
|---|---|---|
| Code | `src/regional.rs`, `src/regional/*`, `examples/regional*` | `src/main.rs`, `src/matches*`, `src/distributed.rs`, `src/providers.rs` |
| Schema | isolated `MAURI_REGIONAL_DATA_DIR` (`FileScopedStore`) | `sql/matches.sql` and the main database |
| Bus | local NATS subjects under `arena.regional.v1` | existing match transports |
| Results | official regional ledger in this module | match result outbox and providers |

`MAX_ROOMS` is 128, matching the distributed room master. Each process stays inside that bound. Keep deploy scripts, provider tokens, production `DATABASE_URL` and shared volumes outside this exercise.

## Arena tiers

Hosts and rooms belong to one of four tiers:

| Tier | Wire value | Community consent | Ratings |
|---|---|---|---|
| Player | `player` | no | no |
| Community | `community` | required | no |
| Dedicated | `dedicated` | no | no |
| Official | `official` | no | trusted official only |

`ArenaTier::requires_community_consent` is true only for `community`. `ArenaTier::accepts_ratings` is true only for `official`. Placement matches host tier to the requested room tier.

## Operator registry and public redaction

`HostRecord` is the operator-only registry entry. It holds the host id, tier, latency group, internal `endpoint`, quotas, usage, eligibility, optional community consent and `group_rtt_ms`. The endpoint stays inside that type: length 1–256, and it must not contain `*` or `>`. Persistence may serialize the full record. Public views, snapshots and published control payloads omit it.

`HostRecord::public_view` returns `PublicHostView` with `id`, `tier`, `latency_group` and `eligible`. Serialized public views omit `endpoint`, quotas, usage, consent, `group_rtt_ms` and every other operator field.

`RoomSnapshot` is the public room projection. It carries `room`, `tier`, `phase`, `envelope`, `owner`, `standby`, `latency_group` and `journal_cursor`. Snapshots expose host ids. They never include an address book.

`HostRegistry` is the in-process operator table. `register`, `grant_consent` and `revoke_consent` mutate it. Operator registry access requires capability `operator_registry` in the library grant table. The example HTTP surface authorizes mutations with header `X-Operator-Key` equal to `MAURI_REGIONAL_OPERATOR_KEY`. Keep that key local to the temporary run.

## Community consent

Community hosts need an explicit `CommunityConsent` bound to the same host and scope. `CommunityConsent::issue` requires a non-zero `granted_unix_ms`. Consent is active while `revoked_unix_ms` is unset. `HostRecord::validate` checks that community consent exists, matches the host id and is active. `HostRegistry::eligible_hosts` also requires the consent scope to match the placement scope.

Revocation is immediate. `revoke` records `revoked_unix_ms` and later `require_active` returns `consent_revoked`. A host whose consent is missing or bound to another host or scope returns `consent_required`. `HostRegistry::revoke_consent` marks the host ineligible and flags owned or standby rooms for fenced transfer. The example persists the revoked consent, then transfers or freezes each affected room.

## Quotas and room cap

Every host declares `ResourceQuotas`:

- `cpu_millis`
- `memory_bytes`
- `bandwidth_bps`
- `rooms`

Each field must be greater than zero. `rooms` must also be at most `MAX_ROOMS` (128). A zero field or a rooms value above the cap returns `invalid_quota`.

`ResourceQuotas::allows` compares current `ResourceUsage` plus `extra_rooms` against those limits. `decide_placement` asks each candidate for one extra room. `LatencyAllocator::allocate` is the reserving path used by the example: it requires remaining cpu, memory, bandwidth and one room for the request demand on both the active host and the standby, then `HostRegistry::reserve` adds that demand. A failed standby reserve rolls the active reservation back. Exhausted quota returns `quota_exceeded`. `HostRegistry::bind_room` and `FileScopedStore::commit_room` both refuse a 129th room with `room_limit`. The process-level cap remains 128 rooms.

## Latency-group placement and standby

`decide_placement` ranks healthy hosts that share the request latency group and tier, pass `HostRecord::validate`, are marked `eligible`, and still have one free room. Hosts in another latency group stay out of the candidate list. A wrong group on a later bind returns `wrong_latency_group`.

`placement::compare_hosts` sorts by `group_rtt_ms` ascending, remaining rooms descending, remaining cpu descending, then host UUID. `decide_placement` and `LatencyAllocator::allocate` both use that order. The first host is the active owner. The second host is the single eligible standby. Active and standby must be distinct; the same id twice returns `duplicate_host`. Fewer than two eligible hosts returns `missing_standby`.

A successful `PlacementDecision` stores `room`, `latency_group`, `active`, `standby` and `generation`. Generation 0 is a fence error. The public snapshot keeps both host ids.

[`docs/multiplayer-design.md`](multiplayer-design.md) still describes regional routing as design only: keep matchmaking global, form the match once, and rank compatible regions by measured RTT then capacity. The regional master is the isolated implementation of that ranking. Rejoins resolve the same assignment. Live state moves only through an explicit transfer or freeze.

## Scoped envelope and durable-before-event

Every stored record and bus event carries a `ScopedEnvelope`:

| Field | Role |
|---|---|
| `issuer` | issuing authority id |
| `scope` | isolation scope |
| `run` | run id |
| `revision` | monotonic write inside one generation |
| `generation` | owner generation |
| `expiry_unix_ms` | absolute expiry |

`revision`, `generation` and `expiry_unix_ms` must be non-zero. `validate` rejects a zero field as `malformed_envelope` and treats `now_unix_ms >= expiry_unix_ms` as `expired_grant`.

`succeeds` requires the same issuer, scope and run. Generation never decreases; a lower generation returns `generation_fence`. Equal generation requires a strictly greater revision. Equal generation with a shorter expiry is `stale_envelope`. A new generation fences the previous owner.

`commit_then_publish` is the async write path:

1. The caller must hold the current presented `OwnerLease` for `host` and `envelope.generation`.
2. Envelope, snapshot and subject bind to the same room, scope, owner and generation. Payload length is 1–65_536 bytes; empty or oversized bodies return `malformed_envelope`.
3. The durable lease from `ScopedStore::load_lease` must still match that owner and generation.
4. `ScopedStore::commit_room` persists the snapshot.
5. `ScopedStore::enqueue_pending` writes an unpublished `PendingEvent`.
6. The durable lease and snapshot are re-read. Only then does `EventBus::publish` send the payload.
7. `ScopedStore::mark_published` records success.

A failed durable commit stops publication. Result submissions keep a separate payload check: empty or oversized result bodies return `untrusted_result`.

Token ids (`IssuerId`, `ScopeId`, `RunId`, `GrantId`, `ConsentId`, `LatencyGroupId`, `IdempotencyKey`) are 1–64 ASCII letters, digits, `-` or `_`. `RoomId` and `HostId` are UUIDs. Tokens never contain `.`, `*`, `>` or spaces.

## FileScopedStore

`FileScopedStore::open` creates an isolated directory tree and reloads JSON records into memory:

```text
{data_dir}/meta.json
{data_dir}/rooms/{scope}/{room}.json
{data_dir}/hosts/{host}.json
{data_dir}/leases/{room}.json
{data_dir}/checkpoints/{room}.json
{data_dir}/consents/{id}.json
{data_dir}/quotas/{host}.json
{data_dir}/idempotency/{key}.json
{data_dir}/outbox/{id}.json
```

Each write uses a temporary file, `sync_all`, rename and a directory `sync_all`. An empty root returns `config_invalid`. I/O and JSON failures return `store_conflict`.

`load_room` is keyed by scope and room. A room committed under `scope-a` is absent under `scope-b`. `commit_room` requires the snapshot envelope to match, accepts a first write until `MAX_ROOMS` stored rooms, and applies `succeeds` on later writes. `commit_host` validates the host, writes the host, quota and optional consent records. Checkpoint and pending-event commits validate digest and envelope shape with clock `0`, so an already-expired envelope can still land as a durable checkpoint or outbox row. `commit_idempotency` stores `(room, generation, revision)` and rejects a repeated key.

`ScopedStore` also loads rooms, hosts, leases and checkpoints, lists unpublished pending events and marks them published. Reopening the same directory restores those records.

## LeaseCoordinator

Ownership reuses the SDK pattern in [`src/distributed.rs`](../src/distributed.rs): `multiplayer_server::authority::Authority` holds one worker, one generation, `prepare` then `commit` on transfer, and a snapshot of the current owner. Distributed rooms give the owner a four-second lease so only that owner expires on the short clock. Regional `OWNER_LEASE_MS` is 4_000 for the same reason.

[`src/grid_control.rs`](../src/grid_control.rs) is the journal pattern: only the coordinator rotates generation, the owner submits a checkpointed journal batch, clients acknowledge applied steps, and owner loss or expiry freezes the old generation before a new owner is elected.

Regional types map those rules as follows:

- `OwnerLease` names `room`, `owner`, `generation` and `expires_unix_ms`. Expiry or a zero field returns `lease_expired`. `require_owner` rejects a different host with `not_owner` and a different generation with `generation_fence`.
- `JournalCheckpoint` names `room`, `envelope`, `cursor` and a 64-character hex `digest_hex`. A malformed digest returns `missing_checkpoint`.
- `BackupTransfer` requires a valid checkpoint for the same room, `from_generation` equal to the lease generation, `to_generation` equal to `from_generation + 1`, checkpoint generation equal to `from_generation`, and a standby distinct from the current owner.
- `Migration` uses the same transfer rules and a future `drain_unix_ms`. A zero or elapsed drain time returns `lease_expired`.

`LeaseCoordinator` implements `AuthorityCoordinator` against one `FileScopedStore`. Mutations serialize on an in-process mutex. `acquire_lease` writes `expires_unix_ms = now + OWNER_LEASE_MS`. A live lease for the same owner and generation is returned as-is. A live lease for another owner at the same generation returns `not_owner`. An expired lease requires a strictly greater generation; reuse of the expired generation returns `generation_fence`. `verify_owner` requires the presented lease to equal the stored live lease. A forged expiry on an otherwise current lease returns `stale_envelope`. `transfer` requires that equality, a matching stored checkpoint, and a valid `BackupTransfer`. The new lease names the standby at generation `+ 1`. A second transfer of the old lease returns `generation_fence`. `revoke` persists `expires_unix_ms = 1` so the generation stays fenced after restart. After transfer or revoke, later envelopes, publishes and checkpoints from the previous generation fail closed.

## NatsBus

`NatsBus::connect` accepts a URL that starts with `nats://` or `tls://` and binds one issuer and one scope. A failed connect or a non-`Connected` client returns `bus_unavailable`.

`subscribe` parses the exact subject, binds it to the bus scope, issues the NATS subscribe and `flush`es before returning. `open_room` then loads the snapshot, so the server has acknowledged the subscription first.

`publish` validates the lease and envelope against the current clock, checks issuer, scope, room and generation, wraps `{envelope, owner, room, payload}` as JSON, publishes, and flushes. Frames above four times the payload bound return `malformed_envelope`. Receivers reject a subject mismatch as `cross_room_subject`, a foreign issuer as `wrong_issuer`, and a closed stream as `bus_unavailable`.

## NATS subject topology

Subjects use prefix `arena.regional.v1` and four channels:

```text
arena.regional.v1.{scope}.{room}.events
arena.regional.v1.{scope}.{room}.control
arena.regional.v1.{scope}.{room}.results
arena.regional.v1.{scope}.{room}.journal
```

`Subject::render` emits exactly six tokens. `Subject::parse` requires `arena`, `regional`, `v1`, a scope token, a room UUID and one of `events`, `control`, `results`, `journal`. Wildcards `*` and `>` return `wildcard_subject`. Extra tokens, a wrong prefix or an unknown channel return `malformed_subject`.

`Subject::bind_room` requires the subject scope and room to match the caller. A different scope returns `wrong_scope`. A different room returns `cross_room_subject`.

## Owner-only publish and cross-room isolation

`EventBus::publish` takes the current `OwnerLease`, the envelope, the subject and the payload. `commit_then_publish` calls `lease.require_owner` and re-checks the stored lease before persist or publish. A non-owner returns `not_owner`. A stale generation returns `generation_fence`.

Subscribers bind one exact subject. They do not subscribe with wildcards and do not read another room’s channel. Cross-room subject use fails closed with `cross_room_subject`.

## Subscribe before snapshot, no polling

[`AGENTS.md`](../AGENTS.md) forbids polling, including sleep-and-read loops, periodic reconciliation and fallback polling during outages.

`open_room` is the open sequence:

1. Bind the subject to the requested room and scope.
2. `EventBus::subscribe` and keep the subscription.
3. `ScopedStore::load_room` for the snapshot.

The snapshot includes `journal_cursor`. Subsequent state arrives as owner events on that subscription. Replay starts from the cursor after a detected gap.

If the final event is lost, reconcile once from the durable snapshot and `journal_cursor`, then continue on the same subscription. Restart repeats subscribe, then snapshot. Schedule one-shot actions at known envelope, grant, consent, lease and drain deadlines. The example schedules a one-shot freeze when `OWNER_LEASE_MS` elapses. Idle rooms issue zero state probes. Keepalives do not query room state.

The lifecycle checks in [`docs/local-recovery.md`](local-recovery.md) lines 8–16 are the local recovery bar: `DG_AUTO_PUBLISH=0`, no production credentials, and recovery after a lost notification or subscription. Regional verification follows the same isolation: temporary data, local services, and confirmation that idle queries do not increase.

## Grants fail closed

A `Grant` binds `id`, `issuer`, `scope`, `room`, `capability`, `expiry_unix_ms` and `revoked`. Capabilities are `join_room`, `host_room`, `publish_events`, `submit_official_result`, `operator_registry` and `backup_transfer`. An unknown capability string returns `unknown_capability`.

`verify_capability` fails closed:

| Condition | Error |
|---|---|
| id missing from the lookup table | `unknown_grant` |
| zero expiry or unreadable JSON | `malformed_grant` |
| `revoked` | `revoked_grant` |
| `now_unix_ms >= expiry_unix_ms` | `expired_grant` |
| issuer mismatch | `wrong_issuer` |
| scope mismatch | `wrong_scope` |
| room mismatch | `wrong_room` |
| capability mismatch | `unknown_capability` |

`GrantTable` treats a missing id as unknown. Revoking an unknown id returns `unknown_grant`. `parse_grant_json` rejects bodies that are not a complete grant.

`GrantVerifier` signs and checks HMAC-SHA256 over issuer, scope, room, run, expiry, id and capability with the issuer key. A wrong-length or unequal MAC returns `malformed_grant`. The signed check also binds `run`. An empty issuer key returns `config_invalid`.

## Official results and idempotency

`OfficialResultSubmission` carries `room`, `idempotency_key`, `envelope`, `trust`, `tier` and `payload`. Trust is `trusted_official` or `private_untrusted`.

Ratings accept a submission only when `accept_for_ratings` succeeds: valid envelope, non-empty payload within 65_536 bytes, `trust == trusted_official` and `tier == official`. Player, community and dedicated results, and any `private_untrusted` result, return `untrusted_result`. Private results stay off the rating path.

`ResultTrustValidator` additionally requires the current owner lease, matching official issuer and scope, and matching run, generation and revision. `commit_durable` writes the idempotency key through `FileScopedStore` after that check. A repeated key returns `duplicate_result`. The same key bound to another room on `commit_idempotency` returns `wrong_room`. Reopening the store keeps the accepted key.

`ResultLedger::commit` is the in-memory path with the same ratings check and duplicate-key rules.

This matches the production rule that the match service owns the result and a private peer cannot grant itself that authority. Regional official results stay inside this module’s ledger.

## Expiry handling

Expiry is absolute unix milliseconds. Validation uses `now_unix_ms >= expiry` (or the lease/drain equivalent) and fails closed:

- envelope `expiry_unix_ms`
- grant `expiry_unix_ms`
- owner lease `expires_unix_ms`
- migration `drain_unix_ms`

Community consent uses explicit revocation rather than a silent timeout. After revoke, placement and `HostRecord::validate` reject the host. One-shot timers fire at the stored deadline. Expiry handling does not poll.

## Environment and config keys

`RegionalConfig::from_env` reads exactly these keys. Any missing key returns `config_missing`. An empty data dir or key, or a NATS URL that starts with neither `nats://` nor `tls://`, returns `config_invalid`.

| Key | Field |
|---|---|
| `MAURI_REGIONAL_DATA_DIR` | isolated store directory |
| `MAURI_REGIONAL_NATS_URL` | NATS URL (`nats://` or `tls://`) |
| `MAURI_REGIONAL_OPERATOR_KEY` | operator registry secret |
| `MAURI_REGIONAL_ISSUER_KEY` | envelope issuer secret |
| `MAURI_REGIONAL_ISSUER_ID` | `IssuerId` |
| `MAURI_REGIONAL_SCOPE` | `ScopeId` |

The example also reads `MAURI_REGIONAL_BIND` (default `127.0.0.1:0`) and refuses a non-loopback bind. Optional `MAURI_REGIONAL_PUBLIC_MANIFEST` and `MAURI_REGIONAL_PUBLIC_SIGNATURE` load a public bootstrap document. The manifest omits operator fields; a secret-looking key or value returns `config_invalid`. `/bootstrap` returns 404 `config_missing` when those files are unset.

Use loopback values for local work, for example `nats://127.0.0.1:4222`. Keep operator and issuer keys local to the temporary run.

## Acceptance procedures

Run from this checkout. Use a clean shell, stable Rust, `DG_AUTO_PUBLISH=0`, a temporary data directory and a local NATS server. Point NATS at loopback. Leave production `DATABASE_URL`, provider credentials and deploy commands unset. Tests in this repository run separately from this document update.

Library contract (no live NATS required for the default set):

```bash
set -eu
export DG_AUTO_PUBLISH=0
cargo +stable test --locked --lib regional
```

That set covers envelope order and fencing, fail-closed grants, wildcard and cross-room subjects, public-view redaction, official-only ratings, duplicate results, consent revocation, standby placement, quota caps, backup-transfer fencing, and `LeaseCoordinator` stale-lease refusal, checkpoint mismatch, duplicate transfer, revoke and restart.

Live `NatsBus` checks stay opt-in. Set `REDLINE_TEST_NATS` to a non-empty value other than `0`. A URL starting with `nats://` or `tls://` uses that listener. Any other opt-in value starts a disposable loopback `nats-server`. Confirm owner publish, exact subscribe flush, and `wrong_issuer` rejection.

Integration checks use disposable directories and the public library API:

```bash
cargo +stable test --locked --test regional
```

Confirm scope isolation, signed-grant admission, durable consent revoke, quota rollback after a failed standby reserve, official-only ratings, idempotency across store reopen, and that store paths stay inside the temporary directory. Empty store roots and non-NATS URLs return `config_invalid`.

Example HTTP checks boot an in-process server with a temporary store:

```bash
cargo +stable test --locked --example regional
```

Confirm operator denial without `X-Operator-Key`, public-view redaction, scoped placement rejection, snapshot host ids without endpoints, checkpointed standby transfer, consent revoke, bounded bodies, and bootstrap shape without secrets.

Live example process, still local:

```bash
set -eu
export DG_AUTO_PUBLISH=0
DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/mauri-regional.XXXXXX")"
export MAURI_REGIONAL_DATA_DIR="$DATA_DIR"
export MAURI_REGIONAL_NATS_URL="nats://127.0.0.1:4222"
export MAURI_REGIONAL_OPERATOR_KEY="local-operator"
export MAURI_REGIONAL_ISSUER_KEY="local-issuer"
export MAURI_REGIONAL_ISSUER_ID="issuer-a"
export MAURI_REGIONAL_SCOPE="scope-a"
# Start a local NATS listener on 127.0.0.1:4222 before this process.
cargo +stable run --locked --example regional
```

The process prints its loopback bind address. Owner-authorized mutations send `X-Operator-Key`. Register two hosts, place a room, read `/rooms/{room}/snapshot` (subscribe, then snapshot), commit a checkpoint, transfer to the standby, revoke community consent, and read `/state` for counters, public hosts, rooms and unpublished pending count. Confirm idle `/state` reads do not run on a timer. Remove the temporary directory when the run ends. Keep production databases, provider endpoints and deployment outside this exercise.

## Operator integration and recovery

`GET /rooms/{room}/events` requires the operator key. The SSE response starts with a committed snapshot and keeps the room subscription open. Revisions advance through updates. A gap triggers a bounded reload. Loss of authority, bus failure or expiry closes the stream. Reopen from a new subscription and snapshot. The separate `/snapshot` route is a single read. At startup the operator examines unpublished records once before admission. Only a current authorized snapshot can be replayed. The service cannot reconstruct a dead worker's private memory from a room record.

Set `MAURI_REGIONAL_LEASE_MS` for longer isolated runs. Accepted values range from 4000 to 3600000 milliseconds. The default is 4000. An additional acquire for the same generation preserves the existing deadline. The process has no background renewal. Size the reservation and the envelope validity for the intended session.

For [voluntary host supervision](community.md) provide absolute paths in `MAURI_REGIONAL_COMMUNITY_WORKER` and `MAURI_REGIONAL_COMMUNITY_WASM` plus the component digest in `MAURI_REGIONAL_COMMUNITY_WASM_SHA256`. Use the server component compiled for `wasm32-wasip2`. The browser module has a different ABI. All three settings are optional as a group. For a local test use a one-room reservation of 64 MiB, 64000000 bits per second and 20000 CPU milliseconds. Register two consented hosts with capacity for this reservation. The operator can submit `init`, `step` and `view` with the current generation to `POST /rooms/{room}/worker`. The transfer path drains the old worker, commits a checkpoint from the worker, fences the old generation and restores the same component under the next owner. Consent revocation stops the affected process. The operator exposes no public arbitrary component upload.

The public bootstrap response preserves the exact JSON bytes signed by the issuer. Its detached Ed25519 signature is hexadecimal in `X-Mauri-Regional-Signature`. The manifest expiry uses Unix seconds. Internal leases and envelopes use milliseconds. A configured client pins the public key separately.

Run `cargo +stable test --locked --test regional_stream --example regional` and the [worker tests](community.md). Verify a local handoff by comparing the full seat view before and after transfer and rejecting the old generation.

## Named known gaps

- `http_grants_unused`: example routes authorize with `X-Operator-Key`. `GrantVerifier` is constructed at boot and is unused on those routes.
- `nats_frame_owner_unchecked`: `NatsBus::publish` does not take a caller host id or call `require_owner`. Receivers return the inner payload and do not compare `frame.owner` to a stored lease.
- `decide_placement_unreserved`: `decide_placement` ranks candidates without reserving quota. Live example placement uses `LatencyAllocator::allocate`.
- `nats_tests_opt_in`: library `NatsBus` tests return immediately unless `REDLINE_TEST_NATS` is set.
- `grant_table_memory`: `GrantTable` and `ResultLedger` stay in process memory. Durable official idempotency is `FileScopedStore` plus `ResultTrustValidator::commit_durable`.
- `registry_process_local`: `HostRegistry` is in-memory. Restart recovery depends on the example reloading host files and rebinding rooms from snapshots.
- `production_unwired`: the match-service binary still serves production matches without this module.

No production deployment, shared NATS cluster or production database is part of this isolated exercise.
