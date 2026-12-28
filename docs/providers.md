# External servers

Leave MAURI_PROVIDERS unset for ordinary hosted games. Set it on the server to a JSON object keyed by game slug. Each entry selects one mode and supplies a private bearer token. Use HTTPS outside loopback. Keep configuration stable while matches or deliveries remain active.

```json
{
  "racing": {"allocate":"https://racing.example/seats","token":"replace"},
  "cards": {"results":"https://cards.example/results","token":"replace"}
}
```

## Arena finds players, external server runs the match

Enable the game in MAURI_LOBBY_GAMES. Once all seats are filled Arena posts game, matchId, role (zero based) and seats to allocate with `Content-Type: application/msgpack` unless the provider entry sets `"json": true`. Respond with the same encoding. The body must include non-empty wsUrl and ticket plus any client metadata. The match ID and role are assigned by Arena. Repeated requests with the same Idempotency-Key (match ID and seat) must reuse the match and may refresh the seat credential. Temporary failure leaves the room waiting for another poll. The external client adapter owns gameplay, reconnect and final results. A rematch requires players to join the successor room. The external server decides when its old match ends. External allocation supports human seats only.

## Arena runs the match, external server stores progress

Configure results before starting games. Arena queues the final result in the same transaction as match completion. The endpoint receives the terminal value as MessagePack (or JSON when `"json": true`) and the match UUID as Idempotency-Key. Persist the result once per match and return 2xx after commit. Delivery is at least once. Failures retry with increasing delay up to one hour. Inspect mauri_match.provider_delivery for pending attempts. Keep the endpoint configured until the queue drains.

## Fully external

Use the game's own lobby and transport. The platform SDK may receive lifecycle and statistics events independently. Treat client-reported statistics separately from authoritative server results.

Run the integration test with MAURI_PROVIDER_EMPTY_TEST_DB pointing to an empty disposable PostgreSQL database and `cargo test --lib providers`.
