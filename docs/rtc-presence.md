# Optional seat presence for voice admission

The [reporter](../src/matches/rtc.rs) runs only for ranked matches. Standalone matches do not require a voice service. Set both RTC_ARENA_ENDPOINT to the full HTTPS callback URL and RTC_ARENA_TOKEN to a dedicated bearer secret of at least 32 characters. HTTP is restricted to literal loopback addresses for local development. No redirects or proxy environment settings are used.

The host receives an authenticated POST with `Content-Type: application/msgpack` and a complete snapshot. Named map keys use lower camel case. `matchId` is UTF-8 text, not a binary UUID. A synthetic logical payload follows.

```json
{"matchId":"a8288d6a-32dd-4d47-bae3-9e2896cb7ffe","seq":1760000000123456,"seats":[0,1],"heartbeatAt":1760000000,"leaseUntil":1760000010}
```

The sequence is a monotonic Unix microsecond capture stamp per match. Heartbeat and ownership deadline use Unix seconds. Reject stale or out-of-order snapshots. Apply the shorter of the ownership deadline and host timeout. Empty seats close the current voice room. A lost callback must never extend the last valid deadline.

Only connected players in supported seats 0 through 31 are included. Watchers, credentials, names, account identifiers and simulation data are excluded. The operator authenticates the player and checks the durable assignment separately. The reporter sends changes and a heartbeat every two seconds on the control runtime. Loss of the match lease stops occupied updates. The final empty update is best effort. No external callback is awaited in the simulation loop.

Build with `cargo check --locked`. Runtime acceptance is pending. Verify attach, replacement, disconnect of an old connection after replacement, spectator exclusion, expired lease, owner failover and an unavailable callback.
