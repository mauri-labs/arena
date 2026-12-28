# Reference tables

Run `sh examples/tabletop/build.sh` from the Arena root with Node 24 and stable Rust including wasm32-wasip2. It runs native tests, builds four components and materializes a small shared browser client inside each game directory. Each game has its own rules, release and manifest.

| Directory | Mechanics |
|---|---|
| tic-tac-toe | Alternating turns, win and draw |
| battleship | Private manual or seeded placement, six ships on an 8×8 board, extra turns on hits |
| cards | Five simultaneous blind bids, seeded deck and scoring |
| quiz | Two to eight seats, simultaneous answers, 15-second server deadlines and tied scores |

All four checkpoint after actions. Commands carry the displayed round so a delayed input cannot play the following round. The shared session starts once every seat is present. Leaving ends the match. The quiz clock continues while a player disconnects.

Publish and activate each directory using the Arena CLI. Enable all four slugs in MAURI_LOBBY_GAMES and configure MAURI_LOBBY_ORIGIN. Serve the client from the same origin as /lobby, /ws and /sdk/match-v1.js. Open its published index.html directly or use an embedded host.

## Mixed-client acceptance

Use Node 24, Chrome and playwright-core installed in the current working directory. Build the Rust client with `cargo build --locked --example arena_table` in `$MULTIPLAYER_SDK/clients/rust`. Set MULTIPLAYER_SDK to the absolute checkout path when running scripts/check-tabletop.sh with the modular Engine. Run the following with absolute paths and four published release hashes in table order.

```sh
node "$ARENA/examples/tabletop/acceptance.mjs" http://127.0.0.1:56103 "$MULTIPLAYER_SDK/clients/rust/target/debug/examples/arena_table" "$TIC" "$FLEET" "$CARDS" "$QUIZ"
```

Omit hashes when the deployment provides /examples/<slug>/ aliases. The test creates private matches. A Rust Engine seat plays a browser seat twice. The host bridge translates its line-oriented JSON to binary Protobuf in one match and negotiates JSON in the other. Chrome must negotiate Protobuf in both. Two independent Chrome contexts complete the other three games.

For read-only observers add the four slugs to MAURI_LOBBY_SPECTATORS. Choose «Смотреть» with the active room code. Rules project an explicit allowlist of public fields. Hidden fleets, hands and unscored choices remain private.

Set ARENA_WATCH=1 to add a third browser observer and assert public projections. CI runs scripts/check-tabletop.sh against a disposable PostgreSQL database.

## Portal and computer opponents

Set MAURI_LOBBY_BOTS to the comma-separated slugs that support computer opponents. Bot games always have two seats. Set ARENA_BOTS=1 and ARENA_WATCH=1 for full browser acceptance. ARENA_SHOTS can point to an existing directory for narrow-screen screenshots.

For portal packaging copy the generated client directory unchanged and inject Game SDK before play.js. Configure multiplayer origin, inviteBase, bots, spectators and maxSeats (8 for quiz, 2 otherwise). The SDK manages the lobby, transport, refresh and run lifecycle. Both direct and portal launches accept ?room=CODE. Embedded Arena hosts without Game SDK supply the match through the host bridge.


## Starting side

For tic-tac-toe and battleship, set the portal manifest's multiplayer.firstSeatLabels to two labels (crosses and circles, or first and second turn). On create, quick or bot, firstSeat=0 asks to start and firstSeat=1 asks to play second. Omit it for either side. Quick matching pairs compatible preferences. A private guest takes the remaining side. Seat numbers never change during a match. The server converts preferences to the starting seat in match configuration. Crosses always start. Without a preference the room owner starts.

## Fleet protocol

Each player sees a private suggested fleet. Shuffle with choice 65 or draft a placement locally, rotating before tapping the bow. Confirm with choice 64 and an optional fleet array. Entries follow lengths 4, 3, 3, 2, 2, 1. Encode each bow as row × 8 + column, adding 64 for vertical placement. Coordinates start at zero. The server rejects incomplete fleets, overflow, overlap and contact even at corners. Both confirmations share setup round zero. Shots use choices 0 through 63.

Each home or target row packs eight three-bit marks, starting at the low bits. Values 0 through 4 mean unknown, miss, hit, sunk and excluded water. A miss passes the turn. Sinking reveals the surrounding empty cells. The bot selects targets from its own projection. Only the owner receives fleet positions. The release schema keeps the private placement and lengths in the per-connection Round baseline and sends packed shot rows in View. Spectator baselines omit both players' placements.
