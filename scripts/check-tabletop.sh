#!/usr/bin/env bash
# Requires a disposable, empty PostgreSQL database and Chrome.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${MAURI_MATCH_TEST_DATABASE_URL:?set a disposable test database}"
engine=$(cd "$1" && pwd)
tmp=$(mktemp -d)
trap 'if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi' EXIT
export MAURI_LIFECYCLE_FIXTURE="$tmp/blobs" MAURI_PORT_FILE="$tmp/port"
mkdir -p "$MAURI_LIFECYCLE_FIXTURE"
export MAURI_FIXTURE_PORT=${MAURI_FIXTURE_PORT:-56104}
export MAURI_MATCH_URL="http://127.0.0.1:$MAURI_FIXTURE_PORT"
export MAURI_LOBBY_ORIGIN="$MAURI_MATCH_URL" MAURI_CLUB_URL="$MAURI_MATCH_URL"
export MAURI_LOBBY_GAMES=tic-tac-toe,battleship,cards,quiz
export MAURI_LOBBY_BOTS="$MAURI_LOBBY_GAMES" MAURI_LOBBY_SPECTATORS="$MAURI_LOBBY_GAMES"
MAURI_ADMIN_TOKEN=$(openssl rand -hex 32)
MAURI_TICKET_SECRET=$(openssl rand -hex 32)
export MAURI_ADMIN_TOKEN MAURI_TICKET_SECRET
client=$(cd "${MULTIPLAYER_SDK:-$engine/../multiplayer-sdk}/clients/rust" && pwd)
cargo build --locked --manifest-path "$client/Cargo.toml" --target-dir "$client/target" --example arena_table
fixture=$(cargo test --locked --test lifecycle --no-run --message-format=json | python3 -c 'import json,sys;print([v["executable"] for v in map(json.loads,sys.stdin) if v.get("executable") and v["target"]["name"]=="lifecycle"][0])')
# The fixture writes its bound port once. A FIFO keeps that notification
# ordered even if the listener binds before the reader is scheduled.
mkfifo "$MAURI_PORT_FILE"
"$fixture" --exact serve_lifecycle_fixture &
pid=$!
python3 - "$MAURI_PORT_FILE" "$MAURI_FIXTURE_PORT" <<'READY'
import signal, sys
signal.alarm(60)
with open(sys.argv[1]) as ready:
    if ready.read() != sys.argv[2]:
        raise SystemExit("Unexpected fixture listener")
READY
ids=()
for game in tic-tac-toe battleship cards quiz; do
  id=$(node cli/match.mjs publish "examples/$game" --no-build | node -pe 'JSON.parse(require("fs").readFileSync(0)).release')
  node cli/match.mjs activate "$game" "$id" >/dev/null
  ids+=("$id")
done
testfile="$PWD/examples/tabletop/acceptance.mjs"
if [[ -n ${PLAYWRIGHT_ROOT:-} ]]; then
  cd "$PLAYWRIGHT_ROOT"
else
  npm install --prefix "$tmp" --no-audit --no-fund playwright-core@1.65.2
  cd "$tmp"
fi
ARENA_BOTS=1 ARENA_WATCH=1 node "$testfile" "$MAURI_MATCH_URL" "$client/target/debug/examples/arena_table" "${ids[@]}"
