#!/usr/bin/env bash
# Requires a disposable, empty PostgreSQL database and Chrome.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${DG_MATCH_TEST_DATABASE_URL:?set a disposable test database}"
engine=$(cd "$1" && pwd)
tmp=$(mktemp -d)
trap 'if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi' EXIT
export DG_LIFECYCLE_FIXTURE="$tmp/blobs" DG_PORT_FILE="$tmp/port"
mkdir -p "$DG_LIFECYCLE_FIXTURE"
export DG_FIXTURE_PORT=${DG_FIXTURE_PORT:-56104}
export DG_MATCH_URL="http://127.0.0.1:$DG_FIXTURE_PORT"
export DG_LOBBY_ORIGIN="$DG_MATCH_URL" DG_CLUB_URL="$DG_MATCH_URL"
export DG_LOBBY_GAMES=tic-tac-toe,battleship,cards,quiz
export DG_LOBBY_BOTS="$DG_LOBBY_GAMES" DG_LOBBY_SPECTATORS="$DG_LOBBY_GAMES"
DG_ADMIN_TOKEN=$(openssl rand -hex 32)
DG_TICKET_SECRET=$(openssl rand -hex 32)
export DG_ADMIN_TOKEN DG_TICKET_SECRET
client=$(cd "${MULTIPLAYER_SDK:-$engine/../multiplayer-sdk}/clients/rust" && pwd)
cargo build --locked --manifest-path "$client/Cargo.toml" --target-dir "$client/target" --example arena_table
fixture=$(cargo test --locked --test lifecycle --no-run --message-format=json | python3 -c 'import json,sys;print([v["executable"] for v in map(json.loads,sys.stdin) if v.get("executable") and v["target"]["name"]=="lifecycle"][0])')
"$fixture" --exact serve_lifecycle_fixture &
pid=$!
for _ in {1..60}; do
  kill -0 "$pid"
  if [[ -s "$DG_PORT_FILE" ]] && curl -fs "$DG_MATCH_URL/readyz" >/dev/null; then break; fi
  sleep 1
done
test -s "$DG_PORT_FILE"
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
ARENA_BOTS=1 ARENA_WATCH=1 node "$testfile" "$DG_MATCH_URL" "$client/target/debug/examples/arena_table" "${ids[@]}"
