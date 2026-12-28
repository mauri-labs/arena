#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
target="$PWD/tabletop/target"
for game in tic-tac-toe battleship cards quiz; do
  if [ "${BUILD_ONLY:-0}" != 1 ]; then
    cargo test --target-dir "$target" --locked --manifest-path "$game/Cargo.toml"
  fi
  cargo build --locked --release --target wasm32-wasip2 --manifest-path "$game/Cargo.toml" --target-dir "$target"
  dest="$game/target/wasm32-wasip2/release"
  mkdir -p "$dest"
  cp "$target/wasm32-wasip2/release/$(echo "$game" | tr - _).wasm" "$dest/"
  mkdir -p "$game/client"
  bun ../sdk/browser/build-local.mjs "$dest/$(echo "$game" | tr - _).wasm" "$game/client"
  cp tabletop/index.html tabletop/play.js tabletop/fleet.js tabletop/table.css "$game/client/"
  bun -e 'const {slug,title}=require("./"+process.argv[1]+"/game.json"); console.log("export const game="+JSON.stringify(slug)+", title="+JSON.stringify(title)+";")' "$game" > "$game/client/game.js"
done
if [ "${BUILD_ONLY:-0}" != 1 ]; then bun tabletop/local-test.mjs; fi
