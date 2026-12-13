#!/bin/bash
# Keep the CLI scaffolder and offline examples self-contained.
set -euo pipefail
cd "$(dirname "$0")/.."
rev=$(cat multiplayer.rev)
[[ "$rev" =~ ^[0-9a-f]{40}$ ]]
git fetch --quiet --no-tags https://github.com/mauri-labs/multiplayer-sdk.git "$rev"
if [[ ${1:-check} == update ]]; then
  test -z "$(git status --porcelain -- sdk wit)"
  git restore --source="$rev" --staged --worktree -- sdk wit
fi
git diff --exit-code "$rev" -- sdk wit
grep -F "rev = \"$rev\"" Cargo.toml | grep -q '^multiplayer-server '
grep -F "rev = \"$rev\"" Cargo.toml | grep -q '^multiplayer-wasm-host '
