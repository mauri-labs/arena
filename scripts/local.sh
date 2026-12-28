#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
umask 077
mkdir -p .local
if ! test -e .local/runtime.env; then
  db=$(openssl rand -hex 24)
  s3=$(openssl rand -hex 24)
  stage=$(mktemp .local/env.XXXXXX)
  cat > "$stage" <<EOF
MAURI_ADMIN_TOKEN=$(openssl rand -hex 32)
MAURI_TICKET_SECRET=$(openssl rand -hex 32)
MAURI_CLUB_URL=http://127.0.0.1:18844
MAURI_MATCH_URL=http://127.0.0.1:18841
BIND_ADDR=127.0.0.1:18841
LOCAL_DB_SECRET=$db
DATABASE_URL=postgres://dgmatch:$db@127.0.0.1:18842/matches
LOCAL_S3_SECRET=$s3
S3_ENDPOINT=http://127.0.0.1:18843
S3_BUCKET=mauri-match-local
S3_REGION=us-east-1
S3_READ_KEY=mauri-local-operator
S3_READ_SECRET=$s3
S3_WRITE_KEY=mauri-local-operator
S3_WRITE_SECRET=$s3
EOF
  ln "$stage" .local/runtime.env || test -s .local/runtime.env
  rm "$stage"
fi
set -a
. .local/runtime.env
set +a
# Always work against the local development daemon.
if docker --context desktop-linux info >/dev/null 2>&1; then ctx=desktop-linux; else ctx=default; fi
docker --context "$ctx" compose --env-file .local/runtime.env -f deploy/local.yml up -d --wait
count=0
until curl -fsS "$S3_ENDPOINT/minio/health/live" >/dev/null 2>&1; do
  count=$((count+1)); test "$count" -lt 45 || exit 1; sleep 1
done
export AWS_ACCESS_KEY_ID="$S3_WRITE_KEY" AWS_SECRET_ACCESS_KEY="$S3_WRITE_SECRET" AWS_DEFAULT_REGION="$S3_REGION" AWS_EC2_METADATA_DISABLED=true
if ! aws --endpoint-url "$S3_ENDPOINT" s3api head-bucket --bucket "$S3_BUCKET" 2>/dev/null; then
  aws --endpoint-url "$S3_ENDPOINT" s3api create-bucket --bucket "$S3_BUCKET" >/dev/null
fi
rustup run stable cargo build --locked
if ! curl -fsS "$MAURI_MATCH_URL/readyz" >/dev/null 2>&1; then
  nohup target/debug/mauri-match-service </dev/null >.local/service.log 2>&1 &
  echo $! >.local/service.pid
fi
count=0
until curl -fsS "$MAURI_MATCH_URL/readyz" >/dev/null 2>&1; do
  count=$((count+1)); test "$count" -lt 30 || { tail -12 .local/service.log; exit 1; }; sleep 1
done
