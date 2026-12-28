# Local match recovery

The [lifecycle test](../tests/lifecycle.rs) returns early without a database. A green default test run alone cannot establish recovery. The [fixture](../tests/lifecycle.mjs) can disable a trigger and close database connections. Use only a dedicated temporary cluster.

Use sibling Engine and Arena checkouts. Install stable Rust with the wasm32-wasip2 target, Python 3, Node 24, psql, OpenSSL, Chrome and the Engine browser test dependencies. Make the postgres:17-alpine image available locally. Run the following in a clean shell from Arena, with a local Unix Docker socket and no service credentials.

```bash
set -eu
export DG_AUTO_PUBLISH=0
test -z "${DOCKER_HOST:-}"
case "$(docker context inspect "$(docker context show)" --format '{{.Endpoints.docker.Host}}')" in
  unix://*) ;;
  *) exit 1 ;;
esac
unset MAURI_MATCH_TEST_DATABASE_URL ARENA_TEST_LOCK_CONTAINER CARGO_TARGET_DIR
cargo +stable test --locked --all-targets
bash scripts/check-engine.sh ../engine
(cd ../engine && ARENA_TABLETOP=1 bash qa/arena-recovery.sh)
```

The Engine script builds the fixture components, starts a disposable database on loopback and waits for the final PostgreSQL startup event. The test checks the owner lease and recovery after losing a leave notification and the subscription. Across an idle lease renewal the selected state queries must not increase. A restored match keeps its pinned release even if the default map changes. The match service owns the result. A private peer cannot grant itself that authority.

The tabletop run uses a second database inside the disposable container. Verify that the lifecycle test actually ran, the tabletop clients finished, and the container was removed. Keep persistent world services and production data outside this exercise.
