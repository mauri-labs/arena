DO $setup$
BEGIN
  IF to_regnamespace('mauri_match') IS NULL THEN
    CREATE SCHEMA mauri_match;
  END IF;
END
$setup$;
CREATE TABLE IF NOT EXISTS mauri_match.match_sessions (
    id uuid PRIMARY KEY,
    game_id text NOT NULL,
    release_id text NOT NULL REFERENCES mauri_match.releases(id),
    client_entry text NOT NULL,
    game_protocol integer NOT NULL,
    checkpoint_schema integer,
    recovery text NOT NULL CHECK (recovery IN ('abort','checkpoint')),
    seats integer NOT NULL CHECK (seats BETWEEN 1 AND 32),
    requested_map text,
    map_id text,
    config jsonb NOT NULL,
    seed bigint NOT NULL,
    phase text NOT NULL DEFAULT 'reserved' CHECK (phase IN ('reserved','running','finished','aborted')),
    owner uuid,
    lease_until timestamptz,
    tick bigint NOT NULL DEFAULT 0,
    clock_us bigint NOT NULL DEFAULT 0,
    acknowledged bigint[] NOT NULL,
    checkpoint bytea,
    terminal jsonb,
    final_views jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS match_sessions_running ON mauri_match.match_sessions(lease_until) WHERE phase='running';
CREATE TABLE IF NOT EXISTS mauri_match.match_leaves (
    match_id uuid NOT NULL REFERENCES mauri_match.match_sessions(id),
    seat integer NOT NULL,
    PRIMARY KEY(match_id,seat)
);
CREATE TABLE IF NOT EXISTS mauri_match.match_result_outbox (
    match_id uuid PRIMARY KEY REFERENCES mauri_match.match_sessions(id),
    payload jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    next_try timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz
);
CREATE INDEX IF NOT EXISTS match_result_due ON mauri_match.match_result_outbox(next_try) WHERE delivered_at IS NULL;


ALTER TABLE mauri_match.match_sessions ADD COLUMN IF NOT EXISTS ranked boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS mauri_match.platform_result_outbox (
    match_id uuid PRIMARY KEY REFERENCES mauri_match.match_sessions(id),
    payload jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    next_try timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz
);
CREATE INDEX IF NOT EXISTS match_platform_result_due ON mauri_match.platform_result_outbox(next_try) WHERE delivered_at IS NULL;

-- Public rooms are short lived. The origin marker follows the match for its lifetime.
CREATE TABLE IF NOT EXISTS mauri_match.lobbies (
 code text PRIMARY KEY, game text NOT NULL, seats integer NOT NULL CHECK(seats BETWEEN 1 AND 32),
 quick boolean NOT NULL, members text[] NOT NULL DEFAULT '{}', match_id uuid UNIQUE,
 successor text, created_at timestamptz NOT NULL DEFAULT now(),
 expires_at timestamptz NOT NULL DEFAULT now()+interval '10 minutes'
);
ALTER TABLE mauri_match.lobbies ADD COLUMN IF NOT EXISTS first_seat integer CHECK(first_seat IN (0,1));
CREATE INDEX IF NOT EXISTS lobby_queue ON mauri_match.lobbies(game,seats,created_at) WHERE quick AND match_id IS NULL;
CREATE INDEX IF NOT EXISTS lobby_expiry ON mauri_match.lobbies(expires_at);
CREATE TABLE IF NOT EXISTS mauri_match.lobby_matches(match_id uuid PRIMARY KEY);

CREATE OR REPLACE FUNCTION mauri_match.arena_work_notify() RETURNS trigger
LANGUAGE plpgsql AS $notify$
BEGIN
  IF TG_TABLE_NAME = 'match_leaves' THEN
    PERFORM pg_notify('arena_work_v1', 'leave:' || NEW.match_id::text);
  ELSIF TG_TABLE_NAME = 'match_result_outbox' THEN
    PERFORM pg_notify('arena_work_v1', 'club');
  ELSIF TG_TABLE_NAME = 'platform_result_outbox' THEN
    PERFORM pg_notify('arena_work_v1', 'ranked');
  ELSIF TG_TABLE_NAME = 'match_sessions' THEN
    PERFORM pg_notify('arena_work_v1', 'owned');
  END IF;
  RETURN NEW;
END;
$notify$;

DROP TRIGGER IF EXISTS arena_work_leave ON mauri_match.match_leaves;
CREATE TRIGGER arena_work_leave
  AFTER INSERT ON mauri_match.match_leaves
  FOR EACH ROW EXECUTE FUNCTION mauri_match.arena_work_notify();

DROP TRIGGER IF EXISTS arena_work_club ON mauri_match.match_result_outbox;
CREATE TRIGGER arena_work_club
  AFTER INSERT ON mauri_match.match_result_outbox
  FOR EACH ROW EXECUTE FUNCTION mauri_match.arena_work_notify();

DROP TRIGGER IF EXISTS arena_work_ranked ON mauri_match.platform_result_outbox;
CREATE TRIGGER arena_work_ranked
  AFTER INSERT ON mauri_match.platform_result_outbox
  FOR EACH ROW EXECUTE FUNCTION mauri_match.arena_work_notify();

DROP TRIGGER IF EXISTS arena_work_owned ON mauri_match.match_sessions;
CREATE TRIGGER arena_work_owned
  AFTER UPDATE OF owner ON mauri_match.match_sessions
  FOR EACH ROW
  WHEN (NEW.phase = 'running' AND NEW.owner IS DISTINCT FROM OLD.owner)
  EXECUTE FUNCTION mauri_match.arena_work_notify();

CREATE OR REPLACE FUNCTION mauri_match.next_recovery_ms() RETURNS bigint
LANGUAGE sql STABLE AS $recovery$
  SELECT CASE
    WHEN earliest.lease_until IS NULL THEN NULL
    ELSE GREATEST(
      0,
      CEIL(EXTRACT(EPOCH FROM (earliest.lease_until - statement_timestamp()))::numeric * 1000)
    )::bigint
  END
  FROM (
    SELECT MIN(lease_until) AS lease_until
    FROM mauri_match.match_sessions
    WHERE phase = 'running'
  ) earliest
$recovery$;

CREATE OR REPLACE FUNCTION mauri_match.recoverable_matches(integer) RETURNS SETOF uuid
LANGUAGE sql STABLE AS $recoverable$
  SELECT id
  FROM (
    SELECT m.id, m.created_at
    FROM mauri_match.match_sessions m
    WHERE m.phase = 'running' AND m.lease_until <= now()
    UNION ALL
    SELECT m.id, m.created_at
    FROM mauri_match.match_sessions m
    WHERE m.phase = 'reserved'
      AND EXISTS (
        SELECT 1 FROM mauri_match.match_leaves l WHERE l.match_id = m.id
      )
  ) branches
  ORDER BY created_at
  LIMIT LEAST(256, GREATEST(0, $1))
$recoverable$;

-- Returns a claimed job, or the next known deadline, or a null deadline for
-- an empty queue. Waiting on a racing claim keeps its rollback visible.
CREATE OR REPLACE FUNCTION mauri_match.claim_result(
  ranked_sink boolean, OUT job uuid, OUT body jsonb, OUT retry_ms bigint
) RETURNS record LANGUAGE plpgsql VOLATILE AS $claim$
DECLARE
  queue regclass := CASE WHEN ranked_sink
    THEN 'mauri_match.platform_result_outbox'::regclass
    ELSE 'mauri_match.match_result_outbox'::regclass END;
BEGIN
  EXECUTE format($sql$
    WITH candidate AS (
      SELECT match_id FROM %1$s
      WHERE delivered_at IS NULL AND next_try <= statement_timestamp()
      ORDER BY next_try LIMIT 1 FOR UPDATE
    )
    UPDATE %1$s AS o
       SET attempts = attempts + 1,
           next_try = clock_timestamp() + make_interval(
             secs => GREATEST(6, LEAST(60, 2 ^ LEAST(attempts+1,6)))::double precision)
      FROM candidate AS c
     WHERE o.match_id = c.match_id
    RETURNING o.match_id, o.payload
  $sql$, queue) INTO job, body;
  IF job IS NULL THEN
    EXECUTE format($sql$
      SELECT ceil(extract(epoch FROM (min(next_try)-clock_timestamp()))*1000)::bigint
      FROM %s WHERE delivered_at IS NULL
    $sql$, queue) INTO retry_ms;
  END IF;
END;
$claim$;
