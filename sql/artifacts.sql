DO $setup$
BEGIN
  IF to_regnamespace('mauri_match') IS NULL THEN
    CREATE SCHEMA mauri_match;
  END IF;
END
$setup$;
CREATE TABLE IF NOT EXISTS mauri_match.blobs (
    digest text PRIMARY KEY CHECK (digest ~ '^[a-f0-9]{64}$'),
    size bigint NOT NULL CHECK(size >= 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mauri_match.releases (
    id text PRIMARY KEY, game_id text NOT NULL, manifest jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mauri_match.release_blobs (
    release_id text NOT NULL REFERENCES mauri_match.releases,
    digest text NOT NULL REFERENCES mauri_match.blobs,
    PRIMARY KEY(release_id,digest)
);
CREATE TABLE IF NOT EXISTS mauri_match.channels (
    game_id text PRIMARY KEY, active text REFERENCES mauri_match.releases,
    previous text REFERENCES mauri_match.releases
);


CREATE TABLE IF NOT EXISTS mauri_match.storage_route (
  singleton boolean PRIMARY KEY CHECK(singleton),
  backend text NOT NULL CHECK(backend IN ('primary','secondary'))
);
