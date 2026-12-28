CREATE TABLE IF NOT EXISTS mauri_match.provider_delivery (
 match_id uuid PRIMARY KEY REFERENCES mauri_match.match_sessions(id) ON DELETE CASCADE,
 attempts integer NOT NULL DEFAULT 0,
 due timestamptz NOT NULL DEFAULT now(),
 delivered timestamptz
);
CREATE INDEX IF NOT EXISTS provider_due ON mauri_match.provider_delivery(due) WHERE delivered IS NULL;
