CREATE EXTENSION IF NOT EXISTS citext;

CREATE TABLE IF NOT EXISTS user_data (
  id         BIGSERIAL PRIMARY KEY,
  name       TEXT        NOT NULL,
  surname    TEXT        NOT NULL,
  email      CITEXT      NOT NULL UNIQUE,    -- case-insensitive unique
  role       TEXT        NOT NULL DEFAULT 'User' CHECK (role IN ('User','Admin','Owner')),
  hash_pwd   TEXT        NOT NULL,           -- base64-encoded bcrypt hash
  salt       TEXT        NOT NULL,           -- base64-encoded bcrypt salt
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER LANGUAGE plpgsql AS 
$$
BEGIN
  NEW.updated_at := NOW();
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_set_updated_at ON user_data;

CREATE TRIGGER trg_set_updated_at
BEFORE UPDATE ON user_data
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

ALTER TABLE user_data
  ADD CONSTRAINT chk_email_format
  CHECK (email ~* '^[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}$');

CREATE UNIQUE INDEX IF NOT EXISTS ux_user_data_email_lower ON user_data (LOWER(email));

CREATE TABLE IF NOT EXISTS outbox_events (
  id              UUID PRIMARY KEY,                         -- message_id used by publisher
  aggregate_type  TEXT        NOT NULL,                     -- e.g. 'User'
  aggregate_id    TEXT        NOT NULL,                     -- e.g. user id as string
  event_type      TEXT        NOT NULL,                     -- e.g. 'UserPatched' or 'UserReplaced'
  routing_key     TEXT        NOT NULL,                     -- e.g. 'user.updated.patch'
  payload         JSONB       NOT NULL,                     -- event body (contract)
  headers         JSONB,                                    -- optional metadata (trace/corr-id)
  published       BOOLEAN     NOT NULL DEFAULT FALSE,       -- whether published to broker
  attempt_count   INTEGER     NOT NULL DEFAULT 0,           -- publish attempts
  last_error      TEXT,                                     -- last exception text, if any
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
  ON outbox_events (created_at)
  WHERE published = FALSE;