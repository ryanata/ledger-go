-- ledger-go core schema
--
-- Design invariants (verified by tests + reconcile script):
--   I1  for every transfer T, sum(entries.amount where transfer_id = T) = 0,
--       grouped by asset_code (per-asset debits = credits, multi-leg safe).
--   I2  posted entries are append-only. Updates are forbidden via trigger.
--   I3  account.balance is a materialized helper. It MUST equal
--       sum(entries.amount where account_id = A and posted_at IS NOT NULL)
--       for the account's asset_code.
--   I4  amounts are integer minor units (cents/satoshi/etc). Float forbidden.
--   I5  a transfer in state 'pending' has entries.posted_at IS NULL.
--       Posting flips status -> 'posted' AND sets posted_at on all legs.
--   I6  reversals are NEW entries with negated amounts. We never DELETE.
--
-- Lock-ordering rule (deadlock-free by construction, modulo bugs the
-- property tests are designed to find):
--   When a transaction touches N accounts, lock them in ascending account_id
--   order (UUID byte order is total). The transfer() function enforces this.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TYPE transfer_status AS ENUM ('pending', 'posted', 'voided');

CREATE TABLE accounts (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT        NOT NULL,
    asset_code   TEXT        NOT NULL,
    asset_scale  SMALLINT    NOT NULL CHECK (asset_scale BETWEEN 0 AND 18),
    balance      BIGINT      NOT NULL DEFAULT 0,
    allow_negative BOOLEAN   NOT NULL DEFAULT FALSE,
    version      BIGINT      NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX accounts_asset_idx ON accounts(asset_code);

CREATE TABLE transfers (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    status          transfer_status NOT NULL DEFAULT 'pending',
    asset_code      TEXT            NOT NULL,
    metadata        JSONB           NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT now(),
    posted_at       TIMESTAMPTZ,
    voided_at       TIMESTAMPTZ,
    reverses        UUID            REFERENCES transfers(id),
    CHECK ( (status = 'posted' AND posted_at IS NOT NULL)
         OR (status = 'pending' AND posted_at IS NULL)
         OR (status = 'voided' AND voided_at IS NOT NULL) )
);

CREATE INDEX transfers_status_idx ON transfers(status);
CREATE INDEX transfers_created_at_idx ON transfers(created_at);
CREATE INDEX transfers_reverses_idx ON transfers(reverses) WHERE reverses IS NOT NULL;

-- Append-only entries table. UPDATE/DELETE blocked by triggers below.
CREATE TABLE entries (
    id            BIGSERIAL    PRIMARY KEY,
    transfer_id   UUID         NOT NULL REFERENCES transfers(id),
    account_id    UUID         NOT NULL REFERENCES accounts(id),
    asset_code    TEXT         NOT NULL,
    amount        BIGINT       NOT NULL CHECK (amount <> 0),
    direction     SMALLINT     NOT NULL CHECK (direction IN (-1, 1)),
    posted_at     TIMESTAMPTZ,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CHECK (
        (direction = 1 AND amount > 0) OR (direction = -1 AND amount < 0)
    )
);

CREATE INDEX entries_account_idx     ON entries(account_id);
CREATE INDEX entries_transfer_idx    ON entries(transfer_id);
CREATE INDEX entries_account_posted  ON entries(account_id) WHERE posted_at IS NOT NULL;

-- Append-only enforcement.
CREATE OR REPLACE FUNCTION entries_no_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.posted_at IS NOT NULL THEN
        RAISE EXCEPTION 'entries are append-only once posted (id=%)', OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.posted_at IS NULL AND NEW.posted_at IS NOT NULL THEN
        IF NEW.account_id <> OLD.account_id
           OR NEW.amount     <> OLD.amount
           OR NEW.direction  <> OLD.direction
           OR NEW.transfer_id<> OLD.transfer_id
           OR NEW.asset_code <> OLD.asset_code THEN
            RAISE EXCEPTION 'only posted_at may be updated on a pending entry'
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'entries cannot be deleted (id=%)', OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER entries_no_mutation_trg
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION entries_no_mutation();

-- Idempotency. Single source of truth: Postgres. Redis is optional cache.
-- response_body is BYTEA (not JSONB) because the API contract requires byte-
-- identical replay: clients that hash response bodies for retry verification
-- (e.g. Stripe-style) must see the exact same bytes on every retry. JSONB
-- re-canonicalizes keys and would break that contract.
CREATE TABLE idempotency_keys (
    key            TEXT        PRIMARY KEY,
    request_hash   BYTEA       NOT NULL,
    transfer_id    UUID        REFERENCES transfers(id),
    response_code  INTEGER     NOT NULL,
    response_body  BYTEA       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    state          TEXT        NOT NULL CHECK (state IN ('in_flight','completed'))
);

CREATE INDEX idempotency_created_at_idx ON idempotency_keys(created_at);

-- Outbox is LIST-partitioned on (published_at IS NULL). The unpublished
-- partition stays small (relay drains it); the published partition holds
-- history. This avoids the dead-tuple/index-bloat pathology of a single
-- table whose rows are repeatedly updated from unpublished to published.
-- See docs/outbox.md for the analysis.
--
-- A LIST partition by an expression cannot have a PRIMARY KEY (Postgres
-- requires every column referenced by the partition key to be in the PK,
-- and expression-keys are not columns). We use a per-partition UNIQUE on
-- id instead, which is enough since no FK references outbox.id.
CREATE TABLE outbox (
    id           BIGSERIAL,
    aggregate_id UUID        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
) PARTITION BY LIST ((published_at IS NULL));

CREATE TABLE outbox_unpublished PARTITION OF outbox FOR VALUES IN (true);
CREATE TABLE outbox_published   PARTITION OF outbox FOR VALUES IN (false);

CREATE UNIQUE INDEX outbox_unpublished_id_uniq ON outbox_unpublished(id);
CREATE UNIQUE INDEX outbox_published_id_uniq   ON outbox_published(id);
CREATE INDEX outbox_unpublished_created_idx    ON outbox_unpublished(created_at);
CREATE INDEX outbox_published_aggregate_idx    ON outbox_published(aggregate_id);
