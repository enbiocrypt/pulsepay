-- All money is whole cents.

CREATE TABLE accounts (
  id            bigint PRIMARY KEY,
  name          text   NOT NULL,
  kind          text   NOT NULL CHECK (kind IN ('tenant', 'recipient', 'platform_fee_escrow')),
  balance_cents bigint NOT NULL CHECK (balance_cents >= 0),
  -- Money put in at the start. The sum of balances must always equal the sum of these.
  opening_balance_cents bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX one_escrow ON accounts (kind) WHERE kind = 'platform_fee_escrow';

CREATE TABLE tenants (
  id             bigint PRIMARY KEY,
  name           text   NOT NULL,
  account_id     bigint NOT NULL UNIQUE REFERENCES accounts (id), -- its one wallet
  webhook_url    text   NOT NULL,
  webhook_secret text   NOT NULL
);

-- Also the transfer queue: workers pick up PENDING rows.
CREATE TABLE transfers (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  from_account_id bigint NOT NULL REFERENCES accounts (id),
  to_account_id   bigint NOT NULL REFERENCES accounts (id),
  amount_cents    bigint NOT NULL CHECK (amount_cents > 0),
  status          text   NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SETTLED', 'FAILED')),
  failure_reason  text,
  idempotency_key text   NOT NULL UNIQUE,
  request_hash    text   NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  processed_at    timestamptz,
  CHECK (from_account_id <> to_account_id)
);
CREATE INDEX transfers_queue ON transfers (id) WHERE status = 'PENDING';

-- One row per uploaded CSV. SAVING = rows going into payouts, PAYING = payouts settling.
CREATE TABLE payout_batches (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id       bigint NOT NULL REFERENCES tenants (id),
  file_path       text   NOT NULL,
  status          text   NOT NULL DEFAULT 'SAVING' CHECK (status IN ('SAVING', 'PAYING', 'COMPLETED', 'FAILED')),
  total_rows      int    NOT NULL DEFAULT 0,
  byte_offset     bigint NOT NULL DEFAULT 0, -- where to resume; saved in the same commit as the rows
  rows_processed  int    NOT NULL DEFAULT 0,
  error_count     int    NOT NULL DEFAULT 0,
  stale_count     int    NOT NULL DEFAULT 0, -- ignored: a newer (or same) version exists
  settled_count   int    NOT NULL DEFAULT 0,
  failed_count    int    NOT NULL DEFAULT 0,
  attempts        int    NOT NULL DEFAULT 0, -- job crashes in a row; too many = FAILED
  last_error      text,
  idempotency_key text   NOT NULL,
  request_hash    text   NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  progressed_at   timestamptz NOT NULL DEFAULT now(), -- least recent goes next, so batches take turns
  started_at      timestamptz,
  saved_at        timestamptz, -- whole file saved, paying begins
  finished_at     timestamptz,
  UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX batches_queue ON payout_batches (progressed_at) WHERE status IN ('SAVING', 'PAYING');

CREATE TABLE batch_errors (
  batch_id   bigint NOT NULL REFERENCES payout_batches (id),
  row_number int    NOT NULL,
  reason     text   NOT NULL,
  raw_row    text   NOT NULL,
  PRIMARY KEY (batch_id, row_number)
);

-- Also the payout queue: workers pick up CREATED rows.
CREATE TABLE payouts (
  id                   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id            bigint NOT NULL REFERENCES tenants (id),
  batch_id             bigint NOT NULL REFERENCES payout_batches (id),
  external_ref         text   NOT NULL, -- the tenant's own ID for this payment
  recipient_account_id bigint NOT NULL REFERENCES accounts (id),
  amount_cents         bigint NOT NULL CHECK (amount_cents > 0),
  fee_cents            bigint NOT NULL DEFAULT 0,
  status               text   NOT NULL DEFAULT 'CREATED' CHECK (status IN ('CREATED', 'SETTLED', 'FAILED')),
  failure_reason       text,
  version              int    NOT NULL DEFAULT 1, -- +1 per change, so receivers can ignore old webhooks
  updated_at           timestamptz NOT NULL,      -- from the CSV; decides which row is newer
  created_at           timestamptz NOT NULL DEFAULT now(),
  processed_at         timestamptz,
  UNIQUE (tenant_id, external_ref)
);
CREATE INDEX payouts_queue  ON payouts (batch_id, id) WHERE status = 'CREATED';
CREATE INDEX payouts_page   ON payouts (tenant_id, id);
CREATE INDEX payouts_recent ON payouts (tenant_id, processed_at) WHERE processed_at IS NOT NULL;

-- Also the webhook queue. Written in the same commit as the payout change.
CREATE TABLE webhook_events (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id       bigint NOT NULL REFERENCES tenants (id),
  type            text   NOT NULL,
  payload         jsonb  NOT NULL,
  status          text   NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD')),
  attempts        int    NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX webhooks_queue ON webhook_events (tenant_id, next_attempt_at) WHERE status = 'PENDING';
CREATE INDEX webhooks_dead  ON webhook_events (tenant_id, id) WHERE status = 'DEAD';

-- Circuit breaker per tenant. Not on `tenants`, because batch jobs lock those rows.
CREATE TABLE webhook_breakers (
  tenant_id    bigint PRIMARY KEY REFERENCES tenants (id),
  failures     int NOT NULL, -- in a row
  paused_until timestamptz
);

-- What the mock receiver has stored. Stands in for the tenant's own database.
CREATE TABLE mock_receiver_payouts (
  tenant_id bigint NOT NULL,
  payout_id bigint NOT NULL,
  version   int    NOT NULL,
  status    text   NOT NULL,
  PRIMARY KEY (tenant_id, payout_id)
);
