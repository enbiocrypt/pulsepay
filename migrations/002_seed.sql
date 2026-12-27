-- Demo data. Initech has only $1,000, so running out of funds is easy to see.
-- Escrow has the highest id: accounts are locked in id order, so the busiest row is locked last.
INSERT INTO accounts (id, name, kind, balance_cents, opening_balance_cents) VALUES
  (101, 'Acme wallet',    'tenant', 10000000000, 10000000000),
  (102, 'Globex wallet',  'tenant', 10000000000, 10000000000),
  (103, 'Initech wallet', 'tenant', 100000, 100000),
  (999999999, 'platform_fee_escrow', 'platform_fee_escrow', 0, 0);

INSERT INTO accounts (id, name, kind, balance_cents)
SELECT id, 'Recipient ' || id, 'recipient', 0 FROM generate_series(1001, 2000) id;

INSERT INTO tenants (id, name, account_id, webhook_url, webhook_secret)
SELECT id, name, 100 + id, '{{WEBHOOK_BASE_URL}}/mock-webhook/' || id, 'whsec_demo_' || id
FROM (VALUES (1, 'Acme'), (2, 'Globex'), (3, 'Initech')) t (id, name);
