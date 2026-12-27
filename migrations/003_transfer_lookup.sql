-- Find the transfers in and out of one wallet, newest first
CREATE INDEX transfers_from ON transfers (from_account_id, id);
CREATE INDEX transfers_to   ON transfers (to_account_id, id);
