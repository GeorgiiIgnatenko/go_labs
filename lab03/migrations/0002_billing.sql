CREATE TABLE charge_keys (
    key text PRIMARY KEY,
    charge_id text NOT NULL,
    account_id text NOT NULL,
    amount bigint NOT NULL,
    balance bigint NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    charge_id text UNIQUE NOT NULL,
    account_id text NOT NULL,
    payload jsonb NOT NULL,
    sent boolean NOT NULL DEFAULT false
);
CREATE INDEX outbox_pending ON outbox (id) WHERE NOT sent;
