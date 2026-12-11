-- Счета. Дано каркасом.
CREATE TABLE accounts (
    id      text PRIMARY KEY,
    balance bigint NOT NULL CHECK (balance >= 0)
);

INSERT INTO accounts (id, balance) VALUES
    ('acc-1', 100000),
    ('acc-2', 100000),
    ('acc-3', 100000);
