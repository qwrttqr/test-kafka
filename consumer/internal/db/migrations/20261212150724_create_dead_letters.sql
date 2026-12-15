-- +goose Up
CREATE TABLE IF NOT EXISTS dead_letters
(
    id                 INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id         INT         NOT NULL,
    public_key_id      INT         NOT NULL,
    payload            BYTEA       NOT NULL,
    signature          BYTEA       NOT NULL,
    attempts           INT         NOT NULL DEFAULT 1,
    next_attempt_after TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS dead_letters;
