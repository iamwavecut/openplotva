-- Additive and compatible with older binaries. A snapshot of current membership
-- cannot tell us when someone left, so there is no backfill.
CREATE TABLE telegram_chat_departures (
    chat_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    last_left_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (chat_id, user_id)
);
CREATE INDEX telegram_chat_departures_time_idx ON telegram_chat_departures (last_left_at);
