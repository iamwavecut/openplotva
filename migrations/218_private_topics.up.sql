-- Bot API cannot list the topics of a private chat, so the bot keeps its own registry.
CREATE TABLE IF NOT EXISTS private_topics (
    chat_id BIGINT NOT NULL,
    thread_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    -- TRUE until the first message in the topic gives the bot something to name it after.
    name_pending BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ,
    PRIMARY KEY (chat_id, thread_id)
);

-- Topics that Telegram clients created on their own on 2026-12-25, while the bot let users
-- create topics. Users can no longer delete them without the bot, so they need a row here.
-- Names survive only in raw updates, which are kept for a short time.
WITH created AS MATERIALIZED (
    SELECT chat_id, thread_id, convert_from(raw_payload, 'UTF8')::json AS body
    FROM telegram_update_inbox
    WHERE chat_id > 0
      AND thread_id <> 0
      AND position('forum_topic_created'::bytea IN raw_payload) > 0
),
names AS (
    SELECT DISTINCT ON (chat_id, thread_id)
        chat_id,
        thread_id,
        body -> 'message' -> 'forum_topic_created' ->> 'name' AS name
    FROM created
    WHERE body -> 'message' -> 'forum_topic_created' IS NOT NULL
    ORDER BY chat_id, thread_id
),
seen AS (
    SELECT chat_id, thread_id, min(occurred_at) AS created_at
    FROM chat_history_entries
    WHERE chat_id > 0 AND thread_id <> 0
    GROUP BY chat_id, thread_id
)
INSERT INTO private_topics (chat_id, thread_id, name, created_at)
SELECT seen.chat_id, seen.thread_id, COALESCE(NULLIF(names.name, ''), 'Без названия'), seen.created_at
FROM seen
LEFT JOIN names USING (chat_id, thread_id)
ON CONFLICT (chat_id, thread_id) DO NOTHING;
