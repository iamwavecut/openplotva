//! Registry of the topics in private chats with the bot.
use crate::StorageError;
use crate::database as sqlx;
use crate::database::PgPool;
use sqlx::Row;

/// One live topic of a private chat.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivateTopic {
    pub thread_id: i32,
    pub name: String,
}

/// Postgres store for private-chat topics.
#[derive(Clone, Debug)]
pub struct PostgresPrivateTopicStore {
    pool: PgPool,
}

impl PostgresPrivateTopicStore {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Live topics of a chat, newest first.
    pub async fn list(&self, chat_id: i64) -> Result<Vec<PrivateTopic>, StorageError> {
        let rows = sqlx::query("SELECT thread_id, name FROM private_topics WHERE chat_id = $1 AND deleted_at IS NULL ORDER BY created_at DESC, thread_id DESC")
            .bind(chat_id)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                Ok(PrivateTopic {
                    thread_id: row.try_get("thread_id")?,
                    name: row.try_get("name")?,
                })
            })
            .collect()
    }

    /// Record a topic the bot has just created.
    pub async fn insert(
        &self,
        chat_id: i64,
        topic: &PrivateTopic,
        name_pending: bool,
    ) -> Result<(), StorageError> {
        sqlx::query("INSERT INTO private_topics (chat_id, thread_id, name, name_pending) VALUES ($1, $2, $3, $4) ON CONFLICT (chat_id, thread_id) DO UPDATE SET name = EXCLUDED.name, name_pending = EXCLUDED.name_pending, deleted_at = NULL")
            .bind(chat_id)
            .bind(topic.thread_id)
            .bind(&topic.name)
            .bind(name_pending)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Store a new name; it also ends the wait for an automatic one.
    pub async fn rename(
        &self,
        chat_id: i64,
        thread_id: i32,
        name: &str,
    ) -> Result<(), StorageError> {
        sqlx::query("UPDATE private_topics SET name = $3, name_pending = FALSE WHERE chat_id = $1 AND thread_id = $2")
            .bind(chat_id)
            .bind(thread_id)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_deleted(&self, chat_id: i64, thread_id: i32) -> Result<(), StorageError> {
        sqlx::query("UPDATE private_topics SET deleted_at = CURRENT_TIMESTAMP, name_pending = FALSE WHERE chat_id = $1 AND thread_id = $2")
            .bind(chat_id)
            .bind(thread_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Take the one-time right to name an unnamed topic. Only one caller gets `true`.
    pub async fn claim_naming(&self, chat_id: i64, thread_id: i32) -> Result<bool, StorageError> {
        let claimed = sqlx::query("UPDATE private_topics SET name_pending = FALSE WHERE chat_id = $1 AND thread_id = $2 AND name_pending AND deleted_at IS NULL")
            .bind(chat_id)
            .bind(thread_id)
            .execute(&self.pool)
            .await?;
        Ok(claimed.rows_affected() == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HistoryMessagePosition, PostgresHistoryStore};
    use time::{Duration, OffsetDateTime};

    async fn live_pool() -> Result<Option<PgPool>, Box<dyn std::error::Error>> {
        let Ok(dsn) = std::env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(None);
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        crate::run_migrations_on(&pool).await?;
        Ok(Some(pool))
    }

    fn unique_user_id() -> i64 {
        8_000_000_000 + OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 % 1_000_000_000
    }

    #[tokio::test]
    async fn live_topic_registry_lists_names_and_deletes() -> Result<(), Box<dyn std::error::Error>>
    {
        let Some(pool) = live_pool().await? else {
            return Ok(());
        };
        let store = PostgresPrivateTopicStore::new(pool.clone());
        let chat_id = unique_user_id();
        for (thread_id, name, pending) in [(10, "Ремонт", false), (20, "Новый топик", true)]
        {
            store
                .insert(
                    chat_id,
                    &PrivateTopic {
                        thread_id,
                        name: name.to_owned(),
                    },
                    pending,
                )
                .await?;
        }
        assert!(!store.claim_naming(chat_id, 10).await?);
        assert!(store.claim_naming(chat_id, 20).await?);
        assert!(!store.claim_naming(chat_id, 20).await?);
        store.rename(chat_id, 20, "Отпуск").await?;
        let names = |topics: Vec<PrivateTopic>| {
            topics
                .into_iter()
                .map(|topic| topic.name)
                .collect::<Vec<_>>()
        };
        assert_eq!(names(store.list(chat_id).await?), ["Отпуск", "Ремонт"]);
        store.mark_deleted(chat_id, 10).await?;
        assert_eq!(names(store.list(chat_id).await?), ["Отпуск"]);
        sqlx::query("DELETE FROM private_topics WHERE chat_id = $1")
            .bind(chat_id)
            .execute(&pool)
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_private_topics_and_main_chat_keep_separate_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let Some(pool) = live_pool().await? else {
            return Ok(());
        };
        let history = PostgresHistoryStore::new(pool.clone());
        let user_id = unique_user_id();
        let now = OffsetDateTime::now_utc();
        sqlx::query("SELECT ensure_chat_history_partition($1)")
            .bind(now.date())
            .execute(&pool)
            .await?;
        // A group with the same layout keeps its old behaviour: General sees every topic.
        for chat_id in [user_id, -user_id] {
            for (message_id, thread_id) in [(1, 0), (2, 7), (3, 8), (4, 0)] {
                sqlx::query("INSERT INTO chat_history_entries (bucket_day,chat_id,thread_id,message_id,entry_id,kind,role,occurred_at,sender_id,payload) VALUES ($1,$2,$3,$4,$5,'text','user',$6,$7,jsonb_build_object('text', 'needle', 'message_id', $4::integer))")
                    .bind(now.date())
                    .bind(chat_id)
                    .bind(thread_id)
                    .bind(message_id)
                    .bind(format!("m{message_id}"))
                    .bind(now)
                    .bind(user_id)
                    .execute(&pool)
                    .await?;
            }
        }
        let ids = |payloads: Vec<Vec<u8>>| -> Result<Vec<i64>, serde_json::Error> {
            let mut ids = payloads
                .iter()
                .map(|payload| {
                    serde_json::from_slice::<serde_json::Value>(payload)
                        .map(|value| value["message_id"].as_i64().unwrap_or_default())
                })
                .collect::<Result<Vec<_>, _>>()?;
            ids.sort_unstable();
            Ok(ids)
        };
        let start = now - Duration::hours(1);
        let trigger = HistoryMessagePosition {
            occurred_at: now,
            message_id: 4,
        };
        for (chat_id, thread_id, expected) in [
            (user_id, 0, vec![1, 4]),
            (user_id, 7, vec![2]),
            (-user_id, 0, vec![1, 2, 3, 4]),
        ] {
            let label = format!("chat sign {}, thread {thread_id}", chat_id.signum());
            assert_eq!(
                ids(history
                    .recent_chat_history_payloads(chat_id, start, thread_id, start, trigger, 100)
                    .await?)?,
                expected,
                "tail: {label}"
            );
            assert_eq!(
                ids(history
                    .search_history_entries(chat_id, thread_id, "needle", start, 100)
                    .await?)?,
                expected,
                "search: {label}"
            );
            assert_eq!(
                ids(history
                    .search_history_entries_by_sender_id(chat_id, thread_id, user_id, start, 100)
                    .await?)?,
                expected,
                "search by sender: {label}"
            );
            if thread_id == 0 {
                assert_eq!(
                    ids(history
                        .chat_summary_entry_payloads(chat_id, start, now)
                        .await?)?,
                    expected,
                    "summary: {label}"
                );
            }
        }

        // A reset outside the topics clears only the main chat, and in a group the whole chat.
        for chat_id in [user_id, -user_id] {
            history.reset_history_at(chat_id, 0, now).await?;
        }
        assert_eq!(history.agent_messages_since(user_id, 7, 0).await?.len(), 1);
        assert_eq!(
            history
                .agent_messages(user_id, 7, &[], "needle", 0)
                .await?
                .len(),
            1
        );
        assert!(
            history
                .agent_messages_since(user_id, 0, 0)
                .await?
                .is_empty()
        );
        assert!(
            history
                .agent_messages_since(-user_id, 7, 0)
                .await?
                .is_empty()
        );
        // Private topics share one memory run, and each message obeys the reset of its topic.
        let memory = crate::PostgresMemoryStore::new(pool.clone());
        let mut run: openplotva_memory::Run = serde_json::from_value(serde_json::json!({
            "id": 1,
            "chat_id": user_id,
        }))?;
        run.range_start_at = start;
        run.range_end_at = now + Duration::hours(1);
        assert_eq!(memory.load_run_messages(&run, 100).await?.len(), 2);
        history.reset_history_at(user_id, 7, now).await?;
        assert_eq!(memory.load_run_messages(&run, 100).await?.len(), 1);
        run.chat_id = -user_id;
        assert!(memory.load_run_messages(&run, 100).await?.is_empty());

        for table in ["chat_history_entries", "chat_history_resets"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE chat_id = ANY($1)"
            )))
            .bind(vec![user_id, -user_id])
            .execute(&pool)
            .await?;
        }
        Ok(())
    }
}
