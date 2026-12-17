//! Prepare a custom voice once per setting value for dialog replies and notices.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

use openplotva_config::AppConfig;
use openplotva_dialog::persona_voice::PersonaClauses;
use openplotva_llm::aifarm::{
    AifarmStructuredJsonGenerator, AifarmStructuredJsonMessage, AifarmStructuredJsonRequest,
};
use openplotva_llm::router::RoutingTable;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;

use crate::{
    media::aifarm_structured_json_config_for_attempt,
    notice_rewrite::NOTICE_REWRITE_WORKFLOW,
    routed_attempts::{RoutedAttemptWalker, RoutedRequestContext},
};

const MAX_CHATS: usize = 2048;
const BUDGET: Duration = Duration::from_secs(3);
const RETRY_AFTER: Duration = Duration::from_secs(60);

struct Voice {
    text: String,
    retry_at: Option<Instant>,
}

struct Entry {
    digest: [u8; 32],
    routing: Weak<RoutingTable>,
    voice: Arc<OnceCell<Voice>>,
    last_used: Instant,
}

#[derive(Default)]
struct VoiceCache(Mutex<HashMap<i64, Entry>>);

impl VoiceCache {
    fn slot(
        &self,
        chat_id: i64,
        source: &str,
        routing: Weak<RoutingTable>,
        now: Instant,
    ) -> Arc<OnceCell<Voice>> {
        let digest = Sha256::digest(source.as_bytes()).into();
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries.get_mut(&chat_id)
            && entry.digest == digest
            && entry.routing.ptr_eq(&routing)
            && entry
                .voice
                .get()
                .and_then(|v| v.retry_at)
                .is_none_or(|t| t > now)
        {
            entry.last_used = now;
            return Arc::clone(&entry.voice);
        }
        if entries.len() >= MAX_CHATS
            && !entries.contains_key(&chat_id)
            && let Some(&oldest) = entries.keys().min_by_key(|key| entries[key].last_used)
        {
            entries.remove(&oldest);
        }
        let voice = Arc::new(OnceCell::new());
        entries.insert(
            chat_id,
            Entry {
                digest,
                routing,
                voice: Arc::clone(&voice),
                last_used: now,
            },
        );
        voice
    }
}

pub(crate) struct PersonaProjector {
    walker: RoutedAttemptWalker,
    config: Arc<AppConfig>,
    system: String,
    cache: VoiceCache,
}

impl std::fmt::Debug for PersonaProjector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersonaProjector").finish_non_exhaustive()
    }
}

impl PersonaProjector {
    pub(crate) fn new(
        walker: RoutedAttemptWalker,
        config: &AppConfig,
        prompts: &openplotva_prompts::PromptStore,
    ) -> Result<Self, openplotva_prompts::PromptError> {
        // The prompt and its cache share the same lifetime. A restart reloads both.
        Ok(Self {
            walker,
            config: Arc::new(config.clone()),
            system: prompts.render("chat/role_segments", &json!({}))?,
            cache: VoiceCache::default(),
        })
    }

    pub(crate) async fn apply(&self, chat_id: i64, custom: &mut String) {
        if custom.is_empty() {
            return;
        }
        let slot = self.cache.slot(
            chat_id,
            custom,
            self.walker.routing_snapshot(),
            Instant::now(),
        );
        let voice = slot
            .get_or_init(|| async {
                let clauses = PersonaClauses::new(custom);
                if !clauses.needs_review() {
                    return Voice {
                        text: custom.clone(),
                        retry_at: None,
                    };
                }
                let vote =
                    tokio::time::timeout(BUDGET, self.classify(chat_id, clauses.numbered())).await;
                if let Ok(Some(vote)) = vote
                    && let Some(text) = clauses.project(&vote)
                {
                    return Voice {
                        text,
                        retry_at: None,
                    };
                }
                tracing::warn!(
                    chat_id,
                    "persona review unavailable, using local voice rules"
                );
                Voice {
                    text: clauses.fallback(),
                    retry_at: Some(Instant::now() + RETRY_AFTER),
                }
            })
            .await;
        custom.clone_from(&voice.text);
    }

    async fn classify(&self, chat_id: i64, numbered: String) -> Option<String> {
        // Reuse the short structured chat route already entrusted with this persona.
        let request = AifarmStructuredJsonRequest {
            name: "persona_voice".to_owned(),
            messages: vec![
                AifarmStructuredJsonMessage {
                    role: "system".to_owned(),
                    content: self.system.clone(),
                },
                AifarmStructuredJsonMessage {
                    role: "user".to_owned(),
                    content: numbered,
                },
            ],
            schema: json!({
                "type":"object",
                "properties":{"drop":{"type":"array","items":{"type":"integer","minimum":1}}},
                "required":["drop"],"additionalProperties":false
            }),
            max_tokens: 256,
            temperature: 0.0,
            ..Default::default()
        };
        self.walker
            .run(
                RoutedRequestContext {
                    workflow_key: NOTICE_REWRITE_WORKFLOW.to_owned(),
                    chat_id: Some(chat_id),
                    deadline: Some(Instant::now() + BUDGET),
                    ..Default::default()
                },
                |attempt| {
                    let request = request.clone();
                    async move {
                        let cfg = aifarm_structured_json_config_for_attempt(&self.config, &attempt)
                            .map_err(|_| None)?;
                        AifarmStructuredJsonGenerator::new(cfg)
                            .generate_json(request, &mut |_| {})
                            .await
                            .map_err(|e| openplotva_llm::retry::retryable_reason(&e))
                    }
                },
                |reason| *reason,
            )
            .await
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unchanged_settings_share_a_review_and_failures_expire() {
        let cache = VoiceCache::default();
        let now = Instant::now();
        let table = Arc::new(RoutingTable::default());
        let slot = |chat, text, at| cache.slot(chat, text, Arc::downgrade(&table), at);
        let first = slot(7, "custom", now);
        assert!(Arc::ptr_eq(&first, &slot(7, "custom", now)));
        assert!(!Arc::ptr_eq(&first, &slot(8, "custom", now)));
        assert!(
            first
                .set(Voice {
                    text: String::new(),
                    retry_at: Some(now + RETRY_AFTER)
                })
                .is_ok()
        );
        let later = slot(7, "custom", now + RETRY_AFTER);
        assert!(!Arc::ptr_eq(&first, &later));
        let changed = slot(7, "changed", now + RETRY_AFTER);
        assert!(!Arc::ptr_eq(&later, &changed));
        let reloaded = Arc::new(RoutingTable::default());
        assert!(!Arc::ptr_eq(
            &changed,
            &cache.slot(7, "changed", Arc::downgrade(&reloaded), now + RETRY_AFTER)
        ));
    }
}
