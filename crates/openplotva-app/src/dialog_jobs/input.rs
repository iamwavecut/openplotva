//! Dialog input materialization: job params, chat settings, persona, history
//! merge, memory/shield context, and tool-call history persistence.

use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, Mutex},
};

use futures_util::{StreamExt as _, stream};

use openplotva_core::{
    ChatMessageMeta, ChatSettings, SENDER_TYPE_CHANNEL, SENDER_TYPE_SAME_CHAT, SENDER_TYPE_USER,
    ToolCall, filter_non_terminator_tool_calls,
};
use openplotva_dialog::{
    CapturedMemory, DEFAULT_CONTEXT_HISTORY_LIMIT, DialogContext, DialogInput, DialogMessage,
    DialogUser, HistoryMessage, HistoryWindows, MESSAGE_KIND_TEXT, MESSAGE_KIND_TOOL_REQUEST,
    MESSAGE_KIND_TOOL_RESPONSE, MultimodalImage, Persona, PersonaSnapshot, REPLY_CHAIN_MEDIA_DEPTH,
    REPLY_CHAIN_NEAR_DEPTH, ROLE_MODEL, ROLE_TOOL, ROLE_USER, SettingKv, TurnContextArtifact,
    daily_persona_for_unix_timestamp, filter_dialog_tool_calls_for_history,
    is_dialog_history_noise_tool_call_name, normalize_history_message_kind,
    reply_context_ancestor_ids, select_llm_history_messages_for_context,
};
use openplotva_memory::{CARD_STATUS_COMPETING, format_context as format_memory_context};
use openplotva_shield::{Options as ShieldOptions, SearchRequest as ShieldSearchRequest};
use openplotva_storage::{
    CHAT_MEMBER_STATUS_KICKED, CHAT_MEMBER_STATUS_LEFT, DialogMembership, DialogMemoryChatMeta,
    HistoryMessagePosition, PostgresChatMemberStore, PostgresChatSettingsStore,
    PostgresHistoryStore, PostgresMemoryStore, PostgresShieldStore, PostgresVirtualMessageStore,
};
use openplotva_taskman::DialogJobParams;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    asr::DialogAsrInputMaterializer,
    dialog_context::{
        build_dialog_shield_query_text, dialog_memory_retrieval_request,
        dialog_reference_context_from_memory,
    },
    memory_runtime::{EmbeddingProvider, memory_retrieval_query_task},
    vision::DialogVisionInputMaterializer,
};

use super::{
    DIALOG_HISTORY_FETCH_LIMIT, DIALOG_HISTORY_TTL, DialogInputMaterializationError,
    DialogInputMaterializerFuture, DialogToolCallHistoryFuture,
};

const REPLY_MEDIA_CONCURRENCY: usize = 4;

pub trait DialogToolCallHistoryStore {
    /// Error returned by concrete storage.
    type Error: fmt::Display + Send + Sync + 'static;

    /// Upsert filtered dialog tool calls for one base text message.
    fn upsert_dialog_tool_calls<'a>(
        &'a self,
        chat_id: i64,
        message_id: i32,
        tool_calls: &'a [ToolCall],
    ) -> DialogToolCallHistoryFuture<'a, Self::Error>;
}

/// No-op tool history store used by narrow tests and unconnected wrappers.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopDialogToolCallHistoryStore;

pub trait DialogInputMaterializer {
    fn observe_dialog_messages<'a>(
        &'a self,
        _params: &'a DialogJobParams,
        _after: i32,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<serde_json::Value>, String>> + Send + 'a>,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Materialize one provider input. Canonical history failures are propagated.
    fn materialize_dialog_input<'a>(
        &'a self,
        params: &'a DialogJobParams,
        now: OffsetDateTime,
    ) -> DialogInputMaterializerFuture<'a>;
}

/// Current-message-only fallback used by narrow tests and unconnected slices.
#[derive(Clone, Copy, Debug, Default)]
pub struct BasicDialogInputMaterializer;

impl DialogInputMaterializer for BasicDialogInputMaterializer {
    fn materialize_dialog_input<'a>(
        &'a self,
        params: &'a DialogJobParams,
        now: OffsetDateTime,
    ) -> DialogInputMaterializerFuture<'a> {
        Box::pin(async move { Ok(dialog_input_from_job_params_at(params, now)) })
    }
}

/// Telegram bot identity used in dialog context.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DialogBotIdentity {
    /// Bot user ID.
    pub id: i64,
    /// Bot first/display name.
    pub name: String,
}

impl DialogBotIdentity {
    #[must_use]
    pub fn new(id: i64, name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            id,
            name: non_blank_or(name.trim(), "Plotva"),
        }
    }
}

impl Default for DialogBotIdentity {
    fn default() -> Self {
        Self {
            id: 0,
            name: "Plotva".to_owned(),
        }
    }
}

/// Storage-backed dialog input materializer for the runtime worker.
#[derive(Clone, Debug)]
pub struct PostgresDialogInputMaterializer {
    settings: PostgresChatSettingsStore,
    persona_projector: Option<Arc<crate::persona_voice::PersonaProjector>>,
    identity: PostgresVirtualMessageStore,
    history: PostgresHistoryStore,
    history_windows: Arc<Mutex<HistoryWindows>>,
    members: PostgresChatMemberStore,
    memory: Option<PostgresMemoryStore>,
    memory_usage: Option<crate::memory_card_usage::MemoryCardUsageJournal>,
    memory_embedder: Option<Arc<dyn EmbeddingProvider>>,
    memory_embedding_dim: i32,
    shield: Option<PostgresShieldStore>,
    shield_embedder: Option<Arc<dyn EmbeddingProvider>>,
    shield_options: ShieldOptions,
    shield_history_tail_messages: usize,
    asr: Option<Arc<dyn DialogAsrInputMaterializer>>,
    vision: Option<Arc<dyn DialogVisionInputMaterializer>>,
    bot: DialogBotIdentity,
}

impl PostgresDialogInputMaterializer {
    /// Build the concrete runtime materializer.
    #[must_use]
    pub fn new(
        settings: PostgresChatSettingsStore,
        identity: PostgresVirtualMessageStore,
        history: PostgresHistoryStore,
        bot: DialogBotIdentity,
    ) -> Self {
        let members = PostgresChatMemberStore::new(history.pool().clone());
        Self {
            settings,
            persona_projector: None,
            identity,
            history,
            history_windows: Arc::default(),
            members,
            memory: None,
            memory_usage: None,
            memory_embedder: None,
            memory_embedding_dim: 0,
            shield: None,
            shield_embedder: None,
            shield_options: ShieldOptions::default(),
            shield_history_tail_messages: 0,
            asr: None,
            vision: None,
            bot,
        }
    }

    pub(crate) fn with_persona_projector(
        mut self,
        projector: Arc<crate::persona_voice::PersonaProjector>,
    ) -> Self {
        self.persona_projector = Some(projector);
        self
    }

    /// Recall memory from `memory` and record recalled cards in `usage`, the
    /// write-behind journal that applies them to Postgres.
    #[must_use]
    pub fn with_memory_store(
        mut self,
        memory: PostgresMemoryStore,
        usage: crate::memory_card_usage::MemoryCardUsageJournal,
    ) -> Self {
        self.memory = Some(memory);
        self.memory_usage = Some(usage);
        self
    }

    #[must_use]
    pub fn with_memory_embedder(
        mut self,
        embedder: Arc<dyn EmbeddingProvider>,
        embedding_dim: i32,
    ) -> Self {
        self.memory_embedder = Some(embedder);
        self.memory_embedding_dim = embedding_dim;
        self
    }

    #[must_use]
    pub fn with_shield_store(
        mut self,
        shield: PostgresShieldStore,
        options: ShieldOptions,
        history_tail_messages: usize,
    ) -> Self {
        self.shield = Some(shield);
        self.shield_options = options.with_defaults();
        self.shield_history_tail_messages = history_tail_messages;
        self
    }

    #[must_use]
    pub fn with_shield_embedder(mut self, embedder: Arc<dyn EmbeddingProvider>) -> Self {
        self.shield_embedder = Some(embedder);
        self
    }

    #[must_use]
    pub fn with_vision_materializer(
        mut self,
        vision: Arc<dyn DialogVisionInputMaterializer>,
    ) -> Self {
        self.vision = Some(vision);
        self
    }

    #[must_use]
    pub fn with_asr_materializer(mut self, asr: Arc<dyn DialogAsrInputMaterializer>) -> Self {
        self.asr = Some(asr);
        self
    }
}

impl DialogInputMaterializer for PostgresDialogInputMaterializer {
    fn observe_dialog_messages<'a>(
        &'a self,
        params: &'a DialogJobParams,
        after: i32,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<serde_json::Value>, String>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.history
                .agent_messages_since(params.chat_id, params.thread_id.unwrap_or(0), after)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn materialize_dialog_input<'a>(
        &'a self,
        params: &'a DialogJobParams,
        now: OffsetDateTime,
    ) -> DialogInputMaterializerFuture<'a> {
        Box::pin(async move { self.materialize(params, now).await })
    }
}

impl DialogToolCallHistoryStore for NoopDialogToolCallHistoryStore {
    type Error = std::convert::Infallible;

    fn upsert_dialog_tool_calls<'a>(
        &'a self,
        _chat_id: i64,
        _message_id: i32,
        _tool_calls: &'a [ToolCall],
    ) -> DialogToolCallHistoryFuture<'a, Self::Error> {
        Box::pin(async { Ok(false) })
    }
}

impl DialogToolCallHistoryStore for PostgresHistoryStore {
    type Error = openplotva_storage::StorageError;

    fn upsert_dialog_tool_calls<'a>(
        &'a self,
        chat_id: i64,
        message_id: i32,
        tool_calls: &'a [ToolCall],
    ) -> DialogToolCallHistoryFuture<'a, Self::Error> {
        Box::pin(async move {
            self.upsert_tool_call_history(chat_id, message_id, tool_calls)
                .await
        })
    }
}

#[must_use]
pub fn dialog_job_has_payload(params: &DialogJobParams) -> bool {
    let meta = dialog_meta_from_value(&params.meta);
    !params.message_text.trim().is_empty()
        || !params.original_text.trim().is_empty()
        || !meta.message_type.trim().is_empty()
        || !meta.annotation.trim().is_empty()
        || !meta.vision_description.trim().is_empty()
        || !meta.attachments.is_empty()
}

#[must_use]
pub fn dialog_input_from_job_params_at(
    params: &DialogJobParams,
    now: OffsetDateTime,
) -> DialogInput {
    DialogInput {
        context: DialogContext {
            chat_id: params.chat_id,
            thread_id: params.thread_id,
            bot_name: "Plotva".to_owned(),
            ..DialogContext::default()
        },
        user: DialogUser {
            id: params.user_id,
            full_name: params.user_full_name.clone(),
        },
        message: DialogMessage {
            id: params.message_id,
            text: params.message_text.clone(),
            normalized: params.message_text.clone(),
            original_text: params.original_text.clone(),
            timestamp: Some(now),
            meta: dialog_meta_from_value(&params.meta),
            ..DialogMessage::default()
        },
        timestamp: Some(now),
        max_output_tokens: params.max_output_tokens,
        ..DialogInput::default()
    }
}

#[must_use]
pub(crate) fn dialog_job_params_from_input(
    scheduled: &DialogJobParams,
    input: &DialogInput,
) -> DialogJobParams {
    DialogJobParams {
        chat_id: input.context.chat_id,
        message_id: input.message.id,
        user_id: input.user.id,
        user_full_name: input.user.full_name.clone(),
        message_text: input.message.text.clone(),
        original_text: input.message.original_text.clone(),
        meta: {
            let mut meta = scheduled.meta.clone();
            if let (Some(dst), Ok(serde_json::Value::Object(src))) = (
                meta.as_object_mut(),
                serde_json::to_value(&input.message.meta),
            ) {
                dst.extend(src);
            }
            meta
        },
        max_output_tokens: scheduled.max_output_tokens,
        thread_id: input.context.thread_id,
    }
}

impl PostgresDialogInputMaterializer {
    async fn materialize(
        &self,
        params: &DialogJobParams,
        now: OffsetDateTime,
    ) -> Result<DialogInput, DialogInputMaterializationError> {
        let mut effective = params.clone();
        for _ in 0..3 {
            let (canonical, trigger_at, revision) = self.load_canonical_trigger(&effective).await?;
            let input = self
                .materialize_canonical(&canonical, trigger_at, now)
                .await?;
            let (_, _, current_revision) = self.load_canonical_trigger(&canonical).await?;
            if current_revision == revision {
                return Ok(input);
            }
            effective = canonical;
        }
        Err(DialogInputMaterializationError::History {
            message: format!(
                "trigger {}/{} changed repeatedly during materialization",
                params.chat_id, params.message_id
            ),
        })
    }

    async fn load_canonical_trigger(
        &self,
        scheduled: &DialogJobParams,
    ) -> Result<(DialogJobParams, OffsetDateTime, Vec<u8>), DialogInputMaterializationError> {
        let payload = self
            .history
            .text_history_payload(scheduled.chat_id, scheduled.message_id)
            .await
            .map_err(|error| DialogInputMaterializationError::History {
                message: format!(
                    "chat {} trigger {}: {error}",
                    scheduled.chat_id, scheduled.message_id
                ),
            })?
            .ok_or(DialogInputMaterializationError::TriggerMissing {
                chat_id: scheduled.chat_id,
                message_id: scheduled.message_id,
            })?;
        let message = history_message_from_payload(&payload, self.bot.id).ok_or_else(|| {
            DialogInputMaterializationError::History {
                message: format!(
                    "chat {} trigger {} has an invalid text payload",
                    scheduled.chat_id, scheduled.message_id
                ),
            }
        })?;
        let trigger_at =
            message
                .timestamp
                .ok_or_else(|| DialogInputMaterializationError::History {
                    message: format!(
                        "chat {} trigger {} has no canonical timestamp",
                        scheduled.chat_id, scheduled.message_id
                    ),
                })?;
        let params = canonical_dialog_job_params(scheduled, message);
        Ok((params, trigger_at, payload))
    }

    async fn materialize_canonical(
        &self,
        params: &DialogJobParams,
        trigger_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<DialogInput, DialogInputMaterializationError> {
        let settings = self.load_settings(params.chat_id).await;
        let chat = self.load_chat(params.chat_id).await;
        self.check_trigger_sender_membership(params, chat.as_ref(), trigger_at)
            .await?;
        let user = self.load_user(params.user_id).await;
        let history = self.load_history(params, trigger_at, now).await?;
        let mut input = dialog_input_from_materialized_context(
            params,
            now,
            &self.bot,
            Some(&settings),
            chat,
            user,
            history,
        );
        let ((reference_context, captured_memories), shield_context, ()) = tokio::join!(
            self.load_reference_context(params),
            self.load_shield_context(params, &input.history),
            async {
                if let Some(projector) = &self.persona_projector {
                    projector
                        .apply(params.chat_id, &mut input.persona.custom_persona)
                        .await;
                }
            }
        );
        input.reference_context = reference_context;
        input.shield_context = shield_context;
        if let Some(asr) = self.asr.as_ref() {
            input = asr.materialize_dialog_asr_input(input, now).await;
        }
        if let Some(vision) = self.vision.as_ref() {
            input = vision.materialize_dialog_vision_input(input, now).await;
        }
        materialize_reply_media(&mut input, self.asr.as_deref(), self.vision.as_deref(), now).await;
        self.history_windows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .select(&mut input);
        input.context_capture = Some(turn_context_artifact(&input, &settings, captured_memories));
        Ok(input)
    }

    async fn check_trigger_sender_membership(
        &self,
        params: &DialogJobParams,
        chat: Option<&openplotva_core::ChatState>,
        trigger_at: OffsetDateTime,
    ) -> Result<(), DialogInputMaterializationError> {
        let group_chat =
            chat.is_some_and(|chat| matches!(chat.chat_type.trim(), "group" | "supergroup"));
        let meta = dialog_meta_from_value(&params.meta);
        if !group_chat || params.user_id == 0 || meta.sender_type != SENDER_TYPE_USER {
            return Ok(());
        }
        let member = self
            .members
            .dialog_membership(params.chat_id, params.user_id)
            .await
            .map_err(|error| DialogInputMaterializationError::History {
                message: format!(
                    "chat {} sender {} membership: {error}",
                    params.chat_id, params.user_id
                ),
            })?;
        if membership_blocks_trigger(member.as_ref(), trigger_at) {
            return Err(DialogInputMaterializationError::SenderNotMember {
                chat_id: params.chat_id,
                user_id: params.user_id,
            });
        }
        Ok(())
    }

    async fn load_settings(&self, chat_id: i64) -> ChatSettings {
        match self.settings.get_chat_settings(chat_id).await {
            Ok(Some(settings)) => settings,
            Ok(None) => ChatSettings::defaults(chat_id),
            Err(error) => {
                tracing::debug!(
                    %error,
                    chat_id,
                    "failed to load chat settings for dialog input; using defaults"
                );
                ChatSettings::defaults(chat_id)
            }
        }
    }

    async fn load_chat(&self, chat_id: i64) -> Option<openplotva_core::ChatState> {
        match self.settings.get_chat_state(chat_id).await {
            Ok(chat) => chat,
            Err(error) => {
                tracing::debug!(
                    %error,
                    chat_id,
                    "failed to load chat state for dialog input"
                );
                None
            }
        }
    }

    async fn load_memory_chat_meta(&self, chat_id: i64) -> DialogMemoryChatMeta {
        if chat_id == 0 {
            return DialogMemoryChatMeta::default();
        }
        match self.settings.get_dialog_memory_chat_meta(chat_id).await {
            Ok(Some(meta)) => meta,
            Ok(None) => DialogMemoryChatMeta::default(),
            Err(error) => {
                tracing::debug!(
                    %error,
                    chat_id,
                    "failed to load chat memory metadata for dialog input"
                );
                DialogMemoryChatMeta::default()
            }
        }
    }

    async fn load_user(&self, user_id: i64) -> Option<openplotva_core::UserState> {
        if user_id == 0 {
            return None;
        }
        match self.identity.get_user_state(user_id).await {
            Ok(user) => user,
            Err(error) => {
                tracing::debug!(
                    %error,
                    user_id,
                    "failed to load user state for dialog input"
                );
                None
            }
        }
    }

    async fn load_history(
        &self,
        params: &DialogJobParams,
        trigger_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Vec<HistoryMessage>, DialogInputMaterializationError> {
        if params.chat_id == 0 {
            return Ok(Vec::new());
        }

        let thread_id = params.thread_id.unwrap_or_default();
        // A reset outside the topics of a private chat clears only the messages there.
        let private_topic = params.chat_id > 0 && thread_id != 0;
        let chat_reset_at = if private_topic {
            OffsetDateTime::UNIX_EPOCH
        } else {
            self.history_reset_at(params.chat_id, 0)
                .await
                .map_err(|error| DialogInputMaterializationError::History {
                    message: format!("chat {} reset: {error}", params.chat_id),
                })?
                .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        };
        let thread_reset_at = if thread_id == 0 {
            OffsetDateTime::UNIX_EPOCH
        } else {
            self.history_reset_at(params.chat_id, thread_id)
                .await
                .map_err(|error| DialogInputMaterializationError::History {
                    message: format!("chat {} thread {thread_id} reset: {error}", params.chat_id),
                })?
                .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        };
        let ttl_cutoff = now - DIALOG_HISTORY_TTL;
        let chat_cutoff = max_offset_datetime(ttl_cutoff, chat_reset_at);
        let thread_cutoff = max_offset_datetime(ttl_cutoff, thread_reset_at);
        let trigger = HistoryMessagePosition {
            occurred_at: trigger_at,
            message_id: params.message_id,
        };

        let mut chat_payloads = self
            .history
            .recent_chat_history_payloads(
                params.chat_id,
                chat_cutoff,
                thread_id,
                thread_reset_at,
                trigger,
                DIALOG_HISTORY_FETCH_LIMIT,
            )
            .await
            .map_err(|error| DialogInputMaterializationError::History {
                message: format!("chat {} tail: {error}", params.chat_id),
            })?;
        let thread_payloads = if thread_id == 0 {
            Vec::new()
        } else {
            self.history
                .recent_thread_history_payloads(
                    params.chat_id,
                    thread_id,
                    thread_cutoff,
                    trigger,
                    DIALOG_HISTORY_FETCH_LIMIT,
                )
                .await
                .map_err(|error| DialogInputMaterializationError::History {
                    message: format!("chat {} thread {thread_id}: {error}", params.chat_id),
                })?
        };
        let loaded_replies = chat_payloads
            .iter()
            .chain(&thread_payloads)
            .filter_map(|payload| history_message_from_payload(payload, self.bot.id))
            .filter(|message| normalize_history_message_kind(message) == MESSAGE_KIND_TEXT)
            .map(|message| (message.message_id, message.reply_to_id))
            .collect();
        let reply_payloads = self
            .load_reply_chain_payloads(
                params.chat_id,
                params.message_id,
                chat_cutoff,
                thread_id,
                thread_cutoff,
                &loaded_replies,
            )
            .await?;
        chat_payloads.extend(reply_payloads);

        Ok(merge_dialog_history_payloads(
            &chat_payloads,
            &thread_payloads,
            self.bot.id,
        ))
    }

    async fn load_reply_chain_payloads(
        &self,
        chat_id: i64,
        message_id: i32,
        chat_cutoff: OffsetDateTime,
        thread_id: i32,
        thread_cutoff: OffsetDateTime,
        loaded_replies: &HashMap<i32, i32>,
    ) -> Result<Vec<Vec<u8>>, DialogInputMaterializationError> {
        let mut payloads = Vec::new();
        let mut current_id = message_id;
        let mut seen = HashSet::new();
        for depth in 0..=REPLY_CHAIN_MEDIA_DEPTH {
            if current_id == 0 || !seen.insert(current_id) {
                break;
            }
            if depth > REPLY_CHAIN_NEAR_DEPTH
                && let Some(reply_to_id) = loaded_replies.get(&current_id)
            {
                current_id = *reply_to_id;
                continue;
            }
            let current_payloads = self
                .history
                .history_message_payloads(
                    chat_id,
                    current_id,
                    chat_cutoff,
                    thread_id,
                    thread_cutoff,
                )
                .await
                .map_err(|error| DialogInputMaterializationError::History {
                    message: format!("chat {chat_id} reply message {current_id}: {error}"),
                })?;
            let reply_to_id = current_payloads
                .iter()
                .find_map(|payload| history_message_from_payload(payload, self.bot.id))
                .map(|message| message.reply_to_id)
                .unwrap_or_default();
            payloads.extend(current_payloads);
            current_id = reply_to_id;
        }
        Ok(payloads)
    }

    async fn load_reference_context(
        &self,
        params: &DialogJobParams,
    ) -> (Vec<String>, Vec<CapturedMemory>) {
        let Some(memory) = self.memory.as_ref() else {
            return (Vec::new(), Vec::new());
        };
        if params.message_text.trim().is_empty() {
            return (Vec::new(), Vec::new());
        }

        let meta = self.load_memory_chat_meta(params.chat_id).await;
        let Some(request) = dialog_memory_retrieval_request(
            params,
            meta.chat_type,
            meta.username,
            meta.active_usernames,
        ) else {
            return (Vec::new(), Vec::new());
        };

        let query_embedding = self.memory_query_embedding(&request.query, params).await;
        match memory
            .retrieve_with_vector(&request, query_embedding.as_ref())
            .await
        {
            Ok(memory) => {
                if let Some(journal) = self.memory_usage.as_ref() {
                    let card_ids = memory.cards.iter().map(|card| card.id).collect::<Vec<_>>();
                    journal.record(&card_ids, OffsetDateTime::now_utc());
                }
                let captured = captured_memories_from_retrieval(&memory);
                (
                    dialog_reference_context_from_memory(&format_memory_context(&memory)),
                    captured,
                )
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    chat_id = params.chat_id,
                    user_id = params.user_id,
                    "memory retrieval failed for dialog input"
                );
                (Vec::new(), Vec::new())
            }
        }
    }

    async fn memory_query_embedding(
        &self,
        query: &str,
        params: &DialogJobParams,
    ) -> Option<openplotva_storage::PgEmbeddingVector> {
        let embedder = self.memory_embedder.as_ref()?;
        match embedder
            .embed_one(
                query,
                self.memory_embedding_dim,
                memory_retrieval_query_task(),
            )
            .await
        {
            Ok(embedding) => embedding,
            Err(error) => {
                tracing::warn!(
                    %error,
                    chat_id = params.chat_id,
                    user_id = params.user_id,
                    "memory query embedding failed; using lexical-only retrieval"
                );
                None
            }
        }
    }

    async fn load_shield_context(
        &self,
        params: &DialogJobParams,
        history: &[HistoryMessage],
    ) -> String {
        let Some(shield) = self.shield.as_ref() else {
            return String::new();
        };
        let query = build_dialog_shield_query_text(
            params,
            history,
            self.shield_options.query_max_chars,
            self.shield_history_tail_messages,
        );
        if query.trim().is_empty() {
            return String::new();
        }

        let query_embedding = self.shield_query_embedding(&query, params).await;
        match shield
            .search_with_vector(
                &ShieldSearchRequest {
                    query,
                    max_matches: self.shield_options.max_matches,
                    include_candidates: false,
                },
                &self.shield_options,
                query_embedding.as_ref(),
            )
            .await
        {
            Ok(result) => {
                if !result.matches.is_empty() {
                    tracing::info!(
                        chat_id = params.chat_id,
                        user_id = params.user_id,
                        message_id = params.message_id,
                        lexical_only = result.lexical_only,
                        matches = result.matches.len(),
                        "shield retrieval matched"
                    );
                }
                result.context
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    chat_id = params.chat_id,
                    user_id = params.user_id,
                    "shield retrieval failed for dialog input"
                );
                String::new()
            }
        }
    }

    async fn shield_query_embedding(
        &self,
        query: &str,
        params: &DialogJobParams,
    ) -> Option<openplotva_storage::PgEmbeddingVector> {
        let embedder = self.shield_embedder.as_ref()?;
        match embedder
            .embed_one(
                query,
                self.shield_options.embedding_dim,
                openplotva_shield::QUERY_EMBEDDING_TASK,
            )
            .await
        {
            Ok(embedding) => embedding,
            Err(error) => {
                tracing::warn!(
                    %error,
                    chat_id = params.chat_id,
                    user_id = params.user_id,
                    "shield query embedding failed; using lexical-only retrieval"
                );
                None
            }
        }
    }

    async fn history_reset_at(
        &self,
        chat_id: i64,
        thread_id: i32,
    ) -> Result<Option<OffsetDateTime>, openplotva_storage::StorageError> {
        self.history.history_reset_at(chat_id, thread_id).await
    }
}

pub(crate) fn canonical_dialog_job_params(
    scheduled: &DialogJobParams,
    mut message: HistoryMessage,
) -> DialogJobParams {
    let scheduled_text = if scheduled.original_text.trim().is_empty() {
        &scheduled.message_text
    } else {
        &scheduled.original_text
    };
    let canonical_text = if message.original_text.trim().is_empty() {
        &message.text
    } else {
        &message.original_text
    };
    let requested_tool = scheduled.meta["requested_tool"]
        .as_str()
        .unwrap_or_default();
    if scheduled.user_id == message.user_id
        && scheduled_text.trim() == canonical_text.trim()
        && !requested_tool.is_empty()
    {
        message.meta.requested_tool = requested_tool.to_owned();
        message.meta.draw_request = scheduled.meta["draw_request"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
    }
    // Stored history keeps only quoted images and audio; the job has every quoted file.
    for quoted in dialog_meta_from_value(&scheduled.meta).attachments {
        if quoted.source == "quoted"
            && !quoted.file_unique_id.is_empty()
            && !message
                .meta
                .attachments
                .iter()
                .any(|stored| stored.file_unique_id == quoted.file_unique_id)
        {
            message.meta.attachments.push(quoted);
        }
    }
    let mut params = scheduled.clone();
    params.message_text = message.text;
    params.original_text = message.original_text;
    params.user_id = message.user_id;
    params.user_full_name = message.name;
    params.thread_id = (message.thread_id != 0).then_some(message.thread_id);
    params.meta = serde_json::to_value(message.meta).unwrap_or_default();
    params
}

#[must_use]
pub fn dialog_input_from_materialized_context(
    params: &DialogJobParams,
    now: OffsetDateTime,
    bot: &DialogBotIdentity,
    settings: Option<&ChatSettings>,
    chat: Option<openplotva_core::ChatState>,
    user: Option<openplotva_core::UserState>,
    history: Vec<HistoryMessage>,
) -> DialogInput {
    let mut input = dialog_input_from_job_params_at(params, now);
    input.context.bot_name = bot.name.clone();
    input.context.locale = dialog_locale(user.as_ref());
    input.context.chat_title = chat
        .and_then(|chat| chat.title)
        .map(|title| title.trim().to_owned())
        .filter(|title| !title.is_empty())
        .unwrap_or_default();
    input.persona = dialog_persona(params.chat_id, now, settings, &bot.name);
    input.history = history;
    if let Some(timestamp) = input
        .history
        .iter()
        .find(|item| item.message_id == params.message_id && item.kind == MESSAGE_KIND_TEXT)
        .and_then(|item| item.timestamp)
    {
        input.message.timestamp = Some(timestamp);
    }
    let (reply_to_id, reply_to_name) =
        current_message_reply_context(&input.history, params.message_id);
    input.message.reply_to_id = reply_to_id;
    input.message.reply_to_name = reply_to_name;
    input.message.meta = dialog_message_meta(params, input.message.meta);
    input
}

pub(crate) async fn persist_dialog_tool_calls<Store>(
    store: &Store,
    params: &DialogJobParams,
    tool_calls: &[ToolCall],
) -> Result<bool, Store::Error>
where
    Store: DialogToolCallHistoryStore + Sync + ?Sized,
{
    if params.chat_id == 0 || params.message_id == 0 || tool_calls.is_empty() {
        return Ok(false);
    }
    let filtered = filter_dialog_tool_calls_for_history(tool_calls);
    if filtered.is_empty() {
        return Ok(false);
    }
    store
        .upsert_dialog_tool_calls(params.chat_id, params.message_id, &filtered)
        .await
}

fn dialog_meta_from_value(value: &serde_json::Value) -> ChatMessageMeta {
    if value.is_null() {
        return ChatMessageMeta::default();
    }
    serde_json::from_value(value.clone()).unwrap_or_default()
}

/// Map a recall result into the light, scored memory skeleton kept for the admin
/// Context X-ray (capped; previews trimmed). Full card bodies are not retained.
fn captured_memories_from_retrieval(
    memory: &openplotva_memory::RetrievedMemory,
) -> Vec<CapturedMemory> {
    memory
        .cards
        .iter()
        .take(40)
        .map(|card| CapturedMemory {
            card_id: card.id,
            salience: card.salience,
            confidence: card.confidence,
            card_type: card.card_type.trim().to_lowercase(),
            competing: card.status == CARD_STATUS_COMPETING,
            preview: card.fact_text.chars().take(120).collect(),
        })
        .collect()
}

fn chat_settings_context_kv(settings: &ChatSettings) -> Vec<SettingKv> {
    let yesno = |value: bool| if value { "yes" } else { "no" }.to_owned();
    let mut kv = Vec::new();
    if let Some(mood) = settings.mood_alignment.as_deref()
        && !mood.trim().is_empty()
    {
        kv.push(SettingKv {
            label: "mood".to_owned(),
            value: mood.to_owned(),
        });
    }
    kv.push(SettingKv {
        label: "custom persona".to_owned(),
        value: yesno(
            settings
                .custom_persona
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty()),
        ),
    });
    kv.push(SettingKv {
        label: "reactivity".to_owned(),
        value: format!("{}%", settings.reactivity_percentage),
    });
    kv.push(SettingKv {
        label: "proactivity".to_owned(),
        value: format!("{}%", settings.proactivity_percentage),
    });
    kv.push(SettingKv {
        label: "text reply".to_owned(),
        value: yesno(settings.enable_global_text_reply),
    });
    kv.push(SettingKv {
        label: "draw reply".to_owned(),
        value: yesno(settings.enable_global_draw_reply),
    });
    kv.push(SettingKv {
        label: "profanity".to_owned(),
        value: yesno(settings.enable_profanity),
    });
    kv.push(SettingKv {
        label: "obscenifier".to_owned(),
        value: yesno(settings.enable_obscenifier),
    });
    kv
}

fn turn_context_artifact(
    input: &DialogInput,
    settings: &ChatSettings,
    memories: Vec<CapturedMemory>,
) -> TurnContextArtifact {
    let persona = PersonaSnapshot {
        name: input
            .persona
            .persona
            .as_ref()
            .map(|daily| daily.name.clone())
            .unwrap_or_default(),
        mood: input.persona.mood.clone(),
        custom: !input.persona.custom_persona.trim().is_empty(),
        profanity: input.persona.profanity,
        obscenifier: input.persona.obscenifier,
    };
    let reference_context_chars = input
        .reference_context
        .iter()
        .map(|line| line.chars().count())
        .sum::<usize>()
        .min(i32::MAX as usize) as i32;
    let selected_history = select_llm_history_messages_for_context(
        &input.history,
        input.llm_history_limit(DEFAULT_CONTEXT_HISTORY_LIMIT),
        input.message.id,
        input.context.thread_id.unwrap_or_default(),
    );
    let (history_len, tool_history_len) =
        selected_history
            .iter()
            .fold((0usize, 0usize), |(history, tools), item| {
                if item.tool_call.as_ref().is_some_and(|tool_call| {
                    is_dialog_history_noise_tool_call_name(&tool_call.name)
                }) {
                    return (history, tools);
                }
                if normalize_history_message_kind(item) == MESSAGE_KIND_TEXT {
                    (history + 1, tools)
                } else {
                    (history, tools + 1)
                }
            });
    let media_payload_chars = input
        .multimodal_images
        .iter()
        .map(|image| image.data_url.chars().count())
        .sum::<usize>();
    TurnContextArtifact {
        chat_title: input.context.chat_title.trim().to_owned(),
        memories,
        persona: Some(persona),
        settings: chat_settings_context_kv(settings),
        history_len: i32::try_from(history_len).unwrap_or(i32::MAX),
        materialized_history_len: i32::try_from(input.history.len()).unwrap_or(i32::MAX),
        tool_history_len: i32::try_from(tool_history_len).unwrap_or(i32::MAX),
        tools_offered: !input.disable_tools,
        shield_on: !input.shield_context.trim().is_empty(),
        reference_context_chars,
        media_count: i32::try_from(input.multimodal_images.len()).unwrap_or(i32::MAX),
        media_payload_chars: i32::try_from(media_payload_chars).unwrap_or(i32::MAX),
    }
}

fn dialog_locale(user: Option<&openplotva_core::UserState>) -> String {
    user.and_then(|user| user.language_code.as_ref())
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .unwrap_or("ru")
        .to_owned()
}

pub(crate) fn dialog_persona(
    chat_id: i64,
    now: OffsetDateTime,
    settings: Option<&ChatSettings>,
    bot_name: &str,
) -> Persona {
    let daily_persona = || {
        let mut persona = daily_persona_for_unix_timestamp(chat_id, now.unix_timestamp());
        if persona.name.trim().is_empty() {
            persona.name = non_blank_or(bot_name.trim(), "Plotva");
        }
        persona
    };
    let Some(settings) = settings else {
        return Persona {
            mood: "neutral".to_owned(),
            persona: Some(daily_persona()),
            ..Persona::default()
        };
    };
    let custom_persona = settings
        .custom_persona
        .as_ref()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or_default();
    Persona {
        mood: settings
            .mood_alignment
            .as_ref()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .unwrap_or("neutral")
            .to_owned(),
        persona: custom_persona.is_empty().then(daily_persona),
        custom_persona,
        profanity: settings.enable_profanity,
        obscenifier: settings.enable_obscenifier,
        reactivity: settings.reactivity_percentage,
        proactivity: settings.proactivity_percentage,
    }
}

fn dialog_message_meta(params: &DialogJobParams, mut meta: ChatMessageMeta) -> ChatMessageMeta {
    meta.tool_calls = filter_non_terminator_tool_calls(&meta.tool_calls);
    if meta.message_type.trim().is_empty() {
        meta.message_type = detect_dialog_message_type(&params.message_text, &meta);
    }
    if meta.sender_type.trim().is_empty() {
        meta.sender_type = SENDER_TYPE_USER.to_owned();
    }
    if meta.sender_id == 0 {
        meta.sender_id = params.user_id;
    }
    if meta.sender_name.trim().is_empty() {
        meta.sender_name = params.user_full_name.trim().to_owned();
    }
    meta
}

fn detect_dialog_message_type(message_text: &str, meta: &ChatMessageMeta) -> String {
    for attachment in &meta.attachments {
        if attachment.source.trim() != "message" {
            continue;
        }
        if !attachment.kind.trim().is_empty() {
            return attachment.kind.trim().to_owned();
        }
    }
    if !message_text.trim().is_empty() {
        return "text".to_owned();
    }
    "text".to_owned()
}

pub(crate) fn merge_dialog_history_payloads(
    chat_payloads: &[Vec<u8>],
    thread_payloads: &[Vec<u8>],
    bot_id: i64,
) -> Vec<HistoryMessage> {
    let mut merged = Vec::with_capacity(chat_payloads.len() + thread_payloads.len());
    let mut seen = HashSet::<String>::with_capacity(merged.capacity());
    append_unique_history_payloads(&mut merged, &mut seen, chat_payloads, true, bot_id);
    append_unique_history_payloads(&mut merged, &mut seen, thread_payloads, false, bot_id);
    merged.sort_by(history_message_newer);
    merged
}

fn append_unique_history_payloads(
    out: &mut Vec<HistoryMessage>,
    seen: &mut HashSet<String>,
    payloads: &[Vec<u8>],
    include_empty_key: bool,
    bot_id: i64,
) {
    for payload in payloads {
        let Some(message) = history_message_from_payload(payload, bot_id) else {
            continue;
        };
        let key = history_message_key(&message);
        if key.is_empty() && !include_empty_key {
            continue;
        }
        if !seen.insert(key) {
            continue;
        }
        out.push(message);
    }
}

fn history_message_from_payload(payload: &[u8], bot_id: i64) -> Option<HistoryMessage> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    let object = value.as_object()?;
    let mut meta = object
        .get("meta")
        .and_then(|value| serde_json::from_value::<ChatMessageMeta>(value.clone()).ok())
        .unwrap_or_default();
    meta.tool_calls = filter_non_terminator_tool_calls(&meta.tool_calls);

    let tool_call = object
        .get("tool_call")
        .and_then(|value| serde_json::from_value::<ToolCall>(value.clone()).ok());
    if tool_call
        .as_ref()
        .is_some_and(|call| is_dialog_history_noise_tool_call_name(&call.name))
    {
        return None;
    }

    let kind = normalized_history_kind(
        string_field(object, "kind"),
        &tool_call,
        string_field(object, "role"),
    );
    let sender_id = non_zero_i64(meta.sender_id)
        .or_else(|| nested_i64(object, "from", "id"))
        .or_else(|| nested_i64(object, "sender_chat", "id"))
        .unwrap_or_default();
    if sender_id == 0 && tool_call.is_none() {
        return None;
    }
    if meta.sender_id == 0 {
        meta.sender_id = sender_id;
    }
    if meta.sender_type.trim().is_empty() {
        meta.sender_type = if object.contains_key("sender_chat") {
            history_payload_sender_chat_type(object)
        } else {
            SENDER_TYPE_USER.to_owned()
        };
    }
    if meta.sender_name.trim().is_empty() {
        meta.sender_name = history_payload_sender_name(object);
    }
    if meta.sender_username.trim().is_empty() {
        meta.sender_username = nested_string(object, "from", "username")
            .or_else(|| nested_string(object, "sender_chat", "username"))
            .unwrap_or_default();
    }

    let role = history_payload_role(&kind, string_field(object, "role"), sender_id, bot_id);
    let (reply_to_id, reply_to_name) = history_payload_reply_context(object);
    let name = if meta.sender_name.trim().is_empty() && role == ROLE_TOOL {
        tool_call
            .as_ref()
            .map(|call| call.name.trim().to_owned())
            .unwrap_or_default()
    } else {
        meta.sender_name.trim().to_owned()
    };

    Some(HistoryMessage {
        entry_id: string_field(object, "entry_id").trim().to_owned(),
        role,
        kind,
        name,
        text: string_field(object, "text"),
        original_text: string_field(object, "original_text"),
        timestamp: history_payload_timestamp(object),
        message_id: i32_field(object, "message_id"),
        thread_id: i32_field(object, "message_thread_id"),
        user_id: sender_id,
        reply_to_id,
        reply_to_name,
        meta,
        tool_call,
    })
}

fn normalized_history_kind(kind: String, tool_call: &Option<ToolCall>, role: String) -> String {
    if !kind.trim().is_empty() {
        return kind;
    }
    if tool_call.is_some() {
        if role == ROLE_TOOL {
            return MESSAGE_KIND_TOOL_RESPONSE.to_owned();
        }
        return MESSAGE_KIND_TOOL_REQUEST.to_owned();
    }
    MESSAGE_KIND_TEXT.to_owned()
}

fn history_payload_role(kind: &str, stored_role: String, sender_id: i64, bot_id: i64) -> String {
    match kind {
        MESSAGE_KIND_TOOL_RESPONSE => ROLE_TOOL.to_owned(),
        MESSAGE_KIND_TOOL_REQUEST => ROLE_MODEL.to_owned(),
        MESSAGE_KIND_TEXT => {
            if bot_id != 0 && sender_id == bot_id {
                ROLE_MODEL.to_owned()
            } else {
                ROLE_USER.to_owned()
            }
        }
        _ if stored_role == ROLE_TOOL => ROLE_TOOL.to_owned(),
        _ if bot_id != 0 && sender_id == bot_id => ROLE_MODEL.to_owned(),
        _ => ROLE_USER.to_owned(),
    }
}

fn history_payload_timestamp(
    object: &serde_json::Map<String, serde_json::Value>,
) -> Option<OffsetDateTime> {
    object
        .get("timestamp")
        .and_then(serde_json::Value::as_str)
        .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
        .or_else(|| {
            object
                .get("date")
                .and_then(serde_json::Value::as_i64)
                .and_then(|value| OffsetDateTime::from_unix_timestamp(value).ok())
        })
}

fn current_message_reply_context(history: &[HistoryMessage], message_id: i32) -> (i32, String) {
    if message_id == 0 {
        return (0, String::new());
    }
    history
        .iter()
        .find(|item| item.message_id == message_id && item.kind == MESSAGE_KIND_TEXT)
        .map(|item| (item.reply_to_id, item.reply_to_name.clone()))
        .unwrap_or_default()
}

fn history_payload_reply_context(
    object: &serde_json::Map<String, serde_json::Value>,
) -> (i32, String) {
    let Some(reply) = object
        .get("reply_to_message")
        .and_then(serde_json::Value::as_object)
    else {
        return (0, String::new());
    };
    (
        i32_field(reply, "message_id"),
        history_payload_sender_name(reply),
    )
}

fn history_payload_sender_name(object: &serde_json::Map<String, serde_json::Value>) -> String {
    nested_display_name(object, "from")
        .or_else(|| nested_string(object, "sender_chat", "title"))
        .unwrap_or_default()
}

fn history_payload_sender_chat_type(object: &serde_json::Map<String, serde_json::Value>) -> String {
    let sender_chat_id = nested_i64(object, "sender_chat", "id");
    let chat_id = nested_i64(object, "chat", "id");
    if sender_chat_id.is_some() && sender_chat_id == chat_id {
        SENDER_TYPE_SAME_CHAT.to_owned()
    } else {
        SENDER_TYPE_CHANNEL.to_owned()
    }
}

fn nested_display_name(
    object: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Option<String> {
    let first = nested_string(object, key, "first_name").unwrap_or_default();
    let last = nested_string(object, key, "last_name").unwrap_or_default();
    let name = format!("{} {}", first.trim(), last.trim())
        .trim()
        .to_owned();
    (!name.is_empty()).then_some(name)
}

fn history_message_newer(left: &HistoryMessage, right: &HistoryMessage) -> Ordering {
    match (left.timestamp, right.timestamp) {
        (Some(left), Some(right)) if left != right => return right.cmp(&left),
        (Some(_), None) => return Ordering::Less,
        (None, Some(_)) => return Ordering::Greater,
        _ => {}
    }
    right
        .message_id
        .cmp(&left.message_id)
        .then_with(|| history_kind_order(right).cmp(&history_kind_order(left)))
}

fn history_kind_order(message: &HistoryMessage) -> i32 {
    match message.kind.as_str() {
        MESSAGE_KIND_TOOL_RESPONSE => 3,
        MESSAGE_KIND_TOOL_REQUEST => 2,
        MESSAGE_KIND_TEXT => 1,
        _ => 0,
    }
}

fn history_message_key(message: &HistoryMessage) -> String {
    if !message.entry_id.trim().is_empty() {
        return message.entry_id.trim().to_owned();
    }
    if message.message_id != 0 {
        return message.message_id.to_string();
    }
    String::new()
}

/// Recognise the media of the reply chain, so the model gets descriptions and transcripts.
async fn materialize_reply_media(
    input: &mut DialogInput,
    asr: Option<&dyn DialogAsrInputMaterializer>,
    vision: Option<&dyn DialogVisionInputMaterializer>,
    now: OffsetDateTime,
) {
    let mut jobs = Vec::new();
    for (depth, message_id) in reply_context_ancestor_ids(&input.history, input.message.reply_to_id)
        .into_iter()
        .enumerate()
    {
        let Some(index) = input.history.iter().position(|message| {
            message.message_id == message_id
                && normalize_history_message_kind(message) == MESSAGE_KIND_TEXT
        }) else {
            continue;
        };
        let message = input.history[index].clone();
        if message.meta.attachments.is_empty() {
            continue;
        }
        let near = depth < REPLY_CHAIN_NEAR_DEPTH;
        let vision = vision.filter(|_| near || message.meta.vision_description.trim().is_empty());
        let mut media = DialogInput {
            context: input.context.clone(),
            user: input.user.clone(),
            message: DialogMessage {
                id: message.message_id,
                text: message.text.clone(),
                normalized: message.text,
                original_text: message.original_text,
                timestamp: message.timestamp,
                reply_to_id: message.reply_to_id,
                reply_to_name: message.reply_to_name,
                meta: message.meta,
            },
            timestamp: Some(now),
            ..DialogInput::default()
        };
        jobs.push(async move {
            if let Some(asr) = asr {
                media = asr.materialize_dialog_asr_input(media, now).await;
            }
            if let Some(vision) = vision {
                media = vision.materialize_dialog_vision_input(media, now).await;
            }
            // Distant pictures reach the model as descriptions only.
            if !near {
                media.multimodal_images.clear();
            }
            (index, media)
        });
    }

    let results = stream::iter(jobs)
        .buffered(REPLY_MEDIA_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    for (index, media) in results {
        input.history[index].text = media.message.text;
        input.history[index].original_text = media.message.original_text;
        input.history[index].meta = media.message.meta;
        for image in media.multimodal_images {
            if !multimodal_image_already_present(&input.multimodal_images, &image) {
                input.multimodal_images.push(image);
            }
        }
    }
}

fn multimodal_image_already_present(
    existing: &[MultimodalImage],
    candidate: &MultimodalImage,
) -> bool {
    let file_unique_id = candidate.file_unique_id.trim();
    let data_url = candidate.data_url.trim();
    existing.iter().any(|image| {
        (!file_unique_id.is_empty() && image.file_unique_id.trim() == file_unique_id)
            || (!data_url.is_empty() && image.data_url.trim() == data_url)
            || image.label == candidate.label
    })
}

fn max_offset_datetime(left: OffsetDateTime, right: OffsetDateTime) -> OffsetDateTime {
    left.max(right)
}

fn non_blank_or(value: &str, fallback: &str) -> String {
    if value.trim().is_empty() {
        fallback.to_owned()
    } else {
        value.trim().to_owned()
    }
}

fn string_field(object: &serde_json::Map<String, serde_json::Value>, key: &str) -> String {
    object
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn i32_field(object: &serde_json::Map<String, serde_json::Value>, key: &str) -> i32 {
    object
        .get(key)
        .and_then(serde_json::Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
        .unwrap_or_default()
}

fn nested_string(
    object: &serde_json::Map<String, serde_json::Value>,
    parent: &str,
    key: &str,
) -> Option<String> {
    object
        .get(parent)
        .and_then(serde_json::Value::as_object)
        .and_then(|nested| nested.get(key))
        .and_then(serde_json::Value::as_str)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn nested_i64(
    object: &serde_json::Map<String, serde_json::Value>,
    parent: &str,
    key: &str,
) -> Option<i64> {
    object
        .get(parent)
        .and_then(serde_json::Value::as_object)
        .and_then(|nested| nested.get(key))
        .and_then(serde_json::Value::as_i64)
}

fn non_zero_i64(value: i64) -> Option<i64> {
    (value != 0).then_some(value)
}

fn membership_blocks_trigger(
    member: Option<&DialogMembership>,
    trigger_at: OffsetDateTime,
) -> bool {
    let Some(member) = member else {
        return false;
    };
    match member.status.as_str() {
        CHAT_MEMBER_STATUS_KICKED => true,
        // A non-member can comment in a discussion group. Only an explicit
        // departure after the triggering message cancels a pending reply.
        CHAT_MEMBER_STATUS_LEFT => member
            .last_left_at
            .is_some_and(|left_at| left_at > trigger_at),
        _ => member.is_member == Some(false),
    }
}

#[cfg(test)]
mod context_artifact_tests {
    use super::*;
    use openplotva_memory::{Card, RetrievedMemory};

    #[test]
    fn canonical_trigger_preserves_intent_only_for_the_unchanged_request() {
        for (original, text, user_id, expected) in [
            ("", "draw a fish", 42, "draw_image"),
            ("draw a fish", "draw a fish", 42, "draw_image"),
            ("draw a fish", "never mind", 42, ""),
            ("draw a fish", "draw a fish", 43, ""),
        ] {
            let scheduled = DialogJobParams {
                chat_id: -100,
                message_id: 7,
                user_id: 42,
                user_full_name: "User".into(),
                message_text: "draw a fish".into(),
                original_text: original.into(),
                meta: serde_json::json!({"requested_tool":"draw_image","draw_request":"a fish"}),
                max_output_tokens: 321,
                thread_id: None,
            };
            let canonical = canonical_dialog_job_params(
                &scheduled,
                HistoryMessage {
                    user_id,
                    text: text.into(),
                    ..Default::default()
                },
            );
            let input = dialog_input_from_job_params_at(&canonical, OffsetDateTime::UNIX_EPOCH);
            assert_eq!(input.message.meta.requested_tool, expected);
            assert_eq!(
                input.message.meta.draw_request,
                if expected.is_empty() { "" } else { "a fish" }
            );
            assert_eq!(input.message.text, text);
            assert_eq!(input.user.id, user_id);
        }
    }

    #[test]
    fn canonical_trigger_keeps_quoted_media_that_history_does_not_store() {
        let attachment = |kind: &str, source: &str, id: &str| openplotva_core::ChatAttachment {
            kind: kind.to_owned(),
            source: source.to_owned(),
            file_unique_id: id.to_owned(),
            ..Default::default()
        };
        let scheduled = DialogJobParams {
            chat_id: -100,
            message_id: 7,
            user_id: 42,
            user_full_name: "User".into(),
            message_text: "make a new video from this one".into(),
            original_text: String::new(),
            meta: serde_json::to_value(ChatMessageMeta {
                attachments: vec![
                    attachment("image", "message", "replaced-by-an-edit"),
                    attachment("image", "quoted", "photo"),
                    attachment("video", "quoted", "video"),
                ],
                ..Default::default()
            })
            .expect("scheduled meta"),
            max_output_tokens: 321,
            thread_id: Some(3),
        };

        let canonical = canonical_dialog_job_params(
            &scheduled,
            HistoryMessage {
                user_id: 42,
                text: "make a new video from this one".into(),
                meta: ChatMessageMeta {
                    attachments: vec![attachment("image", "quoted", "photo")],
                    ..Default::default()
                },
                ..Default::default()
            },
        );

        let input = dialog_input_from_job_params_at(&canonical, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(
            input
                .message
                .meta
                .attachments
                .iter()
                .map(|item| (item.kind.as_str(), item.file_unique_id.as_str()))
                .collect::<Vec<_>>(),
            [("image", "photo"), ("video", "video")]
        );
    }

    #[test]
    fn left_only_cancels_messages_predating_the_departure() {
        let trigger = OffsetDateTime::UNIX_EPOCH + time::Duration::hours(1);
        for (offset_secs, blocked) in [
            (None, false),
            (Some(-1), false),
            (Some(0), false),
            (Some(1), true),
        ] {
            for is_member in [Some(false), None] {
                let member = DialogMembership {
                    status: "left".to_owned(),
                    is_member,
                    last_left_at: offset_secs
                        .map(|seconds| trigger + time::Duration::seconds(seconds)),
                };
                assert_eq!(
                    membership_blocks_trigger(Some(&member), trigger),
                    blocked,
                    "offset_secs={offset_secs:?}, is_member={is_member:?}"
                );
            }
        }
    }

    #[test]
    fn membership_gate_preserves_bans_restrictions_and_unknown_senders() {
        let trigger = OffsetDateTime::UNIX_EPOCH;
        assert!(!membership_blocks_trigger(None, trigger));
        for (status, is_member, blocked) in [
            ("member", None, false),
            ("member", Some(true), false),
            ("restricted", Some(true), false),
            ("restricted", Some(false), true),
            ("kicked", None, true),
            ("kicked", Some(false), true),
        ] {
            let member = DialogMembership {
                status: status.to_owned(),
                is_member,
                last_left_at: Some(trigger + time::Duration::seconds(1)),
            };
            assert_eq!(
                membership_blocks_trigger(Some(&member), trigger),
                blocked,
                "{status} {is_member:?}"
            );
        }
    }

    #[test]
    fn canonical_input_replaces_stale_job_content_and_reply_target() {
        let scheduled = DialogJobParams {
            chat_id: -100,
            message_id: 7,
            user_id: 42,
            user_full_name: "Old".to_owned(),
            message_text: "old".to_owned(),
            original_text: String::new(),
            meta: serde_json::Value::Null,
            max_output_tokens: 321,
            thread_id: None,
        };
        let mut input = dialog_input_from_job_params_at(&scheduled, OffsetDateTime::UNIX_EPOCH);
        input.user.full_name = "Current".to_owned();
        input.message.text = "edited".to_owned();
        input.message.original_text = "old".to_owned();
        input.context.thread_id = Some(99);

        let canonical = dialog_job_params_from_input(&scheduled, &input);

        assert_eq!(canonical.message_text, "edited");
        assert_eq!(canonical.original_text, "old");
        assert_eq!(canonical.user_full_name, "Current");
        assert_eq!(canonical.thread_id, Some(99));
        assert_eq!(canonical.max_output_tokens, 321);
    }

    #[derive(Debug, Default)]
    struct VisionStub {
        read: std::sync::Mutex<Vec<i32>>,
    }

    impl DialogVisionInputMaterializer for VisionStub {
        fn materialize_dialog_vision_input<'a>(
            &'a self,
            mut input: DialogInput,
            _now: OffsetDateTime,
        ) -> crate::vision::DialogVisionInputFuture<'a> {
            let id = input.message.id;
            self.read.lock().expect("read").push(id);
            input.message.meta.vision_description = format!("picture {id}");
            input.multimodal_images.push(MultimodalImage {
                file_unique_id: format!("photo-{id}"),
                label: format!("message_{id}_image_1"),
                ..MultimodalImage::default()
            });
            Box::pin(async move { input })
        }
    }

    #[tokio::test]
    async fn reply_media_reads_distant_undescribed_pictures_past_tool_entries() {
        let message = |id: i32, description: Option<&str>| HistoryMessage {
            message_id: id,
            reply_to_id: id - 1,
            text: format!("message {id}"),
            meta: ChatMessageMeta {
                vision_description: description.unwrap_or_default().to_owned(),
                attachments: description
                    .iter()
                    .map(|_| openplotva_core::ChatAttachment {
                        kind: "image".to_owned(),
                        source: "message".to_owned(),
                        file_unique_id: format!("photo-{id}"),
                        ..Default::default()
                    })
                    .collect(),
                ..ChatMessageMeta::default()
            },
            ..HistoryMessage::default()
        };
        let mut input = DialogInput::default();
        input.message.id = 11;
        input.message.reply_to_id = 10;
        input.history = vec![
            message(10, None),
            HistoryMessage {
                message_id: 9,
                kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
                ..HistoryMessage::default()
            },
            message(9, Some("")),
            message(8, None),
            message(7, None),
            message(6, None),
            message(5, None),
            message(4, Some("already described")),
            message(3, None),
            message(2, Some("")),
        ];
        let vision = VisionStub::default();

        materialize_reply_media(&mut input, None, Some(&vision), OffsetDateTime::UNIX_EPOCH).await;

        let mut read = vision.read.into_inner().expect("read");
        read.sort_unstable();
        assert_eq!(read, [2, 9]);
        let described = input
            .history
            .iter()
            .filter(|message| !message.meta.vision_description.is_empty())
            .map(|message| message.meta.vision_description.as_str())
            .collect::<Vec<_>>();
        assert_eq!(described, ["picture 9", "already described", "picture 2"]);
        assert_eq!(
            input
                .multimodal_images
                .iter()
                .map(|image| image.file_unique_id.as_str())
                .collect::<Vec<_>>(),
            ["photo-9"]
        );
    }

    #[test]
    fn reply_media_deduplicates_stable_file_identity_across_prompt_labels() {
        let existing = vec![MultimodalImage {
            file_unique_id: "telegram-photo".to_owned(),
            label: "quoted_image_1".to_owned(),
            data_url: "data:image/jpeg;base64,one".to_owned(),
            ..MultimodalImage::default()
        }];
        let same_file_from_reply_chain = MultimodalImage {
            file_unique_id: "telegram-photo".to_owned(),
            label: "message_41_image_1".to_owned(),
            data_url: "data:image/jpeg;base64,two".to_owned(),
            ..MultimodalImage::default()
        };

        assert!(multimodal_image_already_present(
            &existing,
            &same_file_from_reply_chain
        ));
        assert!(!multimodal_image_already_present(
            &existing,
            &MultimodalImage {
                file_unique_id: "another-photo".to_owned(),
                label: "message_42_image_1".to_owned(),
                data_url: "data:image/jpeg;base64,other".to_owned(),
                ..MultimodalImage::default()
            }
        ));
    }

    fn card(id: i64, salience: f64, competing: bool, fact: &str) -> Card {
        Card {
            id,
            salience,
            confidence: 0.7,
            card_type: "fact".to_owned(),
            status: if competing {
                CARD_STATUS_COMPETING.to_owned()
            } else {
                "active".to_owned()
            },
            fact_text: fact.to_owned(),
            ..Card::default()
        }
    }

    #[test]
    fn captured_memories_map_score_competing_and_trim_preview() {
        let long = "a".repeat(300);
        let memory = RetrievedMemory {
            cards: vec![
                card(1, 0.9, false, "ada likes tea"),
                card(2, 0.4, true, &long),
            ],
            ..RetrievedMemory::default()
        };
        let captured = captured_memories_from_retrieval(&memory);
        assert_eq!(captured.len(), 2);
        assert_eq!(captured[0].card_id, 1);
        assert_eq!(captured[0].salience, 0.9);
        assert!(!captured[0].competing);
        assert_eq!(captured[0].preview, "ada likes tea");
        assert!(captured[1].competing);
        assert_eq!(captured[1].preview.chars().count(), 120);
    }

    #[test]
    fn captured_memories_cap_at_forty() {
        let cards = (0..60).map(|i| card(i, 0.5, false, "f")).collect();
        let memory = RetrievedMemory {
            cards,
            ..RetrievedMemory::default()
        };
        assert_eq!(captured_memories_from_retrieval(&memory).len(), 40);
    }

    #[test]
    fn artifact_snapshots_persona_settings_and_counts() {
        let mut input = DialogInput::default();
        input.message.id = 100;
        input.context.chat_title = " Tea Club ".to_owned();
        input.persona.mood = "playful".to_owned();
        input.persona.custom_persona = "be terse".to_owned();
        input.persona.profanity = true;
        input.reference_context = vec!["mem a".to_owned(), "mem b".to_owned()];
        input.disable_tools = false;
        input.shield_context = "flag".to_owned();
        input.history = (1..=20)
            .rev()
            .map(|message_id| HistoryMessage {
                message_id,
                kind: MESSAGE_KIND_TEXT.to_owned(),
                text: format!("message {message_id}"),
                ..HistoryMessage::default()
            })
            .collect();
        input.history.extend([
            HistoryMessage {
                message_id: 20,
                kind: MESSAGE_KIND_TOOL_REQUEST.to_owned(),
                ..HistoryMessage::default()
            },
            HistoryMessage {
                message_id: 20,
                kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
                ..HistoryMessage::default()
            },
        ]);
        input.multimodal_images = vec![
            MultimodalImage {
                data_url: "data:image/png;base64,abcd".to_owned(),
                ..MultimodalImage::default()
            },
            MultimodalImage {
                data_url: "data:image/jpeg;base64,xyz".to_owned(),
                ..MultimodalImage::default()
            },
        ];
        let settings = ChatSettings {
            reactivity_percentage: 30,
            enable_profanity: true,
            ..ChatSettings::defaults(-1)
        };
        let artifact = turn_context_artifact(&input, &settings, Vec::new());
        assert_eq!(artifact.chat_title, "Tea Club");
        let persona = artifact.persona.expect("persona snapshot");
        assert_eq!(persona.mood, "playful");
        assert!(persona.custom);
        assert!(persona.profanity);
        assert!(artifact.tools_offered);
        assert!(artifact.shield_on);
        assert_eq!(artifact.reference_context_chars, 10);
        assert_eq!(artifact.history_len, 20);
        assert_eq!(artifact.materialized_history_len, 22);
        assert_eq!(artifact.tool_history_len, 2);
        assert_eq!(artifact.media_count, 2);
        assert_eq!(
            artifact.media_payload_chars,
            i32::try_from(
                input
                    .multimodal_images
                    .iter()
                    .map(|image| image.data_url.chars().count())
                    .sum::<usize>()
            )
            .expect("media chars")
        );
        assert!(
            artifact
                .settings
                .iter()
                .any(|kv| kv.label == "reactivity" && kv.value == "30%")
        );
        assert!(
            artifact
                .settings
                .iter()
                .any(|kv| kv.label == "profanity" && kv.value == "yes")
        );
    }
}
