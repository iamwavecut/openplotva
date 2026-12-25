//! App-level message-to-dialog task scheduling.

use std::{fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

use carapax::types::{
    Chat as TelegramChat, MessageData as TelegramMessageData, ReplyTo as TelegramReplyTo,
    Update as TelegramUpdate, UpdateType, User as TelegramUser,
};
use openplotva_config::AppConfig;
use openplotva_core::{
    ChatMessageMeta, ChatSettings, MessageSender, SENDER_TYPE_USER, UserSettings,
};
use openplotva_dialog::PROVIDER_AIFARM;
use openplotva_taskman::{
    ADMIN_COMMAND_PRIORITY, DIALOG_AIFARM_QUEUE_NAME, DialogJobParams, HIGH_PRIORITY,
    InMemoryTaskQueue, TEXT_QUEUE_NAME, TaskQueueSchedule, clean_unicode_non_printables,
    new_dialog_job_at,
};
use openplotva_telegram::{
    ChatRef, DeleteMessageRequest, DispatcherQueue, OutboundBuildError, PhotoMessageRequest,
    PhotoSource, ReplyMessageRef, ReplyParametersPlan, StickerMessageRequest,
    TELEGRAM_PARSE_MODE_HTML, TelegramClient, TelegramOutboundMethod, TelegramOutboundMethodKind,
    TelegramOutboundResponse, TextMessageRequest, build_delete_message_method,
    escape_telegram_html_text,
};
use openplotva_updates::{
    FetcherMessageContext, HistoryTextEntry, build_fetcher_message_context,
    build_history_text_entry, build_message_meta, fetcher_message_text, parse_if_addressed,
    resolve_draw_prompt_from_message, resolve_message_sender, should_handle_addressed_message,
    should_handle_random_response,
};
use rand::RngExt;
use thiserror::Error;
use time::OffsetDateTime;

use crate::{
    dialog_debounce::InMemoryDialogDebounce,
    dialog_runtime,
    dialog_tools::{ImageScheduler, SongScheduler},
    image_jobs::{
        ImageGenerationError, ImageGenerationRequest, ImageGenerationResult, ImageGenerator,
    },
    permissions::{self, ChatPermissionPolicy, ChatPermissionStore},
    rate_limits::{self, ChatRateLimitPolicy, RateLimitStore, TaskEnqueueRateLimit},
    telegram_activity::{
        TelegramActivityAction, TelegramActivityEffects, TelegramActivityReport,
        TelegramActivityRuntimeEffects,
    },
    updates::UpdateHandler,
    virtual_messages::{
        QueueStickerRequest, QueueTextRequest, VirtualIdFactory, monotonic_virtual_id_factory,
        queue_sticker_message, queue_text_message_parts,
    },
};

/// Boxed future returned by dialog scheduling effects.
pub type DialogMessageFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;
type DialogMessageShortcutSchedulers<'a, Scheduler> = (
    &'a Scheduler,
    Option<&'a dyn ImageScheduler>,
    Option<&'a dyn SongScheduler>,
    Option<&'a dyn DirectDrawApiEffects>,
);
type DialogMessageShortcutEffects<'a> = (
    Option<&'a dyn ImageScheduler>,
    Option<&'a dyn SongScheduler>,
    Option<&'a dyn DirectSongNoticeEffects>,
    Option<&'a dyn DirectDrawApiEffects>,
);

#[derive(Clone, Debug, PartialEq)]
pub struct DialogMessageSchedule<'payload> {
    pub chat_id: i64,
    pub message_id: i32,
    pub sender_id: i64,
    pub user_full_name: String,
    pub message_text: &'payload str,
    pub original_text: &'payload str,
    pub thread_id: Option<i32>,
    pub meta: &'payload ChatMessageMeta,
    pub title: &'static str,
    pub priority: i32,
    pub queue_name: &'payload str,
    pub max_output_tokens: i32,
    pub processing_timeout_seconds: i32,
    pub source_update_id: Option<i64>,
}

/// Result of one dialog scheduling effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DialogMessageScheduleReport {
    pub queue_name: String,
    pub delay: Duration,
    pub replaced: bool,
    pub rate_limited: bool,
}

pub trait DialogMessageScheduler {
    type Error: fmt::Display + Send + Sync + 'static;

    fn schedule_dialog_message<'a>(
        &'a self,
        schedule: DialogMessageSchedule<'a>,
    ) -> DialogMessageFuture<'a, DialogMessageScheduleReport, Self::Error>;
}

pub type DialogTaskDurabilityFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

pub trait DialogTaskDurabilityBarrier: Send + Sync {
    fn durability_barrier(&self, task_id: i64) -> DialogTaskDurabilityFuture<'_>;
}

impl DialogTaskDurabilityBarrier for crate::task_queue::SharedTaskQueueRuntime {
    fn durability_barrier(&self, task_id: i64) -> DialogTaskDurabilityFuture<'_> {
        Box::pin(async move {
            crate::task_queue::SharedTaskQueueRuntime::durability_barrier(self, task_id).await
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopDialogTaskDurabilityBarrier;

impl DialogTaskDurabilityBarrier for NoopDialogTaskDurabilityBarrier {
    fn durability_barrier(&self, _task_id: i64) -> DialogTaskDurabilityFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

pub trait RandomDialogSettingsStore {
    type Error: fmt::Display + Send + Sync + 'static;

    fn random_chat_settings<'a>(
        &'a self,
        chat_id: i64,
    ) -> DialogMessageFuture<'a, Option<ChatSettings>, Self::Error>;

    fn random_user_settings<'a>(
        &'a self,
        user_id: i64,
    ) -> DialogMessageFuture<'a, Option<UserSettings>, Self::Error>;
}

impl RandomDialogSettingsStore for openplotva_storage::PostgresChatSettingsStore {
    type Error = openplotva_storage::StorageError;

    fn random_chat_settings<'a>(
        &'a self,
        chat_id: i64,
    ) -> DialogMessageFuture<'a, Option<ChatSettings>, Self::Error> {
        Box::pin(async move { self.get_chat_settings(chat_id).await })
    }

    fn random_user_settings<'a>(
        &'a self,
        user_id: i64,
    ) -> DialogMessageFuture<'a, Option<UserSettings>, Self::Error> {
        Box::pin(async move { self.get_user_settings(user_id).await })
    }
}

pub trait RandomDialogRng {
    fn random_response_roll(&self) -> i32;
    fn obscenifier_roll(&self) -> i32;
    fn obscenify_variant_roll(&self) -> i32;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ThreadRandomDialogRng;

impl RandomDialogRng for ThreadRandomDialogRng {
    fn random_response_roll(&self) -> i32 {
        rand::rng().random_range(0..100)
    }

    fn obscenifier_roll(&self) -> i32 {
        rand::rng().random_range(0..4)
    }

    fn obscenify_variant_roll(&self) -> i32 {
        rand::rng().random_range(0..5)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RandomObscenifiedTextPlan {
    pub message: TextMessageRequest,
    pub reply_to: ReplyMessageRef,
}

pub trait RandomDialogEffects {
    type Error: fmt::Display + Send + Sync + 'static;

    fn send_random_obscenified_text<'a>(
        &'a self,
        plan: RandomObscenifiedTextPlan,
    ) -> DialogMessageFuture<'a, (), Self::Error>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct DirectSongNoticePlan {
    /// Telegram text request fields.
    pub message: TextMessageRequest,
    /// Replied-to source message.
    pub reply_to: ReplyMessageRef,
    pub delete_after: Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DirectDrawFailurePlan {
    pub sticker: StickerMessageRequest,
    /// Replied-to source message for the sticker.
    pub sticker_reply_to: ReplyMessageRef,
    pub sticker_delete_after: Duration,
    pub failure_notice: DirectSongNoticePlan,
    pub restriction_notice: DirectSongNoticePlan,
}

/// Usage hint for a generation command sent without a subject.
#[derive(Clone, Debug, PartialEq)]
pub struct CommandUsageHintPlan {
    pub notice: DirectSongNoticePlan,
    /// The empty command message; deleted where the bot may delete it.
    pub command_message: DeleteMessageRequest,
}

/// Boxed future returned by direct song notice side effects.
pub type DirectSongNoticeFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
/// Boxed future returned by direct draw failure side effects.
pub type DirectDrawFailureFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

pub trait DirectSongNoticeEffects: Send + Sync {
    fn send_direct_song_notice<'a>(
        &'a self,
        plan: DirectSongNoticePlan,
    ) -> DirectSongNoticeFuture<'a>;

    fn send_direct_draw_failure<'a>(
        &'a self,
        _plan: DirectDrawFailurePlan,
    ) -> DirectDrawFailureFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn send_command_usage_hint<'a>(
        &'a self,
        _plan: CommandUsageHintPlan,
    ) -> DirectSongNoticeFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectDrawApiRequest {
    /// Target Telegram chat ID.
    pub chat_id: i64,
    /// Source message ID to reply to.
    pub message_id: i32,
    /// Caller user ID.
    pub user_id: i64,
    /// Caller display name.
    pub user_full_name: String,
    /// Technical generation prompt after `%`.
    pub prompt: String,
    /// Readable caption, independent from generation instructions.
    pub caption: String,
    /// Forum topic ID.
    pub thread_id: Option<i32>,
    /// Whether the target chat is a forum.
    pub is_forum: bool,
}

/// Result of one direct `%` Draw API send attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectDrawApiResult {
    /// Whether Telegram accepted the generated photo.
    pub sent: bool,
    pub error: Option<String>,
}

/// Structured send failure from the direct `%` Draw API photo path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectDrawApiSendError {
    /// Logged error text.
    pub message: String,
    /// Telegram retry window extracted from a 429 response.
    pub retry_after: Option<Duration>,
    pub permission_error: bool,
}

impl DirectDrawApiSendError {
    fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry_after: None,
            permission_error: false,
        }
    }

    fn from_execute(error: carapax::api::ExecuteError) -> Self {
        let retry_after = rate_limits::telegram_retry_after_from_execute_error(&error);
        let permission_error = permissions::telegram_execute_error_is_permission_error(&error);
        Self {
            message: error.to_string(),
            retry_after,
            permission_error,
        }
    }
}

/// Boxed future returned by direct `%` Draw API effects.
pub type DirectDrawApiFuture<'a> = Pin<Box<dyn Future<Output = DirectDrawApiResult> + Send + 'a>>;

pub trait DirectDrawApiEffects: Send + Sync {
    /// Generate one image through draw-api and send it as a direct Telegram photo reply.
    fn send_direct_draw_api<'a>(&'a self, request: DirectDrawApiRequest)
    -> DirectDrawApiFuture<'a>;
}

/// Sender boundary for the direct `%` Draw API photo artifact.
pub trait DirectDrawApiTelegramSender: Send + Sync {
    fn send_direct_draw_api_photo<'a>(
        &'a self,
        request: PhotoMessageRequest,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<carapax::types::Message, DirectDrawApiSendError>>
                + Send
                + 'a,
        >,
    >;
}

impl DirectDrawApiTelegramSender for TelegramClient {
    fn send_direct_draw_api_photo<'a>(
        &'a self,
        request: PhotoMessageRequest,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<carapax::types::Message, DirectDrawApiSendError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let method = openplotva_telegram::build_photo_message_method(&request)
                .map_err(|error| DirectDrawApiSendError::plain(error.to_string()))?;
            let response = openplotva_telegram::execute_telegram_method(
                self,
                TelegramOutboundMethod::from(method),
            )
            .await
            .map_err(DirectDrawApiSendError::from_execute)?;
            match response {
                TelegramOutboundResponse::Message(message) => Ok(*message),
                _ => Err(DirectDrawApiSendError::plain(
                    "sendPhoto returned non-message response",
                )),
            }
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectDrawApiRateLimitReport {
    /// Whether the direct photo send must be skipped before Telegram transport.
    pub rate_limited: bool,
    pub load_error: Option<String>,
}

/// Rate-limit boundary for direct `%` Draw API photo sends.
pub trait DirectDrawApiRateLimitEffects: Send + Sync {
    fn is_direct_draw_api_rate_limited<'a>(
        &'a self,
        chat_id: i64,
        now: OffsetDateTime,
    ) -> Pin<Box<dyn Future<Output = DirectDrawApiRateLimitReport> + Send + 'a>>;

    /// Store a Telegram retry window after a 429 send error.
    fn set_direct_draw_api_rate_limit<'a>(
        &'a self,
        chat_id: i64,
        retry_after: Duration,
        now: OffsetDateTime,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>>;
}

impl<S> DirectDrawApiRateLimitEffects for ChatRateLimitPolicy<S>
where
    S: RateLimitStore + Send + Sync,
{
    fn is_direct_draw_api_rate_limited<'a>(
        &'a self,
        chat_id: i64,
        now: OffsetDateTime,
    ) -> Pin<Box<dyn Future<Output = DirectDrawApiRateLimitReport> + Send + 'a>> {
        Box::pin(async move {
            let report = self.is_rate_limited_at(chat_id, now).await;
            DirectDrawApiRateLimitReport {
                rate_limited: report.rate_limited,
                load_error: report.load_error,
            }
        })
    }

    fn set_direct_draw_api_rate_limit<'a>(
        &'a self,
        chat_id: i64,
        retry_after: Duration,
        now: OffsetDateTime,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
        Box::pin(async move {
            self.set_rate_limit_at(chat_id, retry_after, now)
                .await
                .save_error
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectDrawApiPermissionReport {
    pub load_error: Option<String>,
    /// Persistent save error ignored after Telegram already rejected the send.
    pub save_error: Option<String>,
}

/// Permission-send-error boundary for direct `%` Draw API photo sends.
pub trait DirectDrawApiPermissionEffects: Send + Sync {
    fn record_direct_draw_api_permission_error<'a>(
        &'a self,
        chat_id: i64,
    ) -> Pin<Box<dyn Future<Output = DirectDrawApiPermissionReport> + Send + 'a>>;
}

impl<S> DirectDrawApiPermissionEffects for ChatPermissionPolicy<S>
where
    S: ChatPermissionStore + Send + Sync,
{
    fn record_direct_draw_api_permission_error<'a>(
        &'a self,
        chat_id: i64,
    ) -> Pin<Box<dyn Future<Output = DirectDrawApiPermissionReport> + Send + 'a>> {
        Box::pin(async move {
            let report = self
                .record_send_permission_error(chat_id, TelegramOutboundMethodKind::SendPhoto)
                .await;
            DirectDrawApiPermissionReport {
                load_error: report.load_error,
                save_error: report.save_error,
            }
        })
    }
}

pub trait DirectDrawApiHistoryStore: Send + Sync {
    fn record_direct_draw_api_history<'a>(
        &'a self,
        entry: HistoryTextEntry,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
}

impl DirectDrawApiHistoryStore for openplotva_storage::PostgresHistoryStore {
    fn record_direct_draw_api_history<'a>(
        &'a self,
        entry: HistoryTextEntry,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            openplotva_storage::PostgresHistoryStore::upsert_history_entry(
                self,
                openplotva_storage::HistoryEntryUpsert {
                    bucket_day: entry.occurred_at.date(),
                    chat_id: entry.chat_id,
                    thread_id: entry.thread_id,
                    message_id: entry.message_id,
                    entry_id: &entry.entry_id,
                    kind: &entry.kind,
                    role: &entry.role,
                    occurred_at: entry.occurred_at,
                    sender_id: entry.sender_id,
                    payload: &entry.payload,
                },
            )
            .await
            .map_err(|error| error.to_string())
        })
    }
}

/// Runtime direct `%` Draw API effects backed by the draw-api generator and Telegram.
#[derive(Clone)]
pub struct DirectDrawApiRuntimeEffects<Generator, Sender = TelegramClient> {
    generator: Generator,
    sender: Sender,
    history: Option<Arc<dyn DirectDrawApiHistoryStore>>,
    rate_limits: Option<Arc<dyn DirectDrawApiRateLimitEffects>>,
    permissions: Option<Arc<dyn DirectDrawApiPermissionEffects>>,
    bot_id: i64,
}

impl<Generator> DirectDrawApiRuntimeEffects<Generator, TelegramClient> {
    /// Build runtime effects with the real Telegram client.
    #[must_use]
    pub fn new(telegram: TelegramClient, generator: Generator) -> Self {
        Self {
            generator,
            sender: telegram,
            history: None,
            rate_limits: None,
            permissions: None,
            bot_id: 0,
        }
    }
}

impl<Generator, Sender> DirectDrawApiRuntimeEffects<Generator, Sender> {
    /// Build runtime effects with an injectable sender for contract tests.
    #[must_use]
    pub fn with_sender(sender: Sender, generator: Generator) -> Self {
        Self {
            generator,
            sender,
            history: None,
            rate_limits: None,
            permissions: None,
            bot_id: 0,
        }
    }

    #[must_use]
    pub fn with_history_store(
        mut self,
        history: Arc<dyn DirectDrawApiHistoryStore>,
        bot_id: i64,
    ) -> Self {
        self.history = Some(history);
        self.bot_id = bot_id;
        self
    }

    #[must_use]
    pub fn with_send_policies(
        mut self,
        rate_limits: Arc<dyn DirectDrawApiRateLimitEffects>,
        permissions: Arc<dyn DirectDrawApiPermissionEffects>,
    ) -> Self {
        self.rate_limits = Some(rate_limits);
        self.permissions = Some(permissions);
        self
    }
}

impl<Generator, Sender> fmt::Debug for DirectDrawApiRuntimeEffects<Generator, Sender> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectDrawApiRuntimeEffects")
            .finish_non_exhaustive()
    }
}

impl<Generator, Sender> DirectDrawApiEffects for DirectDrawApiRuntimeEffects<Generator, Sender>
where
    Generator: ImageGenerator + Send + Sync,
    Sender: DirectDrawApiTelegramSender,
{
    fn send_direct_draw_api<'a>(
        &'a self,
        request: DirectDrawApiRequest,
    ) -> DirectDrawApiFuture<'a> {
        Box::pin(async move {
            if let Some(rate_limits) = self.rate_limits.as_ref() {
                let report = rate_limits
                    .is_direct_draw_api_rate_limited(request.chat_id, OffsetDateTime::now_utc())
                    .await;
                if let Some(load_error) = report.load_error.as_deref() {
                    tracing::debug!(
                        chat_id = request.chat_id,
                        %load_error,
                        "failed to load Telegram rate-limit state before direct draw-api generation"
                    );
                }
                if report.rate_limited {
                    return DirectDrawApiResult {
                        sent: false,
                        error: Some("rate limited".to_owned()),
                    };
                }
            }
            let generation = ImageGenerationRequest {
                chat_id: request.chat_id,
                message_id: request.message_id,
                user_id: request.user_id,
                user_full_name: request.user_full_name.clone(),
                thread_id: request.thread_id,
                prompt: request.prompt.clone(),
                caption_text: if request.caption.trim().is_empty() {
                    request.prompt.clone()
                } else {
                    request.caption.clone()
                },
                ..ImageGenerationRequest::default()
            };
            let result = match self.generator.generate_image(generation).await {
                Ok(result) => result,
                Err(ImageGenerationError::Forbidden) => {
                    return DirectDrawApiResult {
                        sent: false,
                        error: Some("forbidden".to_owned()),
                    };
                }
                Err(ImageGenerationError::Provider(message)) => {
                    return DirectDrawApiResult {
                        sent: false,
                        error: Some(message),
                    };
                }
            };
            let Some(photo) = direct_draw_api_photo_request(&request, &result) else {
                return DirectDrawApiResult {
                    sent: false,
                    error: Some("draw-api returned empty result".to_owned()),
                };
            };
            match self.sender.send_direct_draw_api_photo(photo).await {
                Ok(message) => {
                    if let Some(error) = self.record_sent_history(message).await {
                        tracing::debug!(%error, "failed to record direct draw-api sent history");
                    }
                    DirectDrawApiResult {
                        sent: true,
                        error: None,
                    }
                }
                Err(error) => {
                    self.record_direct_send_error(request.chat_id, &error).await;
                    DirectDrawApiResult {
                        sent: false,
                        error: Some(error.message),
                    }
                }
            }
        })
    }
}

impl<Generator, Sender> DirectDrawApiRuntimeEffects<Generator, Sender> {
    async fn record_direct_send_error(&self, chat_id: i64, error: &DirectDrawApiSendError) {
        if let (Some(retry_after), Some(rate_limits)) =
            (error.retry_after, self.rate_limits.as_ref())
            && let Some(save_error) = rate_limits
                .set_direct_draw_api_rate_limit(chat_id, retry_after, OffsetDateTime::now_utc())
                .await
        {
            tracing::warn!(
                chat_id,
                retry_after_seconds = retry_after.as_secs(),
                %save_error,
                "failed to persist Telegram rate-limit state after direct draw-api photo error"
            );
        }
        if error.permission_error
            && let Some(permissions) = self.permissions.as_ref()
        {
            let report = permissions
                .record_direct_draw_api_permission_error(chat_id)
                .await;
            if let Some(load_error) = report.load_error.as_deref() {
                tracing::warn!(
                    chat_id,
                    %load_error,
                    "failed to load chat permission state after direct draw-api photo permission error"
                );
            }
            if let Some(save_error) = report.save_error.as_deref() {
                tracing::warn!(
                    chat_id,
                    %save_error,
                    "failed to persist chat permission state after direct draw-api photo permission error"
                );
            }
        }
    }

    async fn record_sent_history(&self, message: carapax::types::Message) -> Option<String> {
        let history = self.history.as_ref()?;
        let entry = sent_message_history_entry(&message, self.bot_id)?;
        history.record_direct_draw_api_history(entry).await.err()
    }
}

/// Dispatcher-backed sender for the ephemeral draw queue-position notice: the
/// dispatcher tracks the sent message in the ephemeral store, and the existing
/// cleanup worker deletes it after the notice TTL.
#[derive(Clone)]
pub struct DrawQueueNoticeDispatcherSender {
    queue: Arc<DispatcherQueue>,
    next_virtual_id: VirtualIdFactory,
    rewriter: Option<Arc<dyn crate::notice_rewrite::NoticeRewriter>>,
}

impl DrawQueueNoticeDispatcherSender {
    #[must_use]
    pub fn new(queue: Arc<DispatcherQueue>) -> Self {
        Self {
            queue,
            next_virtual_id: monotonic_virtual_id_factory("draw-queue-notice-vmsg"),
            rewriter: None,
        }
    }

    /// Reword notices in the chat's voice; the fixed text stays the fallback.
    #[must_use]
    pub fn with_rewriter(
        mut self,
        rewriter: Arc<dyn crate::notice_rewrite::NoticeRewriter>,
    ) -> Self {
        self.rewriter = Some(rewriter);
        self
    }

    /// The reworded notice as Telegram HTML, or the fixed text in its own render mode.
    async fn notice_text(
        &self,
        chat_id: i64,
        request_text: &str,
        notice: &crate::notice_rewrite::ServiceNotice,
        fixed_text: String,
        fixed_render_as: String,
    ) -> (String, String) {
        if let Some(rewriter) = self.rewriter.as_deref()
            && let Some(text) = rewriter.rewrite(chat_id, request_text, notice).await
        {
            return (text, TELEGRAM_PARSE_MODE_HTML.to_owned());
        }
        (fixed_text, fixed_render_as)
    }
}

impl fmt::Debug for DrawQueueNoticeDispatcherSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DrawQueueNoticeDispatcherSender")
            .finish_non_exhaustive()
    }
}

impl crate::dialog_tools::DrawQueueNoticeSender for DrawQueueNoticeDispatcherSender {
    fn send_draw_queue_notice<'a>(
        &'a self,
        notice: crate::dialog_tools::DrawQueueNotice,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let chat_id = notice.chat_id;
            let message_thread_id = i64::from(notice.thread_id.unwrap_or_default());
            let is_topic_message = notice.thread_id.is_some();
            let chat = ChatRef {
                direct_messages_topic_id: None,
                id: chat_id,
                is_forum: is_topic_message,
            };
            let (text, render_as) = self
                .notice_text(
                    chat_id,
                    &notice.request_text,
                    &notice.notice,
                    notice.text,
                    notice.render_as,
                )
                .await;
            let request = TextMessageRequest {
                chat: Some(chat),
                message_thread_id,
                disable_notification: false,
                allow_sending_without_reply: Some(true),
                text,
                render_as,
                reply_markup: None,
            };
            let reply_to = ReplyMessageRef {
                message_id: i64::from(notice.reply_to_message_id),
                chat,
                is_topic_message,
                message_thread_id,
            };
            let result = queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: false,
                    debounce_key: None,
                    message: &request,
                    reply_to: Some(&reply_to),
                    immediate_first: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: Some(notice.delete_after),
                },
                || (self.next_virtual_id)(),
            )
            .await;
            if let Err(error) = result {
                tracing::warn!(chat_id, %error, "failed to queue draw queue-position notice");
            }
        })
    }
}

impl crate::dialog_tools::ImageFallbackNoticeSender for DrawQueueNoticeDispatcherSender {
    fn send_image_fallback_notice<'a>(
        &'a self,
        request: &'a crate::dialog_tools::DrawImageScheduleRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), openplotva_dialog::ToolboxError>> + Send + 'a>>
    {
        Box::pin(async move {
            let message_thread_id = i64::from(request.thread_id.unwrap_or_default());
            let chat = ChatRef {
                direct_messages_topic_id: None,
                id: request.chat_id,
                is_forum: request.thread_id.is_some(),
            };
            let (text, render_as) = self
                .notice_text(
                    request.chat_id,
                    &request.message_text,
                    &crate::notice_rewrite::ServiceNotice::VipEditFallback,
                    crate::dialog_tools::IMAGE_EDIT_FALLBACK_NOTICE.to_owned(),
                    String::new(),
                )
                .await;
            let message = TextMessageRequest {
                chat: Some(chat),
                message_thread_id,
                disable_notification: false,
                allow_sending_without_reply: Some(true),
                text,
                render_as,
                reply_markup: None,
            };
            let reply_to = ReplyMessageRef {
                message_id: i64::from(request.message_id),
                chat,
                is_topic_message: request.thread_id.is_some(),
                message_thread_id,
            };
            queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: true,
                    debounce_key: None,
                    message: &message,
                    reply_to: Some(&reply_to),
                    immediate_first: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: None,
                },
                || (self.next_virtual_id)(),
            )
            .await?;
            Ok(())
        })
    }
}

/// Dispatcher-backed random-response effects.
#[derive(Clone)]
pub struct RandomDialogDispatcherEffects {
    queue: Arc<DispatcherQueue>,
    next_virtual_id: VirtualIdFactory,
    /// Deletes an empty command message directly: the bot may lack the right, and a
    /// refused delete must not wait in the outbound queue.
    telegram: Option<TelegramClient>,
}

impl RandomDialogDispatcherEffects {
    /// Build random-response effects backed by the normal outbound dispatcher.
    #[must_use]
    pub fn new(queue: Arc<DispatcherQueue>) -> Self {
        Self {
            queue,
            next_virtual_id: monotonic_virtual_id_factory("random-dialog-vmsg"),
            telegram: None,
        }
    }

    /// Delete empty command messages through this client.
    #[must_use]
    pub fn with_telegram(mut self, telegram: TelegramClient) -> Self {
        self.telegram = Some(telegram);
        self
    }

    /// Override virtual-message ID generation for deterministic tests.
    #[must_use]
    pub fn with_virtual_id_factory(mut self, next_virtual_id: VirtualIdFactory) -> Self {
        self.next_virtual_id = next_virtual_id;
        self
    }
}

impl fmt::Debug for RandomDialogDispatcherEffects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RandomDialogDispatcherEffects")
            .finish_non_exhaustive()
    }
}

impl RandomDialogEffects for RandomDialogDispatcherEffects {
    type Error = RandomDialogEffectError;

    fn send_random_obscenified_text<'a>(
        &'a self,
        plan: RandomObscenifiedTextPlan,
    ) -> DialogMessageFuture<'a, (), Self::Error> {
        Box::pin(async move {
            queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: false,
                    debounce_key: None,
                    message: &plan.message,
                    reply_to: Some(&plan.reply_to),
                    immediate_first: false,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: None,
                },
                || (self.next_virtual_id)(),
            )
            .await?;
            Ok(())
        })
    }
}

impl DirectSongNoticeEffects for RandomDialogDispatcherEffects {
    fn send_command_usage_hint<'a>(
        &'a self,
        plan: CommandUsageHintPlan,
    ) -> DirectSongNoticeFuture<'a> {
        Box::pin(async move {
            self.send_direct_song_notice(plan.notice).await?;
            let Some(telegram) = &self.telegram else {
                return Ok(());
            };
            let method = build_delete_message_method(&plan.command_message)
                .map_err(|error| error.to_string())?;
            if let Err(error) =
                openplotva_telegram::execute_telegram_method(telegram, method.into()).await
            {
                tracing::debug!(
                    chat_id = plan.command_message.chat_id,
                    message_id = plan.command_message.message_id,
                    %error,
                    "empty command message stays: the bot may not delete it"
                );
            }
            Ok(())
        })
    }

    fn send_direct_song_notice<'a>(
        &'a self,
        plan: DirectSongNoticePlan,
    ) -> DirectSongNoticeFuture<'a> {
        Box::pin(async move {
            queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: false,
                    debounce_key: None,
                    message: &plan.message,
                    reply_to: Some(&plan.reply_to),
                    immediate_first: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: Some(plan.delete_after),
                },
                || (self.next_virtual_id)(),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }

    fn send_direct_draw_failure<'a>(
        &'a self,
        plan: DirectDrawFailurePlan,
    ) -> DirectDrawFailureFuture<'a> {
        Box::pin(async move {
            queue_sticker_message(
                &self.queue,
                QueueStickerRequest {
                    message: &plan.sticker,
                    reply_to: Some(&plan.sticker_reply_to),
                    immediate: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: Some(plan.sticker_delete_after),
                },
                || (self.next_virtual_id)(),
            )
            .await
            .map_err(|error| error.to_string())?;
            queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: false,
                    debounce_key: None,
                    message: &plan.failure_notice.message,
                    reply_to: Some(&plan.failure_notice.reply_to),
                    immediate_first: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: Some(plan.failure_notice.delete_after),
                },
                || (self.next_virtual_id)(),
            )
            .await
            .map_err(|error| error.to_string())?;
            queue_text_message_parts(
                &self.queue,
                QueueTextRequest {
                    protected: false,
                    debounce_key: None,
                    message: &plan.restriction_notice.message,
                    reply_to: Some(&plan.restriction_notice.reply_to),
                    immediate_first: true,
                    bypass_chat_restrictions: false,
                    ephemeral_delete_after: Some(plan.restriction_notice.delete_after),
                },
                || (self.next_virtual_id)(),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }
}

/// Errors from dispatcher-backed random-response side effects.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum RandomDialogEffectError {
    #[error("queue random obscenified text: {0}")]
    Queue(#[from] OutboundBuildError),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DialogTypingActionReport {
    SkippedInvalidRequest,
    SkippedPermission,
    /// Telegram accepted `sendChatAction`.
    Sent,
    /// Telegram rejected `sendChatAction`; scheduling still proceeds.
    SendFailed {
        message: String,
    },
}

const DIALOG_TYPING_ACTION_TIMEOUT: Duration = Duration::from_secs(3);

pub trait DialogTypingActionEffects {
    fn send_dialog_typing_action<'a>(
        &'a self,
        chat_id: i64,
        thread_id: Option<i32>,
    ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>>;
}

/// No-op typing effects used by tests and pure schedulers.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopDialogTypingActionEffects;

impl DialogTypingActionEffects for NoopDialogTypingActionEffects {
    fn send_dialog_typing_action<'a>(
        &'a self,
        _chat_id: i64,
        _thread_id: Option<i32>,
    ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>> {
        Box::pin(async { DialogTypingActionReport::SkippedInvalidRequest })
    }
}

/// Runtime typing effects backed by direct Telegram `sendChatAction`.
#[derive(Clone)]
pub struct DialogTypingActionRuntimeEffects<Store> {
    activity: TelegramActivityRuntimeEffects<Store>,
}

impl<Store> DialogTypingActionRuntimeEffects<Store> {
    #[must_use]
    pub fn new(
        telegram: openplotva_telegram::TelegramClient,
        permissions: Arc<ChatPermissionPolicy<Store>>,
    ) -> Self {
        Self {
            activity: TelegramActivityRuntimeEffects::new(telegram, permissions),
        }
    }
}

impl<Store> fmt::Debug for DialogTypingActionRuntimeEffects<Store> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DialogTypingActionRuntimeEffects")
            .finish_non_exhaustive()
    }
}

impl<Store> DialogTypingActionEffects for DialogTypingActionRuntimeEffects<Store>
where
    Store: ChatPermissionStore + Send + Sync,
{
    fn send_dialog_typing_action<'a>(
        &'a self,
        chat_id: i64,
        thread_id: Option<i32>,
    ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>> {
        Box::pin(async move {
            match self
                .activity
                .send_activity_action(chat_id, thread_id, TelegramActivityAction::Typing)
                .await
            {
                TelegramActivityReport::SkippedDisabled
                | TelegramActivityReport::SkippedInvalidRequest => {
                    DialogTypingActionReport::SkippedInvalidRequest
                }
                TelegramActivityReport::SkippedPermission => {
                    DialogTypingActionReport::SkippedPermission
                }
                TelegramActivityReport::Sent => DialogTypingActionReport::Sent,
                TelegramActivityReport::SendFailed { message } => {
                    DialogTypingActionReport::SendFailed { message }
                }
            }
        })
    }
}

/// Concrete dialog scheduler backed by the shared Rust-native task queue and debounce store.
#[derive(Clone)]
pub struct TaskmanDialogMessageScheduler {
    queue: Arc<InMemoryTaskQueue>,
    debounce: Arc<InMemoryDialogDebounce>,
    debounce_delay: Duration,
    typing: Arc<dyn DialogTypingActionEffects + Send + Sync>,
    durability: Arc<dyn DialogTaskDurabilityBarrier>,
    task_enqueue_rate_limit: Option<Arc<dyn TaskEnqueueRateLimit>>,
}

impl TaskmanDialogMessageScheduler {
    #[must_use]
    pub fn new(
        queue: Arc<InMemoryTaskQueue>,
        debounce: Arc<InMemoryDialogDebounce>,
        debounce_delay: Duration,
        durability: Arc<dyn DialogTaskDurabilityBarrier>,
    ) -> Self {
        Self {
            queue,
            debounce,
            debounce_delay,
            typing: Arc::new(NoopDialogTypingActionEffects),
            durability,
            task_enqueue_rate_limit: None,
        }
    }

    #[must_use]
    pub fn with_typing_effects(
        mut self,
        typing: Arc<dyn DialogTypingActionEffects + Send + Sync>,
    ) -> Self {
        self.typing = typing;
        self
    }

    #[must_use]
    pub fn with_task_enqueue_rate_limit(
        mut self,
        rate_limit: Arc<dyn TaskEnqueueRateLimit>,
    ) -> Self {
        self.task_enqueue_rate_limit = Some(rate_limit);
        self
    }
}

struct TaskEnqueueGrowObserver {
    rate_limit: Arc<dyn TaskEnqueueRateLimit>,
}

impl crate::dialog_debounce::DialogDebounceAssignObserver for TaskEnqueueGrowObserver {
    fn assigned<'a>(
        &'a self,
        key: crate::dialog_debounce::DialogDebounceKey,
        queue_name: &'a str,
        _task_id: i64,
    ) -> crate::dialog_debounce::DialogDebounceAssignObserverFuture<'a> {
        Box::pin(async move {
            let report = self
                .rate_limit
                .grow_task_enqueue_rate_limit(key.chat_id, key.user_id, OffsetDateTime::now_utc())
                .await;
            if !report.save_errors.is_empty() {
                tracing::warn!(
                    chat_id = key.chat_id,
                    user_id = key.user_id,
                    queue_name,
                    errors = ?report.save_errors,
                    "failed to persist task enqueue rate-limit timestamps"
                );
            }
        })
    }
}

impl fmt::Debug for TaskmanDialogMessageScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskmanDialogMessageScheduler")
            .field("debounce_delay", &self.debounce_delay)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Error)]
pub enum TaskmanDialogMessageSchedulerError {
    #[error("serialize dialog metadata: {0}")]
    SerializeMeta(#[from] serde_json::Error),
    #[error("persist dialog task {task_id} before Telegram activity: {message}")]
    Durability { task_id: i64, message: String },
}

impl DialogMessageScheduler for TaskmanDialogMessageScheduler {
    type Error = TaskmanDialogMessageSchedulerError;

    fn schedule_dialog_message<'a>(
        &'a self,
        schedule: DialogMessageSchedule<'a>,
    ) -> DialogMessageFuture<'a, DialogMessageScheduleReport, Self::Error> {
        Box::pin(async move {
            let key = crate::dialog_debounce::DialogDebounceKey {
                chat_id: schedule.chat_id,
                user_id: schedule.sender_id,
                thread_id: schedule.thread_id.unwrap_or_default().into(),
            };
            // An admin shortcut neither waits for the debounce nor counts against the limit.
            let admin_command = schedule.meta.admin_command;
            if !admin_command && let Some(rate_limit) = self.task_enqueue_rate_limit.as_deref() {
                let report = rate_limit
                    .check_task_enqueue_rate_limit(
                        schedule.chat_id,
                        schedule.sender_id,
                        OffsetDateTime::now_utc(),
                    )
                    .await;
                if report.limited {
                    tracing::warn!(
                        chat_id = schedule.chat_id,
                        user_id = schedule.sender_id,
                        queue_name = schedule.queue_name,
                        scope = ?report.scope,
                        error = ?report.error,
                        "task enqueue rate limit blocked dialog job assignment"
                    );
                    return Ok(DialogMessageScheduleReport {
                        queue_name: schedule.queue_name.to_owned(),
                        delay: Duration::ZERO,
                        replaced: false,
                        rate_limited: true,
                    });
                }
            }
            let now = OffsetDateTime::now_utc();
            let delay = if admin_command {
                Duration::ZERO
            } else {
                InMemoryDialogDebounce::delay_or_default(self.debounce_delay)
            };
            let params = DialogJobParams {
                chat_id: schedule.chat_id,
                message_id: schedule.message_id,
                user_id: schedule.sender_id,
                user_full_name: schedule.user_full_name.clone(),
                message_text: clean_unicode_non_printables(schedule.message_text),
                original_text: schedule.original_text.trim().to_owned(),
                meta: {
                    let mut meta = serde_json::to_value(schedule.meta)?;
                    meta["dialog_trigger"] =
                        serde_json::json!(if schedule.title == "dialog (random)" {
                            "random"
                        } else {
                            "addressed"
                        });
                    use std::hash::{Hash, Hasher};
                    let mut hash = std::collections::hash_map::DefaultHasher::new();
                    (schedule.chat_id, schedule.message_id).hash(&mut hash);
                    meta["gift_opportunity"] = serde_json::json!(
                        schedule.title == "dialog (random)" && hash.finish().is_multiple_of(100)
                    );
                    meta
                },
                max_output_tokens: schedule.max_output_tokens,
                thread_id: schedule.thread_id,
            };
            let job = new_dialog_job_at(params.clone(), now)
                .with_name(schedule.title)
                .with_priority(schedule.priority)
                .with_processing_timeout_seconds(schedule.processing_timeout_seconds)
                .with_dialog_max_output_tokens(schedule.max_output_tokens);

            let assign_observer = self.task_enqueue_rate_limit.as_ref().map(|rate_limit| {
                Arc::new(TaskEnqueueGrowObserver {
                    rate_limit: Arc::clone(rate_limit),
                }) as Arc<dyn crate::dialog_debounce::DialogDebounceAssignObserver>
            });
            let source_update_ids = schedule.source_update_id.into_iter().collect::<Vec<_>>();
            let report = self.debounce.schedule(
                key,
                schedule.message_id,
                schedule.queue_name,
                job,
                TaskQueueSchedule {
                    available_at: Some(
                        now.checked_add(
                            time::Duration::try_from(delay)
                                .expect("dialog debounce delay fits time::Duration"),
                        )
                        .expect("dialog debounce availability fits OffsetDateTime"),
                    ),
                    debounce_key: Some(key.durable_debounce_key()),
                    lane_key: Some(key.durable_lane_key()),
                    source_update_ids,
                    latest_update_id: schedule.source_update_id,
                    pending_dialog_inputs: vec![params],
                },
                self.queue.as_ref().clone(),
                delay,
            );
            self.durability
                .durability_barrier(report.task_id)
                .await
                .map_err(|message| TaskmanDialogMessageSchedulerError::Durability {
                    task_id: report.task_id,
                    message,
                })?;
            self.debounce.arm_timer(key, &report, assign_observer);

            if !report.reused {
                spawn_dialog_typing_action(
                    Arc::clone(&self.typing),
                    schedule.chat_id,
                    schedule.message_id,
                    schedule.thread_id,
                );
            }

            Ok(DialogMessageScheduleReport {
                queue_name: schedule.queue_name.to_owned(),
                delay: report.delay,
                replaced: report.replaced,
                rate_limited: false,
            })
        })
    }
}

fn spawn_dialog_typing_action(
    typing: Arc<dyn DialogTypingActionEffects + Send + Sync>,
    chat_id: i64,
    message_id: i32,
    thread_id: Option<i32>,
) {
    tokio::spawn(async move {
        match tokio::time::timeout(
            DIALOG_TYPING_ACTION_TIMEOUT,
            typing.send_dialog_typing_action(chat_id, thread_id),
        )
        .await
        {
            Ok(DialogTypingActionReport::SendFailed { message }) => {
                tracing::debug!(
                    chat_id,
                    message_id,
                    %message,
                    "failed to send dialog typing action"
                );
            }
            Err(_) => {
                tracing::debug!(
                    chat_id,
                    message_id,
                    timeout_ms = DIALOG_TYPING_ACTION_TIMEOUT.as_millis(),
                    "timed out sending detached dialog typing action"
                );
            }
            Ok(
                DialogTypingActionReport::SkippedInvalidRequest
                | DialogTypingActionReport::SkippedPermission
                | DialogTypingActionReport::Sent,
            ) => {}
        }
    });
}

/// Runtime config for addressed-dialog message scheduling.
#[derive(Clone, Debug, PartialEq)]
pub struct DialogMessageUpdateConfig {
    pub bot_user: TelegramUser,
    pub queue_name: String,
    pub use_aifarm_budgets: bool,
    pub aifarm_max_tokens: i32,
    pub aifarm_random_max_tokens: i32,
    pub aifarm_default_max_tokens: i32,
    pub aifarm_long_max_tokens: i32,
    pub processing_timeout_seconds: i32,
    /// Global admins; only they get the `%` Draw API shortcut.
    pub admin_ids: Vec<i64>,
}

impl DialogMessageUpdateConfig {
    #[must_use]
    pub fn from_app_config(config: &AppConfig, bot_user: TelegramUser) -> Self {
        let provider = dialog_runtime::configured_dialog_provider_name(config);
        let use_aifarm_budgets = is_primary_aifarm_dialog_provider(&provider);
        Self {
            bot_user,
            queue_name: if use_aifarm_budgets {
                DIALOG_AIFARM_QUEUE_NAME.to_owned()
            } else {
                TEXT_QUEUE_NAME.to_owned()
            },
            use_aifarm_budgets,
            aifarm_max_tokens: config.llm.dialog.aifarm_max_tokens,
            aifarm_random_max_tokens: config.llm.dialog.aifarm_random_max_tokens,
            aifarm_default_max_tokens: config.llm.dialog.aifarm_default_max_tokens,
            aifarm_long_max_tokens: config.llm.dialog.aifarm_long_max_tokens,
            // The session hard cap plus margin keeps taskman's expired-
            // processing re-delivery from firing while a session is still
            // legitimately running; clamped here so a low
            // DIALOG_TASK_TIMEOUT_SECONDS cannot undercut it.
            processing_timeout_seconds: config
                .llm
                .dialog
                .task_timeout_seconds
                .max(300)
                .max(config.llm.history_summary.timeout_seconds)
                .max(config.llm.dialog.session_hard_cap_secs.saturating_add(120)),
            admin_ids: config.admins.admin_ids.clone(),
        }
    }
}

/// Route chosen by the addressed-dialog update handler.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DialogMessageUpdateRoute {
    Delegated,
    IgnoredInvalidMessage,
    SkippedBotSampling,
    SkippedEmptyDialogTrigger,
    SkippedTaskRateLimit,
    RandomSkippedReactivityOff,
    RandomSkippedGate,
    RandomSkippedUserDisabled,
    RandomSkippedRoll {
        reactivity: i32,
        roll: i32,
    },
    RandomObscenified {
        text: String,
        send_error: Option<String>,
    },
    Scheduled {
        queue_name: String,
        delay: Duration,
        replaced: bool,
    },
    DrawImageScheduled {
        status: String,
        no_reply: bool,
    },
    SongScheduled {
        status: String,
        no_reply: bool,
    },
    DirectDrawApi {
        sent: bool,
        error: Option<String>,
    },
    SongMissingTopic,
    ImageEditMissingPrompt,
    /// A generation command without a subject: the bot showed how to use it.
    CommandUsageHint,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum DialogMessageUpdateError {
    #[error("schedule dialog message: {message}")]
    Schedule { message: String },
    #[error("schedule draw image: {message}")]
    ScheduleDraw { message: String },
    #[error("schedule song: {message}")]
    ScheduleSong { message: String },
    #[error("downstream update handler: {message}")]
    Downstream { message: String },
}

#[derive(Clone)]
pub struct DialogMessageUpdateHandler<Scheduler, Settings, Effects, Rng, Next> {
    scheduler: Arc<Scheduler>,
    image_scheduler: Option<Arc<dyn ImageScheduler>>,
    song_scheduler: Option<Arc<dyn SongScheduler>>,
    direct_draw_api_effects: Option<Arc<dyn DirectDrawApiEffects>>,
    settings: Arc<Settings>,
    effects: Arc<Effects>,
    rng: Arc<Rng>,
    config: DialogMessageUpdateConfig,
    next: Arc<Next>,
    gate_counters: Option<Arc<crate::ingestion_telemetry::IngestionGateCounters>>,
}

impl<Scheduler, Settings, Effects, Rng, Next> fmt::Debug
    for DialogMessageUpdateHandler<Scheduler, Settings, Effects, Rng, Next>
where
    Scheduler: fmt::Debug,
    Settings: fmt::Debug,
    Effects: fmt::Debug,
    Rng: fmt::Debug,
    Next: fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DialogMessageUpdateHandler")
            .field("scheduler", &self.scheduler)
            .field(
                "image_scheduler",
                &self.image_scheduler.as_ref().map(|_| "configured"),
            )
            .field(
                "song_scheduler",
                &self.song_scheduler.as_ref().map(|_| "configured"),
            )
            .field(
                "direct_draw_api_effects",
                &self.direct_draw_api_effects.as_ref().map(|_| "configured"),
            )
            .field("settings", &self.settings)
            .field("effects", &self.effects)
            .field("rng", &self.rng)
            .field("config", &self.config)
            .field("next", &self.next)
            .finish()
    }
}

impl<Scheduler, Settings, Effects, Rng, Next>
    DialogMessageUpdateHandler<Scheduler, Settings, Effects, Rng, Next>
{
    pub fn new(
        scheduler: Arc<Scheduler>,
        settings: Arc<Settings>,
        effects: Arc<Effects>,
        rng: Arc<Rng>,
        config: DialogMessageUpdateConfig,
        next: Arc<Next>,
    ) -> Self {
        Self {
            scheduler,
            image_scheduler: None,
            song_scheduler: None,
            direct_draw_api_effects: None,
            settings,
            effects,
            rng,
            config,
            next,
            gate_counters: None,
        }
    }

    #[must_use]
    pub fn with_gate_counters(
        mut self,
        counters: Arc<crate::ingestion_telemetry::IngestionGateCounters>,
    ) -> Self {
        self.gate_counters = Some(counters);
        self
    }

    #[must_use]
    pub fn with_image_scheduler(mut self, image_scheduler: Arc<dyn ImageScheduler>) -> Self {
        self.image_scheduler = Some(image_scheduler);
        self
    }

    #[must_use]
    pub fn with_song_scheduler(mut self, song_scheduler: Arc<dyn SongScheduler>) -> Self {
        self.song_scheduler = Some(song_scheduler);
        self
    }

    #[must_use]
    pub fn with_direct_draw_api_effects(mut self, effects: Arc<dyn DirectDrawApiEffects>) -> Self {
        self.direct_draw_api_effects = Some(effects);
        self
    }
}

impl<Scheduler, Settings, Effects, Rng, Next> UpdateHandler
    for DialogMessageUpdateHandler<Scheduler, Settings, Effects, Rng, Next>
where
    Scheduler: DialogMessageScheduler + Send + Sync,
    Settings: RandomDialogSettingsStore + Send + Sync,
    Effects: DirectSongNoticeEffects + RandomDialogEffects + Send + Sync,
    Rng: RandomDialogRng + Send + Sync,
    Next: UpdateHandler + Send + Sync,
{
    type Error = DialogMessageUpdateError;

    async fn handle_update(&self, update: TelegramUpdate) -> Result<(), Self::Error> {
        let route = handle_dialog_or_random_message_update_or_else_with_image_and_direct_draw(
            (
                self.scheduler.as_ref(),
                self.image_scheduler.as_deref(),
                self.song_scheduler.as_deref(),
                self.direct_draw_api_effects.as_deref(),
            ),
            self.settings.as_ref(),
            self.effects.as_ref(),
            self.rng.as_ref(),
            &self.config,
            update,
            |update| self.next.handle_update(update),
        )
        .await?;
        if let Some(counters) = &self.gate_counters {
            counters.record_route(&route);
        }
        Ok(())
    }
}

pub async fn handle_dialog_or_random_message_update_or_else<
    Scheduler,
    Settings,
    Effects,
    Rng,
    HandleFn,
    HandleFuture,
    HandleError,
>(
    scheduler: &Scheduler,
    settings: &Settings,
    effects: &Effects,
    rng: &Rng,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    Settings: RandomDialogSettingsStore + Sync,
    Effects: DirectSongNoticeEffects + RandomDialogEffects + Sync,
    Rng: RandomDialogRng + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    handle_dialog_or_random_message_update_or_else_with_image(
        (scheduler, None, None),
        settings,
        effects,
        rng,
        config,
        update,
        handle_other,
    )
    .await
}

pub async fn handle_dialog_or_random_message_update_or_else_with_image<
    Scheduler,
    Settings,
    Effects,
    Rng,
    HandleFn,
    HandleFuture,
    HandleError,
>(
    schedulers: (
        &Scheduler,
        Option<&dyn ImageScheduler>,
        Option<&dyn SongScheduler>,
    ),
    settings: &Settings,
    effects: &Effects,
    rng: &Rng,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    Settings: RandomDialogSettingsStore + Sync,
    Effects: DirectSongNoticeEffects + RandomDialogEffects + Sync,
    Rng: RandomDialogRng + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    handle_dialog_or_random_message_update_or_else_with_image_and_direct_draw(
        (schedulers.0, schedulers.1, schedulers.2, None),
        settings,
        effects,
        rng,
        config,
        update,
        handle_other,
    )
    .await
}

async fn handle_dialog_or_random_message_update_or_else_with_image_and_direct_draw<
    Scheduler,
    Settings,
    Effects,
    Rng,
    HandleFn,
    HandleFuture,
    HandleError,
>(
    schedulers: DialogMessageShortcutSchedulers<'_, Scheduler>,
    settings: &Settings,
    effects: &Effects,
    rng: &Rng,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    Settings: RandomDialogSettingsStore + Sync,
    Effects: DirectSongNoticeEffects + RandomDialogEffects + Sync,
    Rng: RandomDialogRng + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    let UpdateType::Message(message) = &update.update_type else {
        handle_other(update)
            .await
            .map_err(|error| DialogMessageUpdateError::Downstream {
                message: error.to_string(),
            })?;
        return Ok(DialogMessageUpdateRoute::Delegated);
    };

    let chat_id: i64 = message.chat.get_id().into();
    let Ok(message_id) = i32::try_from(message.id) else {
        return Ok(DialogMessageUpdateRoute::IgnoredInvalidMessage);
    };
    if chat_id == 0 || message_id == 0 {
        return Ok(DialogMessageUpdateRoute::IgnoredInvalidMessage);
    }
    capture_media_group_image_for_message_and_reply(schedulers.1, message);

    if captionless_album_message(message) {
        return Ok(DialogMessageUpdateRoute::SkippedEmptyDialogTrigger);
    }

    let parsed = parse_if_addressed(message, &config.bot_user);
    let first_word_lower = parsed.first_word.trim().to_lowercase();
    let bot_username = config
        .bot_user
        .username
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    let admin = config
        .admin_ids
        .contains(&resolve_message_sender(Some(message)).id);
    if parsed.is_addressed
        || generation_invocation(message, &first_word_lower, &bot_username, admin).is_some()
        || is_search_command_for_bot(message, &first_word_lower, &bot_username)
    {
        return handle_dialog_message_update_or_else_with_image_and_song_notices(
            schedulers.0,
            (
                schedulers.1,
                schedulers.2,
                Some(effects as &dyn DirectSongNoticeEffects),
                schedulers.3,
            ),
            config,
            update,
            handle_other,
        )
        .await;
    }

    handle_random_dialog_message(
        schedulers.0,
        settings,
        effects,
        rng,
        config,
        message,
        update.id,
    )
    .await
}

pub async fn handle_dialog_message_update_or_else<Scheduler, HandleFn, HandleFuture, HandleError>(
    scheduler: &Scheduler,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    handle_dialog_message_update_or_else_with_image(
        scheduler,
        None,
        None,
        config,
        update,
        handle_other,
    )
    .await
}

pub async fn handle_dialog_message_update_or_else_with_image<
    Scheduler,
    HandleFn,
    HandleFuture,
    HandleError,
>(
    scheduler: &Scheduler,
    image_scheduler: Option<&dyn ImageScheduler>,
    song_scheduler: Option<&dyn SongScheduler>,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    handle_dialog_message_update_or_else_with_image_and_song_notices(
        scheduler,
        (image_scheduler, song_scheduler, None, None),
        config,
        update,
        handle_other,
    )
    .await
}

async fn handle_dialog_message_update_or_else_with_image_and_song_notices<
    Scheduler,
    HandleFn,
    HandleFuture,
    HandleError,
>(
    scheduler: &Scheduler,
    shortcuts: DialogMessageShortcutEffects<'_>,
    config: &DialogMessageUpdateConfig,
    update: TelegramUpdate,
    handle_other: HandleFn,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    HandleFn: FnOnce(TelegramUpdate) -> HandleFuture,
    HandleFuture: Future<Output = Result<(), HandleError>>,
    HandleError: fmt::Display,
{
    let UpdateType::Message(message) = &update.update_type else {
        handle_other(update)
            .await
            .map_err(|error| DialogMessageUpdateError::Downstream {
                message: error.to_string(),
            })?;
        return Ok(DialogMessageUpdateRoute::Delegated);
    };

    let chat_id: i64 = message.chat.get_id().into();
    let Ok(message_id) = i32::try_from(message.id) else {
        return Ok(DialogMessageUpdateRoute::IgnoredInvalidMessage);
    };
    if chat_id == 0 || message_id == 0 {
        return Ok(DialogMessageUpdateRoute::IgnoredInvalidMessage);
    }
    capture_media_group_image_for_message_and_reply(shortcuts.0, message);

    if captionless_album_message(message) {
        return Ok(DialogMessageUpdateRoute::SkippedEmptyDialogTrigger);
    }

    let mut parsed = parse_if_addressed(message, &config.bot_user);
    let first_word_lower = parsed.first_word.trim().to_lowercase();
    let sender = resolve_message_sender(Some(message));
    if parsed.is_addressed
        && !should_handle_addressed_message(Some(message), &sender, config.bot_user.id.into())
    {
        return Ok(DialogMessageUpdateRoute::SkippedBotSampling);
    }
    let bot_username = config
        .bot_user
        .username
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    // `/search <запрос>` is a plain dialog turn: the model itself researches
    // via the interactive web_search/crawl_url tools (the dedicated search
    // agent is retired). Forcing the addressed flag keeps the command working
    // in groups without a mention, as before; the raw command text reaches
    // the model, and the prompt explains what it means.
    if is_search_command_for_bot(message, &first_word_lower, &bot_username)
        && !parsed.rest_text.trim().is_empty()
    {
        parsed.is_addressed = true;
    }
    let admin = config.admin_ids.contains(&sender.id);
    let invocation = generation_invocation(message, &first_word_lower, &bot_username, admin);
    parsed.is_addressed |= invocation.is_some();
    let parsed = parsed;
    if !parsed.is_addressed {
        handle_other(update)
            .await
            .map_err(|error| DialogMessageUpdateError::Downstream {
                message: error.to_string(),
            })?;
        return Ok(DialogMessageUpdateRoute::Delegated);
    }
    if let Some(invocation) = invocation
        && command_subject_missing(message, &parsed.rest_text)
    {
        if let Some(effects) = shortcuts.2
            && let Err(error) = effects
                .send_command_usage_hint(command_usage_hint_plan(
                    message,
                    chat_id,
                    message_id,
                    invocation.command,
                ))
                .await
        {
            tracing::warn!(chat_id, message_id, %error, "failed to send the command usage hint");
        }
        return Ok(DialogMessageUpdateRoute::CommandUsageHint);
    }

    let mut context = build_fetcher_message_context(message);
    if let Some(TelegramReplyTo::Message(reply)) = &message.reply_to {
        let mut attachments =
            openplotva_updates::collect_media_attachments(Some(reply), &context.meta.attachments);
        for attachment in &mut attachments {
            attachment.source = "quoted".into();
        }
        context.meta.attachments.extend(attachments);
    }
    let intent = if is_direct_draw_api_shortcut(&first_word_lower)
        && config.admin_ids.contains(&context.meta.sender_id)
    {
        Some((
            "draw_api",
            format!("Requested tool: draw_api. Prompt: {}", parsed.rest_text),
            parsed.rest_text.trim().to_owned(),
        ))
    } else if let Some(topic) = direct_song_shortcut_topic(invocation, &parsed.rest_text) {
        Some((
            "generate_song",
            format!(
                "Requested tool: generate_song. Topic: {}",
                resolve_song_topic(message, &topic).unwrap_or_default()
            ),
            String::new(),
        ))
    } else if let Some(tool) = invocation.and_then(|invocation| invocation.command.video_tool()) {
        Some((
            tool,
            format!(
                "Requested tool: {tool}. Prompt: {}",
                parsed.rest_text.trim()
            ),
            parsed.rest_text.trim().to_owned(),
        ))
    } else {
        let draw_prompt =
            if invocation.is_some_and(|invocation| invocation.command == GenerationCommand::Draw) {
                Some(parsed.rest_text.trim().to_owned())
            } else {
                resolve_draw_prompt_from_message(message, &first_word_lower, &parsed.rest_text)
            };
        draw_prompt.map(|prompt| {
            (
                "draw_image",
                format!("Requested tool: draw_image. Prompt: {prompt}"),
                prompt,
            )
        })
    };
    if let Some((tool, intent, draw_request)) = intent {
        context.meta.requested_tool = tool.to_owned();
        context.meta.draw_request = draw_request;
        context.meta.annotation.push_str(&format!("\n{intent}"));
    }
    let admin_shortcut = invocation.is_some_and(|invocation| invocation.admin_shortcut);
    context.meta.admin_command = admin_shortcut;

    if !dialog_context_has_payload(&context) {
        return Ok(DialogMessageUpdateRoute::SkippedEmptyDialogTrigger);
    }
    let thread_id = message
        .message_thread_id
        .and_then(|thread_id| i32::try_from(thread_id).ok())
        .filter(|thread_id| *thread_id != 0);
    let max_output_tokens = if config.use_aifarm_budgets {
        aifarm_dialog_max_output_tokens(
            &context.text,
            &context.meta,
            config.aifarm_max_tokens,
            config.aifarm_default_max_tokens,
            config.aifarm_long_max_tokens,
        )
    } else {
        0
    };

    let report = scheduler
        .schedule_dialog_message(DialogMessageSchedule {
            chat_id,
            message_id,
            sender_id: sender.id,
            user_full_name: message_user_full_name(&sender),
            message_text: &context.text,
            original_text: &context.original_text,
            thread_id,
            meta: &context.meta,
            title: "dialog trigger",
            priority: if admin_shortcut {
                ADMIN_COMMAND_PRIORITY
            } else {
                HIGH_PRIORITY
            },
            queue_name: &config.queue_name,
            max_output_tokens,
            processing_timeout_seconds: config.processing_timeout_seconds,
            source_update_id: Some(update.id),
        })
        .await
        .map_err(|error| DialogMessageUpdateError::Schedule {
            message: error.to_string(),
        })?;
    if report.rate_limited {
        return Ok(DialogMessageUpdateRoute::SkippedTaskRateLimit);
    }

    Ok(DialogMessageUpdateRoute::Scheduled {
        queue_name: report.queue_name,
        delay: report.delay,
        replaced: report.replaced,
    })
}

/// Only `/song` and the admin `!` shortcut name the song tool: a requested tool is forced, and
/// a plain leading «песня» is mostly talk about a song.
fn direct_song_shortcut_topic(
    invocation: Option<GenerationInvocation>,
    rest_text: &str,
) -> Option<String> {
    invocation
        .is_some_and(|invocation| invocation.command == GenerationCommand::Song)
        .then(|| rest_text.trim().to_owned())
}

fn resolve_song_topic(message: &carapax::types::Message, raw_topic: &str) -> Option<String> {
    let topic = raw_topic.trim();
    if !topic.is_empty() {
        return Some(topic.to_owned());
    }

    let Some(TelegramReplyTo::Message(reply)) = message.reply_to.as_ref() else {
        return None;
    };
    song_topic_from_reply(reply)
}

fn song_topic_from_reply(message: &carapax::types::Message) -> Option<String> {
    if let Some(text) = message.get_text()
        && let Some(topic) = trimmed_non_empty(text.as_ref())
    {
        return Some(topic);
    }

    match &message.data {
        TelegramMessageData::Audio(audio) => {
            let audio_title = format!(
                "{} {}",
                audio.data.performer.as_deref().unwrap_or_default(),
                audio.data.title.as_deref().unwrap_or_default()
            );
            trimmed_non_empty(&audio_title)
                .or_else(|| audio.data.file_name.as_deref().and_then(trimmed_non_empty))
        }
        TelegramMessageData::Document(document) => document
            .data
            .file_name
            .as_deref()
            .and_then(trimmed_non_empty),
        _ => None,
    }
}

fn trimmed_non_empty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn is_search_command_for_bot(
    message: &carapax::types::Message,
    first_word_lower: &str,
    bot_username: &str,
) -> bool {
    let Some(command) = slash_command_parts(first_word_lower) else {
        return false;
    };
    if command.0 != "search" {
        return false;
    }
    if telegram_chat_is_private(&message.chat) {
        return true;
    }
    command
        .1
        .is_some_and(|target| target.eq_ignore_ascii_case(bot_username))
}

fn slash_command_parts(word: &str) -> Option<(&str, Option<&str>)> {
    let command = word.strip_prefix('/')?;
    let (name, target) = match command.split_once('@') {
        Some((name, target)) => (name, Some(target)),
        None => (command, None),
    };
    Some((name, target))
}

/// A generation the user asks for by command or shortcut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GenerationCommand {
    Draw,
    Song,
    /// A video: with sound for VIP users, a silent clip for everyone else.
    Video,
    Gif,
}

impl GenerationCommand {
    /// The video tool the command requests; the scheduler still decides about sound.
    const fn video_tool(self) -> Option<&'static str> {
        match self {
            Self::Video => Some(openplotva_dialog::STEP_MAKE_MOVIE),
            Self::Gif => Some(openplotva_dialog::STEP_MAKE_VIDEO),
            Self::Draw | Self::Song => None,
        }
    }

    /// What to write after the command, with its leading punctuation, and an example subject.
    const fn usage(self) -> (&'static str, &'static str) {
        match self {
            Self::Draw => (", что нарисовать", "рыжий кот в скафандре на Луне"),
            Self::Song => (
                " тему песни (песни доступны с VIP)",
                "весёлый рок про кота, который ворует сосиски",
            ),
            Self::Video => (
                ", что показать в видео (с VIP — со звуком, без VIP — гифка)",
                "бабушка достаёт пирожки из печки и зовёт внука к столу",
            ),
            Self::Gif => (", что показать в гифке", "кот ловит снежинку"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GenerationInvocation {
    command: GenerationCommand,
    /// A configured admin's `!` shortcut: its jobs jump every queue.
    admin_shortcut: bool,
}

/// `/draw`, `/song`, `/video` and `/gif` work for everyone (in groups with the bot's name);
/// the `!` shortcuts only for configured admins.
fn generation_invocation(
    message: &carapax::types::Message,
    first_word_lower: &str,
    bot_username: &str,
    admin: bool,
) -> Option<GenerationInvocation> {
    let word = first_word_lower.trim();
    if admin && let Some(command) = bang_generation_command(word) {
        return Some(GenerationInvocation {
            command,
            admin_shortcut: true,
        });
    }
    let (name, target) = slash_command_parts(word)?;
    if !telegram_chat_is_private(&message.chat)
        && !target.is_some_and(|target| target.eq_ignore_ascii_case(bot_username))
    {
        return None;
    }
    let command = match name {
        "draw" => GenerationCommand::Draw,
        "song" => GenerationCommand::Song,
        "video" => GenerationCommand::Video,
        "gif" => GenerationCommand::Gif,
        _ => return None,
    };
    Some(GenerationInvocation {
        command,
        admin_shortcut: false,
    })
}

fn bang_generation_command(word: &str) -> Option<GenerationCommand> {
    match word {
        "!рис" | "!draw" => Some(GenerationCommand::Draw),
        "!песня" | "!song" => Some(GenerationCommand::Song),
        "!видео" | "!video" | "!кино" | "!movie" => Some(GenerationCommand::Video),
        "!гиф" | "!gif" => Some(GenerationCommand::Gif),
        _ => None,
    }
}

/// A command with nothing to generate: no text after it, no reply and no attached media. In a
/// forum topic every message replies to the topic's first message, which is not a subject.
fn command_subject_missing(message: &carapax::types::Message, rest_text: &str) -> bool {
    let replies = match &message.reply_to {
        Some(TelegramReplyTo::Message(reply)) => {
            message.message_thread_id != Some(reply.id)
                && !matches!(reply.data, TelegramMessageData::ForumTopicCreated(_))
        }
        Some(_) => true,
        None => false,
    };
    rest_text.trim().is_empty()
        && !replies
        && openplotva_updates::collect_media_attachments(Some(message), &[]).is_empty()
}

/// How long the usage hint for an empty command stays in the chat.
const COMMAND_USAGE_HINT_TTL: Duration = Duration::from_secs(120);

fn command_usage_hint_plan(
    message: &carapax::types::Message,
    chat_id: i64,
    message_id: i32,
    command: GenerationCommand,
) -> CommandUsageHintPlan {
    let typed = fetcher_message_text(message)
        .split_whitespace()
        .next()
        .map(escape_telegram_html_text)
        .unwrap_or_default();
    let (subject, example) = command.usage();
    let chat = ChatRef {
        direct_messages_topic_id: message
            .direct_messages_topic
            .as_ref()
            .map(|topic| topic.topic_id),
        id: chat_id,
        is_forum: message.message_thread_id.is_some(),
    };
    let message_thread_id = message.message_thread_id.unwrap_or_default();
    CommandUsageHintPlan {
        notice: DirectSongNoticePlan {
            message: TextMessageRequest {
                chat: Some(chat),
                message_thread_id,
                disable_notification: true,
                allow_sending_without_reply: Some(true),
                text: format!(
                    "Напишите после <code>{typed}</code>{subject}. Например:\n<code>{typed} {example}</code>"
                ),
                render_as: TELEGRAM_PARSE_MODE_HTML.to_owned(),
                reply_markup: None,
            },
            reply_to: ReplyMessageRef {
                message_id: i64::from(message_id),
                chat,
                is_topic_message: message.message_thread_id.is_some(),
                message_thread_id,
            },
            delete_after: COMMAND_USAGE_HINT_TTL,
        },
        command_message: DeleteMessageRequest {
            chat_id,
            message_id: i64::from(message_id),
        },
    }
}

fn telegram_chat_is_private(chat: &TelegramChat) -> bool {
    matches!(chat, TelegramChat::Private(_))
}

fn captionless_album_message(message: &carapax::types::Message) -> bool {
    !message_media_group_id(message).is_empty()
        && message
            .get_text()
            .is_none_or(|text| text.as_ref().trim().is_empty())
}

fn is_direct_draw_api_shortcut(first_word: &str) -> bool {
    first_word.trim() == "%"
}

fn direct_draw_api_photo_request(
    request: &DirectDrawApiRequest,
    result: &ImageGenerationResult,
) -> Option<PhotoMessageRequest> {
    let photo = result
        .image_bytes
        .first()
        .cloned()
        .map(|bytes| PhotoSource::Bytes {
            file_name: "image.png".to_owned(),
            bytes,
        })
        .or_else(|| {
            if !result.image_url.is_empty() {
                return Some(PhotoSource::Url(result.image_url.clone()));
            }
            result.image_urls.first().cloned().map(PhotoSource::Url)
        })?;
    Some(PhotoMessageRequest {
        chat: ChatRef {
            direct_messages_topic_id: None,
            id: request.chat_id,
            is_forum: request.is_forum,
        },
        message_thread_id: if request.is_forum {
            i64::from(request.thread_id.unwrap_or_default())
        } else {
            0
        },
        disable_notification: false,
        photo,
        caption: crate::image_jobs::build_image_generation_caption(
            if request.caption.trim().is_empty() {
                &request.prompt
            } else {
                &request.caption
            },
            &request.user_full_name,
            false,
            false,
        ),
        render_as: "HTML".to_owned(),
        has_spoiler: false,
        reply_parameters: Some(ReplyParametersPlan {
            message_id: i64::from(request.message_id),
            chat_id: request.chat_id,
            allow_sending_without_reply: true,
        }),
    })
}

/// History entry for a message the bot sent itself, outside the dispatcher.
pub(crate) fn sent_message_history_entry(
    message: &carapax::types::Message,
    bot_id: i64,
) -> Option<HistoryTextEntry> {
    let sender = resolve_message_sender(Some(message));
    let meta = build_message_meta(Some(message), sender, &[], "");
    let original_text = fetcher_message_text(message).trim().to_owned();
    build_history_text_entry(message, &original_text, meta, bot_id)
}

fn capture_media_group_image_for_message_and_reply(
    image_scheduler: Option<&dyn ImageScheduler>,
    message: &carapax::types::Message,
) {
    capture_media_group_image_for_message(image_scheduler, message);
    if let Some(TelegramReplyTo::Message(reply)) = message.reply_to.as_ref() {
        capture_media_group_image_for_message(image_scheduler, reply);
    }
}

fn capture_media_group_image_for_message(
    image_scheduler: Option<&dyn ImageScheduler>,
    message: &carapax::types::Message,
) {
    let Some(image_scheduler) = image_scheduler else {
        return;
    };
    let media_group_id = message_media_group_id(message);
    if media_group_id.is_empty() {
        return;
    }
    let Ok(message_id) = i32::try_from(message.id) else {
        return;
    };
    let context = build_fetcher_message_context(message);
    image_scheduler.capture_media_group_image(
        &media_group_id,
        message_id,
        &context.meta.attachments,
    );
}

fn message_media_group_id(message: &carapax::types::Message) -> String {
    message
        .media_group_id
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_owned()
}

async fn handle_random_dialog_message<Scheduler, Settings, Effects, Rng>(
    scheduler: &Scheduler,
    settings: &Settings,
    _effects: &Effects,
    rng: &Rng,
    config: &DialogMessageUpdateConfig,
    message: &carapax::types::Message,
    source_update_id: i64,
) -> Result<DialogMessageUpdateRoute, DialogMessageUpdateError>
where
    Scheduler: DialogMessageScheduler + Sync,
    Settings: RandomDialogSettingsStore + Sync,
    Effects: RandomDialogEffects + Sync,
    Rng: RandomDialogRng + Sync,
{
    let chat_id: i64 = message.chat.get_id().into();
    let message_id =
        i32::try_from(message.id).map_err(|error| DialogMessageUpdateError::Schedule {
            message: error.to_string(),
        })?;
    let settings_row = settings
        .random_chat_settings(chat_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| ChatSettings::defaults(chat_id));
    if settings_row.reactivity_percentage == SETTINGS_REACTIVITY_OFF {
        return Ok(DialogMessageUpdateRoute::RandomSkippedReactivityOff);
    }

    let sender = resolve_message_sender(Some(message));
    let context = build_fetcher_message_context(message);
    if !dialog_context_has_payload(&context) {
        return Ok(DialogMessageUpdateRoute::RandomSkippedGate);
    }
    if !should_handle_random_response(Some(message), &context.original_text, &sender) {
        return Ok(DialogMessageUpdateRoute::RandomSkippedGate);
    }
    if random_reactivity_disabled_for_user(settings, &sender).await {
        return Ok(DialogMessageUpdateRoute::RandomSkippedUserDisabled);
    }

    let roll = rng.random_response_roll();
    if !random_response_triggers(settings_row.reactivity_percentage, roll) {
        return Ok(DialogMessageUpdateRoute::RandomSkippedRoll {
            reactivity: settings_row.reactivity_percentage,
            roll,
        });
    }

    let mut context = context;
    if settings_row.enable_obscenifier && rng.obscenifier_roll() == 0 {
        context.meta.annotation.push_str(&format!(" Optional wordplay for this random turn: {:?}. Use it only if it fits the conversation.", obscenify_string(&context.text, rng.obscenify_variant_roll())));
    }

    let thread_id = message
        .message_thread_id
        .and_then(|thread_id| i32::try_from(thread_id).ok())
        .filter(|thread_id| *thread_id != 0);
    let max_output_tokens = if config.use_aifarm_budgets {
        config.aifarm_random_max_tokens
    } else {
        0
    };
    let report = scheduler
        .schedule_dialog_message(DialogMessageSchedule {
            chat_id,
            message_id,
            sender_id: sender.id,
            user_full_name: message_user_full_name(&sender),
            message_text: &context.text,
            original_text: &context.original_text,
            thread_id,
            meta: &context.meta,
            title: "dialog (random)",
            priority: HIGH_PRIORITY,
            queue_name: &config.queue_name,
            max_output_tokens,
            processing_timeout_seconds: config.processing_timeout_seconds,
            source_update_id: Some(source_update_id),
        })
        .await
        .map_err(|error| DialogMessageUpdateError::Schedule {
            message: error.to_string(),
        })?;
    if report.rate_limited {
        return Ok(DialogMessageUpdateRoute::SkippedTaskRateLimit);
    }

    Ok(DialogMessageUpdateRoute::Scheduled {
        queue_name: report.queue_name,
        delay: report.delay,
        replaced: report.replaced,
    })
}

async fn random_reactivity_disabled_for_user<Settings>(
    settings: &Settings,
    sender: &MessageSender,
) -> bool
where
    Settings: RandomDialogSettingsStore + Sync,
{
    if sender.sender_type != SENDER_TYPE_USER || sender.is_bot || sender.id == 0 {
        return false;
    }
    settings
        .random_user_settings(sender.id)
        .await
        .ok()
        .flatten()
        .is_some_and(|settings| settings.disable_random_reactivity)
}

fn dialog_context_has_payload(context: &FetcherMessageContext) -> bool {
    !context.text.trim().is_empty()
        || !context.original_text.trim().is_empty()
        || !context.meta.annotation.trim().is_empty()
        || !context.meta.vision_description.trim().is_empty()
        || !context.meta.attachments.is_empty()
}

fn message_user_full_name(sender: &MessageSender) -> String {
    let full_name = sender.full_name.trim();
    if !full_name.is_empty() {
        return full_name.to_owned();
    }
    let username = sender.username.trim();
    if !username.is_empty() {
        return username.to_owned();
    }
    if sender.id != 0 {
        return sender.id.to_string();
    }
    "Telegram".to_owned()
}

fn aifarm_dialog_max_output_tokens(
    text: &str,
    meta: &ChatMessageMeta,
    max_tokens: i32,
    default_max_tokens: i32,
    long_max_tokens: i32,
) -> i32 {
    if is_explicit_full_dialog_request(text) {
        return max_tokens;
    }
    if is_long_dialog_request(text, meta) {
        return long_max_tokens;
    }
    default_max_tokens
}

fn random_response_triggers(reactivity_percentage: i32, roll: i32) -> bool {
    if reactivity_percentage == SETTINGS_REACTIVITY_OFF {
        return false;
    }
    roll > 100 - reactivity_percentage
}

fn obscenify_string(text: &str, variant_roll: i32) -> String {
    let last = text.rsplit_once(' ').map_or(text, |(_, last)| last);
    let word = last.replace('?', "!");
    let Some((vowel, suffix)) = first_obscenify_vowel_with_suffix(&word) else {
        return String::new();
    };

    let mut prefix = "ху".to_owned();
    let mut harden = true;
    match variant_roll {
        0 => harden = false,
        1 => prefix = "жоп".to_owned(),
        2 => prefix = format!("{}-шм", last.trim_end_matches(['!', '?', ',', ';', '.'])),
        3 => prefix = "пизд".to_owned(),
        4 => prefix = "шм".to_owned(),
        _ => {}
    }

    format!(
        "{prefix}{}{} ",
        transform_obscenify_vowel(vowel, harden),
        suffix
    )
}

fn first_obscenify_vowel_with_suffix(value: &str) -> Option<(&str, &str)> {
    let (index, _) = value
        .char_indices()
        .find(|(_, ch)| OBSCENIFY_VOWELS.contains(*ch))?;
    let next = index + value[index..].chars().next()?.len_utf8();
    (next < value.len()).then_some((&value[index..next], &value[next..]))
}

fn transform_obscenify_vowel(vowel: &str, harden: bool) -> &str {
    if harden {
        match vowel {
            "я" => "а",
            "ё" => "о",
            "ю" => "у",
            other => other,
        }
    } else {
        match vowel {
            "а" => "я",
            "о" => "ё",
            "э" => "е",
            "у" => "ю",
            "ы" => "и",
            other => other,
        }
    }
}

fn is_explicit_full_dialog_request(text: &str) -> bool {
    contains_dialog_phrase_fold(text, EXPLICIT_FULL_DIALOG_PHRASES)
}

fn is_long_dialog_request(text: &str, meta: &ChatMessageMeta) -> bool {
    if text.chars().count() > 1200
        || !meta.attachments.is_empty()
        || !meta.vision_description.trim().is_empty()
    {
        return true;
    }
    contains_dialog_phrase_fold(text, LONG_DIALOG_PHRASES)
}

fn contains_dialog_phrase_fold(text: &str, phrases: &[&str]) -> bool {
    let text = text.trim();
    if text.is_empty() {
        return false;
    }
    let lower = text.to_lowercase();
    phrases.iter().any(|phrase| lower.contains(phrase))
}

fn is_primary_aifarm_dialog_provider(provider: &str) -> bool {
    provider
        .split_once('+')
        .map_or(provider, |(primary, _)| primary)
        .trim()
        .eq_ignore_ascii_case(PROVIDER_AIFARM)
}

const EXPLICIT_FULL_DIALOG_PHRASES: &[&str] = &[
    "максимально подробно",
    "очень подробно",
    "без сокращений",
    "полный текст",
    "полную версию",
    "comprehensive",
    "exhaustive",
    "full version",
    "no shortcuts",
];

const LONG_DIALOG_PHRASES: &[&str] = &[
    "подробно",
    "детально",
    "развернуто",
    "пошагово",
    "распиши",
    "объясни",
    "сводк",
    "резюм",
    "анализ",
    "detailed",
    "explain",
    "step by step",
    "summarize",
    "summary",
    "analyze",
    "review",
];

const SETTINGS_REACTIVITY_OFF: i32 = 0;
const OBSCENIFY_VOWELS: &str = "ауоыиэяюёе";

#[cfg(test)]
mod tests {
    use crate::dialog_tools::DrawImageScheduleRequest;
    use openplotva_storage::database as sqlx;
    use openplotva_telegram::TELEGRAM_PARSE_MODE_HTML;
    use std::{
        collections::VecDeque,
        env, fmt,
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex, MutexGuard},
        time::{SystemTime, UNIX_EPOCH},
    };

    use openplotva_taskman::{
        DEFAULT_PRIORITY, HIGHEST_PRIORITY, IMAGE_REGULAR_QUEUE_NAME, IMAGE_VIP_QUEUE_NAME,
        JobStatus, MUSIC_VIP_QUEUE_NAME, MusicGenJobParams,
    };
    use openplotva_telegram::{
        DispatcherConfig, TelegramOutboundMethod, TelegramOutboundMethodKind,
        TelegramOutboundResponse,
    };
    use openplotva_updates::{UpdateConsumerConfig, UpdateStageOutcome};
    use serde_json::{Value, json};

    use crate::updates::{
        TelegramFileMetadataStoreFuture, UpdateStateStore, UpdateStateStoreFuture,
        process_update_with_state_store_at,
    };

    use super::*;

    #[tokio::test]
    async fn addressed_private_message_schedules_dialog_job()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        );
        let typing = Arc::new(TypingEffectsStub::default());
        let scheduler = scheduler.with_typing_effects(typing.clone());
        let config = test_config();

        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &config,
            message_update("hello there")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::from_millis(1),
                replaced: false,
            }
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        let records = queue.records();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.queue_name, DIALOG_AIFARM_QUEUE_NAME);
        assert_eq!(record.status, JobStatus::Pending);
        assert_eq!(record.job.title, "dialog trigger");
        assert_eq!(record.job.priority, HIGH_PRIORITY);
        assert_eq!(record.job.processing_timeout_seconds, 720);
        let dialog = record.job.data.dialog_data.as_ref().expect("dialog");
        assert_eq!(dialog.message_text, "hello there");
        assert_eq!(dialog.original_text, "hello there");
        assert_eq!(dialog.max_output_tokens, 1024);
        assert_eq!(dialog.meta["sender_id"], 99);
        assert_eq!(typing.calls(), vec![(42, None)]);
        Ok(())
    }

    #[tokio::test]
    async fn group_message_addressed_on_later_line_schedules_dialog_job()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let mut config = test_config();
        config.bot_user.first_name = "Плотва".to_owned();
        let text = "Вышла новая версия.\nПлотва, как это прокомментируешь?";

        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &config,
            group_message_update(text)?,
            |_update| async { Err("addressed group message should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec![text.to_owned()]);
        Ok(())
    }

    #[tokio::test]
    async fn dialog_task_is_durable_before_typing_and_carries_update_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let events = Arc::new(Mutex::new(Vec::new()));
        let durability = Arc::new(DurabilityOrderStub {
            queue: Arc::clone(&queue),
            events: Arc::clone(&events),
        });
        let typing = Arc::new(TypingOrderStub {
            events: Arc::clone(&events),
        });
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            debounce,
            crate::dialog_debounce::DIALOG_DEBOUNCE_INTERVAL,
            durability,
        )
        .with_typing_effects(typing);

        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &test_config(),
            message_update("durable first")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
        tokio::time::timeout(Duration::from_secs(1), async {
            while lock(&events).len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached typing action");
        assert_eq!(lock(&events).as_slice(), ["barrier:1", "typing"]);
        let record = queue.record(1).expect("dialog task");
        assert_eq!(record.source_update_ids, vec![12_345]);
        assert_eq!(record.latest_update_id, Some(12_345));
        assert_eq!(record.pending_dialog_inputs.len(), 1);
        assert_eq!(record.debounce_key.as_deref(), Some("dialog:42:99:0"));
        assert_eq!(record.lane_key.as_deref(), Some("dialog:42:0"));
        assert!(
            record
                .available_at
                .is_some_and(|at| at > record.job.created)
        );
        Ok(())
    }

    #[tokio::test]
    async fn typing_action_is_detached_from_durable_dialog_handoff()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::new(InMemoryDialogDebounce::new()),
            crate::dialog_debounce::DIALOG_DEBOUNCE_INTERVAL,
            Arc::new(NoopDialogTaskDurabilityBarrier),
        )
        .with_typing_effects(Arc::new(PendingTypingStub));

        let route = tokio::time::timeout(
            Duration::from_millis(100),
            handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                message_update("detached typing")?,
                |_update| async { Err("should not delegate") },
            ),
        )
        .await
        .expect("pending Telegram typing must not block scheduling")?;

        assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
        assert_eq!(queue.records().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn search_command_schedules_a_normal_dialog_turn()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        );

        // The dedicated search agent is retired: `/search <запрос>` rides the
        // normal dialog turn, where the session engine's web_search/crawl_url
        // tools do the research. The raw command reaches the model.
        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &test_config(),
            message_update("/search когда солнцестояние")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
        tokio::time::sleep(Duration::from_millis(20)).await;
        let records = queue.records();
        assert_eq!(records.len(), 1);
        let dialog = records[0].job.data.dialog_data.as_ref().expect("dialog");
        assert_eq!(dialog.message_text, "/search когда солнцестояние");
        Ok(())
    }

    #[tokio::test]
    async fn addressed_private_message_task_rate_limit_skips_without_typing_or_job()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let typing = Arc::new(TypingEffectsStub::default());
        let limiter = Arc::new(TaskEnqueueRateLimitStub::limited());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        )
        .with_typing_effects(typing.clone())
        .with_task_enqueue_rate_limit(limiter.clone());

        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &test_config(),
            message_update("hello there")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(route, DialogMessageUpdateRoute::SkippedTaskRateLimit);
        assert!(queue.records().is_empty());
        assert!(typing.calls().is_empty());
        assert_eq!(limiter.checks(), vec![(42, 99)]);
        assert!(limiter.grows().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn addressed_private_message_grows_task_rate_limit_after_debounce_assign()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let limiter = Arc::new(TaskEnqueueRateLimitStub::default());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        )
        .with_task_enqueue_rate_limit(limiter.clone());

        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &test_config(),
            message_update("hello there")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(queue.records().len(), 1);
        assert_eq!(limiter.grows(), vec![(42, 99)]);
        Ok(())
    }

    #[tokio::test]
    async fn private_unknown_command_falls_through_to_dialog_like_go()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else(
            &scheduler,
            &settings,
            &effects,
            &rng,
            &test_config(),
            message_update("/unknown payload")?,
            |_update| async { Err("private unknown command should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec!["/unknown payload".to_owned()]);
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn private_plain_ping_falls_through_to_dialog_like_go()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else(
            &scheduler,
            &settings,
            &effects,
            &rng,
            &test_config(),
            message_update("ping hello")?,
            |_update| async { Err("plain ping should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            },
            "/ping is handled only as a command; CommandAliases has no plain ping alias"
        );
        assert_eq!(scheduler.calls(), vec!["ping hello".to_owned()]);
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_addressed_message_schedules_and_completes_dialog_job_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-dialog:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&message_update_at("hello there", now_secs as i64)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded dialog update"))?;

        let state_store = UpdateStateStoreStub::default();
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let dialog_scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        );
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_message_update_or_else(
                    &dialog_scheduler,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 12345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:42:private:Ada:ada_l".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::from_millis(1),
                replaced: false,
            })
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        let job_id = {
            let records = queue.records();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.queue_name, DIALOG_AIFARM_QUEUE_NAME);
            assert_eq!(record.status, JobStatus::Pending);
            assert_eq!(record.job.title, "dialog trigger");
            assert_eq!(record.job.priority, HIGH_PRIORITY);
            let telegram = record.job.data.telegram_data.as_ref().expect("telegram");
            assert_eq!(telegram.chat_id, 42);
            assert_eq!(telegram.message_id, 77);
            assert_eq!(telegram.user_id, 99);
            let dialog = record.job.data.dialog_data.as_ref().expect("dialog");
            assert_eq!(dialog.message_text, "hello there");
            assert_eq!(dialog.original_text, "hello there");
            assert_eq!(dialog.max_output_tokens, 1024);
            record.id
        };

        let provider = DialogProviderStub::returning("  decoded <b>pong</b>  ");
        let outbound_queue = Arc::new(openplotva_telegram::DispatcherQueue::new(
            openplotva_telegram::DispatcherConfig::default(),
        ));
        let effects = crate::dialog_jobs::DialogDispatcherEffects::new(Arc::clone(&outbound_queue));
        let wiring = stub_session_wiring();
        let worker_report =
            crate::dialog_jobs::process_dialog_job_once_in_queue_with_materializer_history_and_retry_at(
                queue.as_ref(),
                &provider,
                &effects,
                &crate::dialog_jobs::BasicDialogInputMaterializer,
                &crate::dialog_jobs::NoopDialogToolCallHistoryStore,
                crate::dialog_jobs::DialogJobProcessOptions {
                    queue_name: DIALOG_AIFARM_QUEUE_NAME,
                    max_llm_job_attempts: openplotva_taskman::DEFAULT_LLM_JOB_MAX_ATTEMPTS,
                    turn_budget_secs: crate::dialog_jobs::DEFAULT_DIALOG_TURN_BUDGET_SECS,
                    turn_max_queue_age_secs:
                        crate::dialog_jobs::DEFAULT_DIALOG_TURN_MAX_QUEUE_AGE_SECS,
                    max_regenerations: crate::dialog_jobs::DEFAULT_DIALOG_TURN_MAX_REGENERATIONS,
                    terminal_signal: crate::dialog_turn::TurnSignalPolicy::default(),
                    obligations: None,
                    now: OffsetDateTime::now_utc(),
                    routing_events: None,
                    turn_outcomes: None,
                    session: &wiring,
                    llm_runs: None,
                    activity_pulse: None,
                },
            )
            .await;
        assert_eq!(worker_report.job_id, Some(job_id));
        assert!(worker_report.dequeued);
        assert!(worker_report.sent_answer);
        assert!(worker_report.completed);
        assert!(!worker_report.failed);
        let item = outbound_queue
            .dequeue_immediate()
            .expect("queued dialog response");
        assert_eq!(
            item.method_kind(),
            Some(openplotva_telegram::TelegramOutboundMethodKind::SendMessage)
        );
        let provider_inputs = provider.inputs();
        assert_eq!(provider_inputs.len(), 1);
        assert_eq!(provider_inputs[0].context.chat_id, 42);
        assert_eq!(provider_inputs[0].message.text, "hello there");
        assert_eq!(provider_inputs[0].message.normalized, "hello there");
        assert_eq!(provider_inputs[0].max_output_tokens, 1024);
        assert_eq!(queue.records()[0].status, JobStatus::Completed);
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_random_group_message_schedules_and_completes_dialog_job_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-random-dialog:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&group_message_update_at(
                "ordinary group talk",
                now_secs as i64,
            )?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded random dialog update"))?;

        let state_store = UpdateStateStoreStub::default();
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let dialog_scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        );
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else(
                    &dialog_scheduler,
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 22345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:-100:supergroup:Group:".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::from_millis(1),
                replaced: false,
            })
        );
        assert!(effects.sent_texts().is_empty());
        tokio::time::sleep(Duration::from_millis(20)).await;
        let job_id = {
            let records = queue.records();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.queue_name, DIALOG_AIFARM_QUEUE_NAME);
            assert_eq!(record.status, JobStatus::Pending);
            assert_eq!(record.job.title, "dialog (random)");
            assert_eq!(record.job.priority, HIGH_PRIORITY);
            let telegram = record.job.data.telegram_data.as_ref().expect("telegram");
            assert_eq!(telegram.chat_id, -100);
            assert_eq!(telegram.message_id, 78);
            assert_eq!(telegram.user_id, 99);
            let dialog = record.job.data.dialog_data.as_ref().expect("dialog");
            assert_eq!(dialog.message_text, "ordinary group talk");
            assert_eq!(dialog.original_text, "ordinary group talk");
            assert_eq!(dialog.max_output_tokens, 768);
            record.id
        };

        let provider = DialogProviderStub::returning("  random <b>pong</b>  ");
        let outbound_queue = Arc::new(openplotva_telegram::DispatcherQueue::new(
            openplotva_telegram::DispatcherConfig::default(),
        ));
        let effects = crate::dialog_jobs::DialogDispatcherEffects::new(Arc::clone(&outbound_queue));
        let wiring = stub_session_wiring();
        let worker_report =
            crate::dialog_jobs::process_dialog_job_once_in_queue_with_materializer_history_and_retry_at(
                queue.as_ref(),
                &provider,
                &effects,
                &crate::dialog_jobs::BasicDialogInputMaterializer,
                &crate::dialog_jobs::NoopDialogToolCallHistoryStore,
                crate::dialog_jobs::DialogJobProcessOptions {
                    queue_name: DIALOG_AIFARM_QUEUE_NAME,
                    max_llm_job_attempts: openplotva_taskman::DEFAULT_LLM_JOB_MAX_ATTEMPTS,
                    turn_budget_secs: crate::dialog_jobs::DEFAULT_DIALOG_TURN_BUDGET_SECS,
                    turn_max_queue_age_secs:
                        crate::dialog_jobs::DEFAULT_DIALOG_TURN_MAX_QUEUE_AGE_SECS,
                    max_regenerations: crate::dialog_jobs::DEFAULT_DIALOG_TURN_MAX_REGENERATIONS,
                    terminal_signal: crate::dialog_turn::TurnSignalPolicy::default(),
                    obligations: None,
                    now: OffsetDateTime::now_utc(),
                    routing_events: None,
                    turn_outcomes: None,
                    session: &wiring,
                    llm_runs: None,
                    activity_pulse: None,
                },
            )
            .await;
        assert_eq!(worker_report.job_id, Some(job_id));
        assert!(worker_report.dequeued);
        assert!(worker_report.sent_answer);
        assert!(worker_report.completed);
        assert!(!worker_report.failed);
        let item = outbound_queue
            .dequeue_immediate()
            .expect("queued dialog response");
        assert_eq!(
            item.method_kind(),
            Some(openplotva_telegram::TelegramOutboundMethodKind::SendMessage)
        );
        let provider_inputs = provider.inputs();
        assert_eq!(provider_inputs.len(), 1);
        assert_eq!(provider_inputs[0].context.chat_id, -100);
        assert_eq!(provider_inputs[0].message.text, "ordinary group talk");
        assert_eq!(provider_inputs[0].max_output_tokens, 768);
        assert_eq!(queue.records()[0].status, JobStatus::Completed);
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_random_obscenifier_queues_send_message_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-random-obscenifier:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&group_message_update_at("что происходит", now_secs as i64)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded random obscenifier update"))?;

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, true));
        let dispatcher_queue = Arc::new(DispatcherQueue::new(DispatcherConfig::default()));
        let effects = RandomDialogDispatcherEffects::new(Arc::clone(&dispatcher_queue))
            .with_virtual_id_factory(Arc::new(|| "random-obscenifier-vmsg-1".to_owned()));
        let rng = RngStub {
            random_response: 99,
            obscenifier: 0,
            obscenify_variant: 3,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else(
                    &scheduler,
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 22345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:-100:supergroup:Group:".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert!(matches!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled { .. })
        ));
        assert_eq!(scheduler.calls().len(), 1);
        assert!(scheduler.metas()[0].annotation.contains("пиздоисходит"));
        assert!(dispatcher_queue.snapshot().regular.is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_random_gate_and_bot_sampling_consume_before_terminal_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-random-gate:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let cases = vec![
            (
                "unknown-command",
                22345,
                group_message_update_at("/unknown@PlotvaBot", now_secs as i64)?,
                DialogMessageUpdateRoute::RandomSkippedRoll {
                    reactivity: 100,
                    roll: 0,
                },
                None,
            ),
            (
                "bot-sender",
                22359,
                group_bot_message_update_at("ordinary bot chatter", now_secs as i64)?,
                DialogMessageUpdateRoute::RandomSkippedGate,
                None,
            ),
            (
                "bot-reply-sampling-skip",
                22360,
                group_bot_reply_to_plotva_update_at(
                    22360,
                    "bot reply skipped",
                    79,
                    now_secs as i64,
                )?,
                DialogMessageUpdateRoute::SkippedBotSampling,
                None,
            ),
            (
                "bot-reply-sampling-allow",
                22361,
                group_bot_reply_to_plotva_update_at(
                    22361,
                    "bot reply allowed",
                    80,
                    now_secs as i64,
                )?,
                DialogMessageUpdateRoute::Scheduled {
                    queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                    delay: Duration::ZERO,
                    replaced: false,
                },
                Some("bot reply allowed".to_owned()),
            ),
        ];
        for (_, _, update, _, _) in &cases {
            update_queue.enqueue_update(update).await?;
        }
        assert_eq!(update_queue.len().await?, cases.len() as i64);

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let mut expected_scheduler_calls = Vec::new();
        for (label, expected_update_id, _, expected_route, expected_scheduled_text) in cases {
            let decoded = update_queue
                .dequeue_update(Duration::from_secs(1))
                .await?
                .ok_or_else(|| {
                    std::io::Error::other(format!("expected decoded random-gate {label} update"))
                })?;
            let route = Arc::new(Mutex::new(None));
            let captured_route = Arc::clone(&route);

            let report = process_update_with_state_store_at(
                decoded,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 1,
                },
                UNIX_EPOCH + Duration::from_secs(now_secs),
                &state_store,
                |update| async {
                    let handled = handle_dialog_or_random_message_update_or_else_with_image(
                        (&scheduler, None, None),
                        &settings,
                        &effects,
                        &rng,
                        &test_config(),
                        update,
                        |_update| async {
                            Err::<(), std::io::Error>(std::io::Error::other(
                                "random gate update should not delegate",
                            ))
                        },
                    )
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                    *lock(&captured_route) = Some(handled);
                    Ok::<(), std::io::Error>(())
                },
            )
            .await;

            assert_eq!(report.update_id, expected_update_id, "{label}");
            assert_eq!(report.update_name, "message", "{label}");
            assert_eq!(
                report.state.outcome,
                UpdateStageOutcome::Completed,
                "{label}"
            );
            assert_eq!(
                report.handle.as_ref().map(|stage| &stage.outcome),
                Some(&UpdateStageOutcome::Completed),
                "{label}"
            );
            assert!(!report.skipped_handle, "{label}");
            assert_eq!(*lock(&route), Some(expected_route), "{label}");
            if let Some(text) = expected_scheduled_text {
                expected_scheduler_calls.push(text);
            }
        }
        assert_eq!(scheduler.calls(), expected_scheduler_calls);
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_non_member_service_messages_use_random_path_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-service-random:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let cases = vec![
            (
                "new-title",
                32401,
                group_service_payload_update_at(
                    32401,
                    181,
                    now_secs as i64,
                    json!({"new_chat_title": "Renamed"}),
                )?,
            ),
            (
                "delete-photo",
                32402,
                group_service_payload_update_at(
                    32402,
                    182,
                    now_secs as i64,
                    json!({"delete_chat_photo": true}),
                )?,
            ),
            (
                "group-created",
                32403,
                group_service_payload_update_at(
                    32403,
                    183,
                    now_secs as i64,
                    json!({"group_chat_created": true}),
                )?,
            ),
            (
                "supergroup-created",
                32404,
                group_service_payload_update_at(
                    32404,
                    184,
                    now_secs as i64,
                    json!({"supergroup_chat_created": true}),
                )?,
            ),
            (
                "migrate-from",
                32405,
                group_service_payload_update_at(
                    32405,
                    185,
                    now_secs as i64,
                    json!({"migrate_from_chat_id": -1001}),
                )?,
            ),
            (
                "migrate-to",
                32406,
                group_service_payload_update_at(
                    32406,
                    186,
                    now_secs as i64,
                    json!({"migrate_to_chat_id": -1002}),
                )?,
            ),
            (
                "auto-delete",
                32407,
                group_service_payload_update_at(
                    32407,
                    187,
                    now_secs as i64,
                    json!({
                        "message_auto_delete_timer_changed": {
                            "message_auto_delete_time": 86400
                        }
                    }),
                )?,
            ),
            (
                "new-chat-photo",
                32409,
                group_service_payload_update_at(
                    32409,
                    189,
                    now_secs as i64,
                    json!({
                        "new_chat_photo": [{
                            "file_id": "new-chat-photo-file",
                            "file_unique_id": "new-chat-photo-1",
                            "width": 200,
                            "height": 300
                        }]
                    }),
                )?,
            ),
            (
                "forum-topic-created",
                32410,
                group_service_payload_update_at(
                    32410,
                    190,
                    now_secs as i64,
                    json!({
                        "forum_topic_created": {
                            "name": "topic-name",
                            "icon_color": 9367192
                        }
                    }),
                )?,
            ),
            (
                "forum-topic-closed",
                32411,
                group_service_payload_update_at(
                    32411,
                    191,
                    now_secs as i64,
                    json!({"forum_topic_closed": {}}),
                )?,
            ),
            (
                "forum-topic-reopened",
                32412,
                group_service_payload_update_at(
                    32412,
                    192,
                    now_secs as i64,
                    json!({"forum_topic_reopened": {}}),
                )?,
            ),
            (
                "general-forum-hidden",
                32413,
                group_service_payload_update_at(
                    32413,
                    193,
                    now_secs as i64,
                    json!({"general_forum_topic_hidden": {}}),
                )?,
            ),
            (
                "general-forum-unhidden",
                32414,
                group_service_payload_update_at(
                    32414,
                    194,
                    now_secs as i64,
                    json!({"general_forum_topic_unhidden": {}}),
                )?,
            ),
            (
                "video-chat-started",
                32415,
                group_service_payload_update_at(
                    32415,
                    195,
                    now_secs as i64,
                    json!({"video_chat_started": {}}),
                )?,
            ),
            (
                "video-chat-ended",
                32416,
                group_service_payload_update_at(
                    32416,
                    196,
                    now_secs as i64,
                    json!({"video_chat_ended": {"duration": 100}}),
                )?,
            ),
            (
                "video-chat-scheduled",
                32417,
                group_service_payload_update_at(
                    32417,
                    197,
                    now_secs as i64,
                    json!({"video_chat_scheduled": {"start_date": now_secs as i64 + 100}}),
                )?,
            ),
            (
                "video-chat-invited",
                32418,
                group_service_payload_update_at(
                    32418,
                    198,
                    now_secs as i64,
                    json!({
                        "video_chat_participants_invited": {
                            "users": [{
                                "id": 1,
                                "is_bot": false,
                                "first_name": "User"
                            }]
                        }
                    }),
                )?,
            ),
            (
                "proximity-alert",
                32419,
                group_service_payload_update_at(
                    32419,
                    199,
                    now_secs as i64,
                    json!({
                        "proximity_alert_triggered": {
                            "distance": 100,
                            "traveler": {
                                "id": 1,
                                "is_bot": false,
                                "first_name": "Traveler"
                            },
                            "watcher": {
                                "id": 2,
                                "is_bot": false,
                                "first_name": "Watcher"
                            }
                        }
                    }),
                )?,
            ),
            (
                "users-shared",
                32420,
                group_service_payload_update_at(
                    32420,
                    200,
                    now_secs as i64,
                    json!({
                        "users_shared": {
                            "request_id": 1,
                            "users": [{"user_id": 1}]
                        }
                    }),
                )?,
            ),
            (
                "chat-shared",
                32421,
                group_service_payload_update_at(
                    32421,
                    201,
                    now_secs as i64,
                    json!({
                        "chat_shared": {
                            "request_id": 1,
                            "chat_id": -100
                        }
                    }),
                )?,
            ),
            (
                "write-access",
                32422,
                group_service_payload_update_at(
                    32422,
                    202,
                    now_secs as i64,
                    json!({"write_access_allowed": {"from_attachment_menu": true}}),
                )?,
            ),
            (
                "pinned-message",
                32423,
                group_service_payload_update_at(
                    32423,
                    203,
                    now_secs as i64,
                    json!({
                        "pinned_message": {
                            "message_id": 170,
                            "date": now_secs as i64 - 1,
                            "chat": {
                                "id": -100,
                                "type": "supergroup",
                                "title": "Group"
                            },
                            "from": {
                                "id": 99,
                                "is_bot": false,
                                "first_name": "Ada",
                                "username": "ada_l"
                            },
                            "text": "pinned text"
                        }
                    }),
                )?,
            ),
        ];
        for (_, _, update) in &cases {
            update_queue.enqueue_update(update).await?;
        }
        assert_eq!(update_queue.len().await?, cases.len() as i64);

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        for (label, expected_update_id, _) in cases {
            let decoded = update_queue
                .dequeue_update(Duration::from_secs(1))
                .await?
                .ok_or_else(|| {
                    std::io::Error::other(format!(
                        "expected decoded service-message {label} update"
                    ))
                })?;
            let route = Arc::new(Mutex::new(None));
            let captured_route = Arc::clone(&route);

            let report = process_update_with_state_store_at(
                decoded,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 1,
                },
                UNIX_EPOCH + Duration::from_secs(now_secs),
                &state_store,
                |update| async {
                    let handled = handle_dialog_or_random_message_update_or_else_with_image(
                        (&scheduler, None, None),
                        &settings,
                        &effects,
                        &rng,
                        &test_config(),
                        update,
                        |_update| async {
                            Err::<(), std::io::Error>(std::io::Error::other(
                                "service message should not delegate",
                            ))
                        },
                    )
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                    *lock(&captured_route) = Some(handled);
                    Ok::<(), std::io::Error>(())
                },
            )
            .await;

            assert_eq!(report.update_id, expected_update_id, "{label}");
            assert_eq!(report.update_name, "message", "{label}");
            assert_eq!(
                report.state.outcome,
                UpdateStageOutcome::Completed,
                "{label}"
            );
            assert_eq!(
                report.handle.as_ref().map(|stage| &stage.outcome),
                Some(&UpdateStageOutcome::Completed),
                "{label}"
            );
            assert!(!report.skipped_handle, "{label}");
            assert_eq!(
                *lock(&route),
                Some(DialogMessageUpdateRoute::RandomSkippedReactivityOff),
                "{label}"
            );
        }
        let state_calls = state_store.calls();
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("chat:-100:supergroup:Group:"))
                .count(),
            22
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("user:99:Ada:ada_l"))
                .count(),
            22
        );
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_captionless_private_media_consumes_before_terminal_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-captionless-media:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let cases = vec![
            (
                "photo",
                32345,
                private_captionless_photo_update_at(now_secs as i64)?,
            ),
            (
                "voice",
                32355,
                private_captionless_voice_update_at(now_secs as i64)?,
            ),
            (
                "audio-empty-name",
                32362,
                private_media_payload_update_at(
                    32362,
                    96,
                    now_secs as i64,
                    media_audio_empty_json(),
                )?,
            ),
            (
                "video-empty-name",
                32363,
                private_media_payload_update_at(
                    32363,
                    97,
                    now_secs as i64,
                    media_video_empty_json(),
                )?,
            ),
            (
                "sticker-empty-emoji",
                32364,
                private_media_payload_update_at(
                    32364,
                    98,
                    now_secs as i64,
                    media_sticker_empty_emoji_json(),
                )?,
            ),
            (
                "location",
                32356,
                private_location_update_at(now_secs as i64)?,
            ),
            ("venue", 32357, private_venue_update_at(now_secs as i64)?),
            (
                "animation",
                32358,
                private_media_payload_update_at(
                    32358,
                    92,
                    now_secs as i64,
                    media_animation_json(),
                )?,
            ),
            (
                "premium-animation",
                32368,
                private_media_payload_update_at(
                    32368,
                    102,
                    now_secs as i64,
                    media_premium_animation_json(),
                )?,
            ),
            (
                "document-empty-name",
                32359,
                private_media_payload_update_at(
                    32359,
                    93,
                    now_secs as i64,
                    media_document_without_file_name_json(),
                )?,
            ),
            (
                "video-note",
                32360,
                private_media_payload_update_at(
                    32360,
                    94,
                    now_secs as i64,
                    media_video_note_json(),
                )?,
            ),
            (
                "dice",
                32361,
                private_media_payload_update_at(32361, 95, now_secs as i64, media_dice_json())?,
            ),
            (
                "paid-media",
                32365,
                private_media_payload_update_at(
                    32365,
                    99,
                    now_secs as i64,
                    media_paid_media_json(),
                )?,
            ),
            (
                "story",
                32366,
                private_media_payload_update_at(32366, 100, now_secs as i64, media_story_json())?,
            ),
            (
                "checklist",
                32367,
                private_media_payload_update_at(
                    32367,
                    101,
                    now_secs as i64,
                    media_checklist_json(),
                )?,
            ),
        ];
        for (_, _, update) in &cases {
            update_queue.enqueue_update(update).await?;
        }
        assert_eq!(update_queue.len().await?, cases.len() as i64);

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let image_scheduler = ImageSchedulerCaptureStub::scheduled();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        let expected_case_count = cases.len();
        for (label, expected_update_id, _) in cases {
            let decoded = update_queue
                .dequeue_update(Duration::from_secs(1))
                .await?
                .ok_or_else(|| {
                    std::io::Error::other(format!("expected decoded captionless {label} update"))
                })?;
            let route = Arc::new(Mutex::new(None));
            let captured_route = Arc::clone(&route);

            let report = process_update_with_state_store_at(
                decoded,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 1,
                },
                UNIX_EPOCH + Duration::from_secs(now_secs),
                &state_store,
                |update| async {
                    let handled = handle_dialog_or_random_message_update_or_else_with_image(
                        (&scheduler, Some(&image_scheduler), None),
                        &settings,
                        &effects,
                        &rng,
                        &test_config(),
                        update,
                        |_update| async {
                            Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                        },
                    )
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                    *lock(&captured_route) = Some(handled);
                    Ok::<(), std::io::Error>(())
                },
            )
            .await;

            assert_eq!(report.update_id, expected_update_id, "{label}");
            assert_eq!(report.update_name, "message", "{label}");
            assert_eq!(
                report.state.outcome,
                UpdateStageOutcome::Completed,
                "{label}"
            );
            assert_eq!(
                report.handle.as_ref().map(|stage| &stage.outcome),
                Some(&UpdateStageOutcome::Completed),
                "{label}"
            );
            assert!(!report.skipped_handle, "{label}");
            let expected_route = if label == "premium-animation" {
                DialogMessageUpdateRoute::SkippedEmptyDialogTrigger
            } else {
                DialogMessageUpdateRoute::Scheduled {
                    queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                    delay: Duration::ZERO,
                    replaced: false,
                }
            };
            assert_eq!(*lock(&route), Some(expected_route), "{label}");
        }
        let state_calls = state_store.calls();
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("chat:42:private:Ada:ada_l"))
                .count(),
            expected_case_count
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("user:99:Ada:ada_l"))
                .count(),
            expected_case_count
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("file:"))
                .cloned()
                .collect::<Vec<_>>(),
            vec![
                "file:captionless-photo-1".to_owned(),
                "file:captionless-voice-1".to_owned(),
                "file:captionless-audio-1".to_owned(),
                "file:captionless-video-1".to_owned(),
                "file:captionless-sticker-1".to_owned(),
                "file:captionless-animation-1".to_owned(),
                "file:captionless-video-note-1".to_owned(),
            ]
        );
        assert_eq!(scheduler.calls().len(), expected_case_count - 1);
        assert!(scheduler.calls().iter().all(String::is_empty));
        assert!(image_scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_contact_phone_fallback_schedules_dialog_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-contact-dialog:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        update_queue
            .enqueue_update(&private_contact_phone_update()?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded contact update"))?;

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(1_710_000_000),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else_with_image(
                    (&scheduler, None, None),
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 32346);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:42:private:Ada:ada_l".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            })
        );
        assert_eq!(scheduler.calls(), vec!["+123".to_owned()]);
        assert!(effects.sent_texts().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_media_name_fallbacks_schedule_dialog_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-media-fallback-dialog:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let cases = [
            (
                private_media_fallback_update(32347, 81, media_audio_title_json())?,
                "Artist Title",
            ),
            (
                private_media_fallback_update(32348, 82, media_audio_file_json())?,
                "song.mp3",
            ),
            (
                private_media_fallback_update(32349, 83, media_video_json())?,
                "clip.mp4",
            ),
            (
                private_media_fallback_update(32350, 84, media_document_json())?,
                "doc.pdf",
            ),
            (
                private_media_fallback_update(32351, 85, media_sticker_json())?,
                "🙂",
            ),
            (
                private_media_fallback_update(32352, 86, media_contact_name_json())?,
                "Ada Lovelace",
            ),
        ];

        for (update, _) in &cases {
            update_queue.enqueue_update(update).await?;
        }
        assert_eq!(update_queue.len().await?, cases.len() as i64);

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        let mut routes = Vec::new();

        for (index, (_, expected_text)) in cases.iter().enumerate() {
            let decoded = update_queue
                .dequeue_update(Duration::from_secs(1))
                .await?
                .ok_or_else(|| std::io::Error::other("expected decoded media update"))?;
            let route = Arc::new(Mutex::new(None));
            let captured_route = Arc::clone(&route);

            let report = process_update_with_state_store_at(
                decoded,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 1,
                },
                UNIX_EPOCH + Duration::from_secs(1_710_000_000),
                &state_store,
                |update| async {
                    let handled = handle_dialog_or_random_message_update_or_else_with_image(
                        (&scheduler, None, None),
                        &settings,
                        &effects,
                        &rng,
                        &test_config(),
                        update,
                        |_update| async {
                            Err::<(), std::io::Error>(std::io::Error::other(
                                "media fallback should not delegate",
                            ))
                        },
                    )
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                    *lock(&captured_route) = Some(handled);
                    Ok::<(), std::io::Error>(())
                },
            )
            .await;

            assert_eq!(report.update_id, 32347 + index as i64);
            assert_eq!(report.update_name, "message");
            assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
            assert_eq!(
                report.handle.as_ref().map(|stage| &stage.outcome),
                Some(&UpdateStageOutcome::Completed),
                "{expected_text}"
            );
            assert_eq!(
                *lock(&route),
                Some(DialogMessageUpdateRoute::Scheduled {
                    queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                    delay: Duration::ZERO,
                    replaced: false,
                }),
                "{expected_text}"
            );
            routes.push(expected_text.to_string());
        }

        assert_eq!(scheduler.calls(), routes);
        let state_calls = state_store.calls();
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("chat:42:private:Ada:ada_l"))
                .count(),
            cases.len()
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("user:99:Ada:ada_l"))
                .count(),
            cases.len()
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.starts_with("file:"))
                .cloned()
                .collect::<Vec<_>>(),
            vec![
                "file:audio-unique".to_owned(),
                "file:audio-unique".to_owned(),
                "file:video-unique".to_owned(),
                "file:sticker-unique".to_owned(),
            ]
        );
        assert!(effects.sent_texts().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_captioned_group_video_uses_random_path_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-captioned-video-random:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        update_queue
            .enqueue_update(&group_captioned_video_update_at(32367, 101, 1_710_000_000)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded captioned video update"))?;

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(1_710_000_000),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else_with_image(
                    (&scheduler, None, None),
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other(
                            "captioned media random route should not delegate",
                        ))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 32367);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:-100:supergroup:Group:".to_owned(),
                "user:99:Ada:ada_l".to_owned(),
                "file:captioned-video-1".to_owned(),
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            })
        );
        assert_eq!(scheduler.calls(), vec!["смотри что тут".to_owned()]);
        assert!(effects.sent_texts().is_empty());
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_bang_draw_schedules_and_completes_image_job_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-bang-draw:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&group_message_update_at("!draw neon cat", now_secs as i64)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded bang draw update"))?;

        let state_store = UpdateStateStoreStub::default();
        let queue = Arc::new(InMemoryTaskQueue::new());
        let image_scheduler =
            crate::dialog_tools::TaskmanDialogToolAdapter::new(Arc::clone(&queue));
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else_with_image(
                    (&scheduler, Some(&image_scheduler), None),
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 22345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:-100:supergroup:Group:".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::DrawImageScheduled {
                status: "scheduled".to_owned(),
                no_reply: false,
            })
        );
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        let job_id = {
            let records = queue.records();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.queue_name, IMAGE_REGULAR_QUEUE_NAME);
            assert_eq!(record.status, JobStatus::Pending);
            assert_eq!(record.job.title, "image");
            assert_eq!(record.job.priority, DEFAULT_PRIORITY);
            assert_eq!(
                record.job.data.job_type,
                openplotva_taskman::JobType::ImageGen
            );
            let telegram = record.job.data.telegram_data.as_ref().expect("telegram");
            assert_eq!(telegram.chat_id, -100);
            assert_eq!(telegram.message_id, 78);
            assert_eq!(telegram.user_id, 99);
            let image = record.job.data.image_data.as_ref().expect("image");
            assert_eq!(image.prompt, "neon cat");
            assert_eq!(image.original_text, "neon cat");
            assert_eq!(image.author, "Ada");
            assert!(!image.is_image_edit);
            record.id
        };

        let generator = DirectImageGeneratorStub::success(ImageGenerationResult {
            image_url: "https://img.test/neon-cat.png".to_owned(),
            image_urls: vec!["https://img.test/fallback.png".to_owned()],
            image_bytes: vec![b"png".to_vec()],
        });
        let placeholder_message: carapax::types::Message = serde_json::from_value(json!({
            "message_id": 555,
            "date": 0,
            "chat": {"type": "supergroup", "id": -100, "title": "Group"},
            "from": {"id": 1, "is_bot": true, "first_name": "Plotva"},
        }))?;
        let image_sender = ImageTelegramSenderCapture::new(vec![Ok(
            TelegramOutboundResponse::Message(Box::new(placeholder_message)),
        )]);
        let image_effects = crate::image_jobs::TelegramImageJobEffects::new(image_sender.clone());
        let worker_report = crate::image_jobs::run_image_gen_queue_once(
            &queue,
            IMAGE_REGULAR_QUEUE_NAME,
            &generator,
            &image_effects,
            "image-gen-smoke-worker",
            OffsetDateTime::now_utc(),
        )
        .await;
        assert_eq!(
            worker_report,
            crate::image_jobs::ImageGenQueuePollReport {
                queue_name: IMAGE_REGULAR_QUEUE_NAME.to_owned(),
                job_id: Some(job_id),
                outcome: crate::image_jobs::ImageGenQueuePollOutcome::Completed,
                error: None,
                activity: crate::telegram_activity::TelegramActivitySnapshot::default(),
            }
        );
        assert_eq!(
            generator.requests(),
            vec![crate::image_jobs::ImageGenerationRequest {
                chat_id: -100,
                message_id: 78,
                user_id: 99,
                user_full_name: "Ada".to_owned(),
                thread_id: None,
                prompt: "neon cat".to_owned(),
                caption_text: "neon cat".to_owned(),
                prompt_variants: vec!["neon cat".to_owned()],
                is_nsfw: false,
                negative_prompt: String::new(),
                aspect_ratio: String::new(),
                seed: String::new(),
                ..crate::image_jobs::ImageGenerationRequest::default()
            }]
        );
        // Album delivery: the classic placeholder photo goes out first, then the
        // provider image is edited into it (bytes-first source).
        let methods = image_sender.methods();
        assert_eq!(
            methods.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
            vec![
                TelegramOutboundMethodKind::SendPhoto,
                TelegramOutboundMethodKind::EditMessageMedia,
            ]
        );
        let records = queue.records();
        assert_eq!(records[0].status, JobStatus::Completed);
        assert_eq!(
            &records[0]
                .job
                .data
                .image_data
                .as_ref()
                .expect("image")
                .image_urls,
            &vec![
                "https://img.test/neon-cat.png".to_owned(),
                "https://img.test/fallback.png".to_owned(),
            ]
        );
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn unaddressed_percent_message_uses_random_path_not_terminal_delegate()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_message_update("% neon koi")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(route, DialogMessageUpdateRoute::RandomSkippedReactivityOff);
        assert!(scheduler.calls().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn forum_topic_root_reply_to_plotva_uses_random_path_not_addressed_dialog()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_forum_topic_root_reply_to_plotva_update("topic root reply")?,
            |_update| async { Err("forum topic root reply should not delegate") },
        )
        .await?;

        assert_eq!(route, DialogMessageUpdateRoute::RandomSkippedReactivityOff);
        assert!(scheduler.calls().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn unaddressed_plain_react_aliases_use_random_path_not_terminal_delegate()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        for text in [
            "draw cat",
            "нарисуй кота",
            "рисуй рыбу",
            "translate hello",
            "переведи hello",
            "перевод hello",
            "song cats",
            "песня cats",
        ] {
            let route = handle_dialog_or_random_message_update_or_else_with_image(
                (&scheduler, None, None),
                &settings,
                &effects,
                &rng,
                &test_config(),
                group_message_update(text)?,
                |_update| async { Err("should not delegate") },
            )
            .await?;

            assert_eq!(
                route,
                DialogMessageUpdateRoute::RandomSkippedReactivityOff,
                "{text}"
            );
        }
        assert!(scheduler.calls().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn unhandled_group_command_and_bot_sender_use_random_gate_not_terminal_delegate()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let unknown_command = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_message_update("/unknown@PlotvaBot")?,
            |_update| async { Err("unknown group command should not delegate") },
        )
        .await?;
        assert_eq!(
            unknown_command,
            DialogMessageUpdateRoute::RandomSkippedRoll {
                reactivity: 100,
                roll: 0,
            }
        );

        let bot_message = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_bot_message_update("ordinary bot chatter")?,
            |_update| async { Err("bot sender random gate should not delegate") },
        )
        .await?;
        assert_eq!(bot_message, DialogMessageUpdateRoute::RandomSkippedGate);
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn non_member_service_messages_never_schedule_random_dialog()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        for (label, service) in [
            ("new-title", json!({"new_chat_title": "Renamed"})),
            ("delete-photo", json!({"delete_chat_photo": true})),
            ("group-created", json!({"group_chat_created": true})),
            (
                "supergroup-created",
                json!({"supergroup_chat_created": true}),
            ),
            ("migrate-from", json!({"migrate_from_chat_id": -1001})),
            ("migrate-to", json!({"migrate_to_chat_id": -1002})),
            (
                "auto-delete",
                json!({
                    "message_auto_delete_timer_changed": {
                        "message_auto_delete_time": 86400
                    }
                }),
            ),
            (
                "new-chat-photo",
                json!({
                    "new_chat_photo": [{
                        "file_id": "new-chat-photo-file",
                        "file_unique_id": "new-chat-photo-1",
                        "width": 200,
                        "height": 300
                    }]
                }),
            ),
            (
                "forum-topic-created",
                json!({
                    "forum_topic_created": {
                        "name": "topic-name",
                        "icon_color": 9367192
                    }
                }),
            ),
            ("forum-topic-closed", json!({"forum_topic_closed": {}})),
            ("forum-topic-reopened", json!({"forum_topic_reopened": {}})),
            (
                "general-forum-hidden",
                json!({"general_forum_topic_hidden": {}}),
            ),
            (
                "general-forum-unhidden",
                json!({"general_forum_topic_unhidden": {}}),
            ),
            ("video-chat-started", json!({"video_chat_started": {}})),
            (
                "video-chat-ended",
                json!({"video_chat_ended": {"duration": 100}}),
            ),
            (
                "video-chat-scheduled",
                json!({"video_chat_scheduled": {"start_date": 1_710_000_100}}),
            ),
            (
                "video-chat-invited",
                json!({
                    "video_chat_participants_invited": {
                        "users": [{
                            "id": 1,
                            "is_bot": false,
                            "first_name": "User"
                        }]
                    }
                }),
            ),
            (
                "proximity-alert",
                json!({
                    "proximity_alert_triggered": {
                        "distance": 100,
                        "traveler": {
                            "id": 1,
                            "is_bot": false,
                            "first_name": "Traveler"
                        },
                        "watcher": {
                            "id": 2,
                            "is_bot": false,
                            "first_name": "Watcher"
                        }
                    }
                }),
            ),
            (
                "users-shared",
                json!({
                    "users_shared": {
                        "request_id": 1,
                        "users": [{"user_id": 1}]
                    }
                }),
            ),
            (
                "chat-shared",
                json!({
                    "chat_shared": {
                        "request_id": 1,
                        "chat_id": -100
                    }
                }),
            ),
            (
                "write-access",
                json!({"write_access_allowed": {"from_attachment_menu": true}}),
            ),
            (
                "pinned-message",
                json!({
                    "pinned_message": {
                        "message_id": 70,
                        "date": 1_709_999_900,
                        "chat": {
                            "id": -100,
                            "type": "supergroup",
                            "title": "Group"
                        },
                        "from": {
                            "id": 99,
                            "is_bot": false,
                            "first_name": "Ada",
                            "username": "ada_l"
                        },
                        "text": "pinned text"
                    }
                }),
            ),
        ] {
            let route = handle_dialog_or_random_message_update_or_else_with_image(
                (&scheduler, None, None),
                &settings,
                &effects,
                &rng,
                &test_config(),
                group_service_payload_update_at(24000, 81, 1_710_000_000, service)?,
                |_update| async { Err("service message should not delegate") },
            )
            .await?;

            assert_eq!(
                route,
                DialogMessageUpdateRoute::RandomSkippedGate,
                "{label}"
            );
        }
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn addressed_captionless_media_schedules_dialog_with_attachment_context()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let image_scheduler = ImageSchedulerCaptureStub::scheduled();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, Some(&image_scheduler), None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            private_captionless_photo_update()?,
            |_update| async { Err("captionless private media should be consumed") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec![String::new()]);
        assert_eq!(scheduler.metas()[0].attachments[0].kind, "image");
        assert!(image_scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn captionless_group_media_obeys_random_reactivity()
    -> Result<(), Box<dyn std::error::Error>> {
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let disabled_scheduler = SchedulerStub::default();
        let disabled_settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let disabled = handle_dialog_or_random_message_update_or_else_with_image(
            (&disabled_scheduler, None, None),
            &disabled_settings,
            &effects,
            &rng,
            &test_config(),
            group_captionless_photo_update()?,
            |_update| async { Err("captionless group media should not delegate") },
        )
        .await?;
        assert_eq!(
            disabled,
            DialogMessageUpdateRoute::RandomSkippedReactivityOff
        );
        assert!(disabled_scheduler.calls().is_empty());

        let enabled_scheduler = SchedulerStub::default();
        let enabled_settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let enabled = handle_dialog_or_random_message_update_or_else_with_image(
            (&enabled_scheduler, None, None),
            &enabled_settings,
            &effects,
            &rng,
            &test_config(),
            group_captionless_photo_update()?,
            |_update| async { Err("captionless group media should be handled") },
        )
        .await?;
        assert_eq!(
            enabled,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(enabled_scheduler.calls(), vec![String::new()]);
        Ok(())
    }

    #[tokio::test]
    async fn addressed_contact_phone_fallback_schedules_dialog_like_go()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            private_contact_phone_update()?,
            |_update| async { Err("private contact should be handled as dialog text") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec!["+123".to_owned()]);
        assert!(effects.sent_texts().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn direct_draw_api_runtime_generates_and_sends_go_photo_reply()
    -> Result<(), Box<dyn std::error::Error>> {
        let generator = DirectImageGeneratorStub::success(ImageGenerationResult {
            image_bytes: vec![b"png".to_vec()],
            image_urls: vec!["https://img.test/fallback.png".to_owned()],
            ..ImageGenerationResult::default()
        });
        let sender = DirectDrawApiSenderStub::success(sent_photo_message()?);
        let history = DirectDrawApiHistoryStoreStub::default();
        let effects = DirectDrawApiRuntimeEffects::with_sender(sender.clone(), generator.clone())
            .with_history_store(Arc::new(history.clone()), 555);

        let report = effects
            .send_direct_draw_api(DirectDrawApiRequest {
                chat_id: -100,
                message_id: 77,
                user_id: 99,
                user_full_name: "Ada".to_owned(),
                prompt: "neon koi".to_owned(),
                caption: String::new(),
                thread_id: Some(9),
                is_forum: true,
            })
            .await;

        assert_eq!(
            report,
            DirectDrawApiResult {
                sent: true,
                error: None,
            }
        );
        let generation_requests = generator.requests();
        assert_eq!(generation_requests.len(), 1);
        assert_eq!(generation_requests[0].prompt, "neon koi");
        assert_eq!(generation_requests[0].caption_text, "neon koi");
        assert_eq!(generation_requests[0].thread_id, Some(9));

        let photos = sender.requests();
        assert_eq!(photos.len(), 1);
        assert_eq!(photos[0].chat.id, -100);
        assert!(photos[0].chat.is_forum);
        assert_eq!(photos[0].message_thread_id, 9);
        assert_eq!(
            photos[0].photo,
            PhotoSource::Bytes {
                file_name: "image.png".to_owned(),
                bytes: b"png".to_vec(),
            }
        );
        assert_eq!(
            photos[0].reply_parameters,
            Some(ReplyParametersPlan {
                message_id: 77,
                chat_id: -100,
                allow_sending_without_reply: true,
            })
        );
        let entries = history.entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].chat_id, -100);
        assert_eq!(entries[0].message_id, 500);
        assert_eq!(entries[0].sender_id, 555);
        assert_eq!(entries[0].role, openplotva_updates::HISTORY_ROLE_MODEL);
        let payload: serde_json::Value =
            serde_json::from_slice(&entries[0].payload).expect("history payload");
        assert_eq!(payload["kind"], "text");
        assert_eq!(payload["role"], openplotva_updates::HISTORY_ROLE_MODEL);
        assert_eq!(payload["meta"]["type"], "image");
        assert_eq!(payload["meta"]["sender_id"], 555);
        assert_eq!(payload["meta"]["attachments"][0]["kind"], "image");
        Ok(())
    }

    #[tokio::test]
    async fn direct_draw_api_runtime_checks_rate_limit_before_generation()
    -> Result<(), Box<dyn std::error::Error>> {
        let generator = DirectImageGeneratorStub::success(ImageGenerationResult {
            image_bytes: vec![b"png".to_vec()],
            ..ImageGenerationResult::default()
        });
        let sender = DirectDrawApiSenderStub::success(sent_photo_message()?);
        let rate_limits = Arc::new(DirectDrawApiRateLimitEffectsStub::limited());
        let permissions = Arc::new(DirectDrawApiPermissionEffectsStub::default());
        let effects = DirectDrawApiRuntimeEffects::with_sender(sender.clone(), generator.clone())
            .with_send_policies(rate_limits.clone(), permissions.clone());

        let report = effects
            .send_direct_draw_api(DirectDrawApiRequest {
                chat_id: -100,
                message_id: 77,
                user_id: 99,
                user_full_name: "Ada".to_owned(),
                prompt: "neon koi".to_owned(),
                caption: String::new(),
                thread_id: None,
                is_forum: false,
            })
            .await;

        assert_eq!(
            report,
            DirectDrawApiResult {
                sent: false,
                error: Some("rate limited".to_owned()),
            }
        );
        assert!(generator.requests().is_empty());
        assert!(sender.requests().is_empty());
        assert_eq!(rate_limits.checks(), vec![-100]);
        assert!(rate_limits.sets().is_empty());
        assert!(permissions.calls().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn direct_draw_api_runtime_records_go_send_error_side_effects()
    -> Result<(), Box<dyn std::error::Error>> {
        let generator = DirectImageGeneratorStub::success(ImageGenerationResult {
            image_bytes: vec![b"png".to_vec()],
            ..ImageGenerationResult::default()
        });
        let sender = DirectDrawApiSenderStub::fail(DirectDrawApiSendError {
            message: "Forbidden: bot was kicked from the group chat".to_owned(),
            retry_after: Some(Duration::from_secs(12)),
            permission_error: true,
        });
        let rate_limits = Arc::new(DirectDrawApiRateLimitEffectsStub::default());
        let permissions = Arc::new(DirectDrawApiPermissionEffectsStub::default());
        let effects = DirectDrawApiRuntimeEffects::with_sender(sender.clone(), generator.clone())
            .with_send_policies(rate_limits.clone(), permissions.clone());

        let report = effects
            .send_direct_draw_api(DirectDrawApiRequest {
                chat_id: -100,
                message_id: 77,
                user_id: 99,
                user_full_name: "Ada".to_owned(),
                prompt: "neon koi".to_owned(),
                caption: String::new(),
                thread_id: None,
                is_forum: false,
            })
            .await;

        assert_eq!(
            report,
            DirectDrawApiResult {
                sent: false,
                error: Some("Forbidden: bot was kicked from the group chat".to_owned()),
            }
        );
        assert_eq!(sender.requests().len(), 1);
        assert_eq!(rate_limits.checks(), vec![-100]);
        assert_eq!(rate_limits.sets(), vec![(-100, Duration::from_secs(12))]);
        assert_eq!(permissions.calls(), vec![-100]);
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_percent_direct_draw_sends_photo_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-direct-draw:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&message_update_at("% neon koi", now_secs as i64)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded direct draw update"))?;

        let state_store = UpdateStateStoreStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };
        let generator = DirectImageGeneratorStub::success(ImageGenerationResult {
            image_bytes: vec![b"png".to_vec()],
            image_urls: vec!["https://img.test/fallback.png".to_owned()],
            ..ImageGenerationResult::default()
        });
        let sender = TelegramMethodCapture::new(vec![Ok(TelegramOutboundResponse::Message(
            Box::new(sent_private_photo_message()?),
        ))]);
        let history = DirectDrawApiHistoryStoreStub::default();
        let direct_draw =
            DirectDrawApiRuntimeEffects::with_sender(sender.clone(), generator.clone())
                .with_history_store(Arc::new(history.clone()), 555);
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled =
                    handle_dialog_or_random_message_update_or_else_with_image_and_direct_draw(
                        (
                            &scheduler,
                            None,
                            None,
                            Some(&direct_draw as &dyn DirectDrawApiEffects),
                        ),
                        &settings,
                        &effects,
                        &rng,
                        &test_config(),
                        update,
                        |_update| async {
                            Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                        },
                    )
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 12345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:42:private:Ada:ada_l".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::DirectDrawApi {
                sent: true,
                error: None,
            })
        );
        assert!(scheduler.calls().is_empty());

        let generation_requests = generator.requests();
        assert_eq!(generation_requests.len(), 1);
        assert_eq!(generation_requests[0].prompt, "neon koi");
        assert_eq!(generation_requests[0].caption_text, "neon koi");
        assert_eq!(generation_requests[0].chat_id, 42);
        assert_eq!(generation_requests[0].message_id, 77);

        let methods = sender.methods();
        assert_eq!(
            methods
                .iter()
                .map(|(kind, _payload)| *kind)
                .collect::<Vec<_>>(),
            vec![TelegramOutboundMethodKind::SendPhoto]
        );
        assert_eq!(methods[0].1["message_type"], "*api.PhotoConfig");
        assert_eq!(methods[0].1["message"]["ChatID"], 42);
        assert_eq!(methods[0].1["message"]["File"]["Name"], "image.png");
        assert_eq!(methods[0].1["message"]["File"]["Bytes"], "cG5n");
        assert_eq!(methods[0].1["message"]["ReplyParameters"]["message_id"], 77);
        assert_eq!(methods[0].1["message"]["ReplyParameters"]["chat_id"], 42);
        assert_eq!(
            methods[0].1["message"]["ReplyParameters"]["allow_sending_without_reply"],
            true
        );
        let entries = history.entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].chat_id, 42);
        assert_eq!(entries[0].message_id, 500);
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[test]
    fn direct_draw_api_photo_request_prefers_bytes_then_url() {
        let request = DirectDrawApiRequest {
            chat_id: -100,
            message_id: 77,
            user_id: 99,
            user_full_name: "Ada".to_owned(),
            prompt: "neon koi".to_owned(),
            caption: "Неоновая рыба".to_owned(),
            thread_id: Some(9),
            is_forum: true,
        };
        let bytes = direct_draw_api_photo_request(
            &request,
            &ImageGenerationResult {
                image_bytes: vec![b"png".to_vec()],
                image_urls: vec!["https://img.test/url.png".to_owned()],
                ..ImageGenerationResult::default()
            },
        )
        .expect("bytes photo");
        assert!(bytes.caption.contains("Неоновая рыба"));
        assert!(!bytes.caption.contains("neon koi"));
        assert_eq!(bytes.render_as, "HTML");
        assert_eq!(
            bytes.photo,
            PhotoSource::Bytes {
                file_name: "image.png".to_owned(),
                bytes: b"png".to_vec(),
            }
        );

        let url = direct_draw_api_photo_request(
            &request,
            &ImageGenerationResult {
                image_urls: vec!["https://img.test/url.png".to_owned()],
                ..ImageGenerationResult::default()
            },
        )
        .expect("url photo");
        assert_eq!(
            url.photo,
            PhotoSource::Url("https://img.test/url.png".to_owned())
        );
    }

    #[tokio::test]
    async fn untargeted_group_song_commands_use_random_path_like_go()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let song_scheduler = crate::dialog_tools::TaskmanDialogToolAdapter::new(Arc::clone(&queue))
            .with_draw_image_vip_status(Arc::new(VipStatusStub(true)));
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        for text in ["/song neon rain", "/song@other_bot neon rain"] {
            let route = handle_dialog_or_random_message_update_or_else_with_image(
                (&scheduler, None, Some(&song_scheduler)),
                &settings,
                &effects,
                &rng,
                &test_config(),
                group_message_update(text)?,
                |_update| async { Err("untargeted /song command should not delegate") },
            )
            .await?;

            assert_eq!(
                route,
                DialogMessageUpdateRoute::RandomSkippedReactivityOff,
                "{text}"
            );
        }
        assert!(scheduler.calls().is_empty());
        assert!(queue.records().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_song_shortcut_schedules_and_completes_music_job_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let Ok(dsn) = env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&dsn)
            .await?;
        openplotva_storage::run_migrations_on(&pool).await?;
        let (runtime, _) =
            crate::task_queue::SharedTaskQueueRuntime::load_from_postgres_with_id_allocator(
                openplotva_storage::PostgresTaskQueueStore::new(pool.clone()),
                openplotva_taskman::TaskQueueIdAllocator::default(),
            )
            .await?;
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-song:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&group_message_update_at(
                "!song neon rain",
                now_secs as i64,
            )?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded song update"))?;

        let state_store = UpdateStateStoreStub::default();
        let queue = runtime.queue();
        let song_scheduler = crate::dialog_tools::TaskmanDialogToolAdapter::new(Arc::clone(&queue))
            .with_draw_image_vip_status(Arc::new(VipStatusStub(true)));
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else_with_image(
                    (&scheduler, None, Some(&song_scheduler)),
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 22345);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:-100:supergroup:Group:".to_owned(),
                "user:99:Ada:ada_l".to_owned()
            ]
        );
        assert!(matches!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::Scheduled { .. })
        ));
        assert_eq!(scheduler.calls().len(), 1);
        assert_eq!(scheduler.metas()[0].requested_tool, "generate_song");
        assert!(effects.sent_song_notices().is_empty());
        let scheduled = song_scheduler
            .schedule_song(crate::dialog_tools::SongScheduleRequest {
                chat_id: -100,
                message_id: 78,
                user_id: 99,
                user_full_name: "Ada".into(),
                topic: "neon rain".into(),
                message_text: "!song neon rain".into(),
                message_meta: scheduler.metas()[0].clone(),
                ..Default::default()
            })
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        assert_eq!(scheduled.status, "scheduled");
        let job_id = scheduled.job_id.expect("scheduled song job");
        {
            let records = queue.records();
            let record = records
                .iter()
                .find(|record| record.id == job_id)
                .expect("music job");
            assert_eq!(record.queue_name, MUSIC_VIP_QUEUE_NAME);
            assert_eq!(record.status, JobStatus::Pending);
            assert_eq!(record.job.title, "music");
            assert_eq!(record.job.priority, HIGHEST_PRIORITY);
            let telegram = record.job.data.telegram_data.as_ref().expect("telegram");
            assert_eq!(telegram.chat_id, -100);
            assert_eq!(telegram.message_id, 78);
            assert_eq!(telegram.user_id, 99);
            let music = record.job.data.music_data.as_ref().expect("music");
            assert_eq!(music.topic, "neon rain");
            assert_eq!(music.reference_file_id, "");
        }

        let material_provider = MusicMaterialProviderStub::new(crate::music_jobs::SongMaterial {
            title: "Neon Rain".to_owned(),
            lyrics: "[Verse]\nneon rain".to_owned(),
            style: "synthwave, neon, 100 BPM".to_owned(),
            raw_style: "Synthwave, Neon, 100 bpm".to_owned(),
            vocal_language: "en".to_owned(),
            ..crate::music_jobs::SongMaterial::default()
        });
        let generator = MusicGeneratorStub::success(crate::music_jobs::GeneratedSongAudio {
            data: b"MP3".to_vec(),
            file_name: "neon-rain.mp3".to_owned(),
            ..crate::music_jobs::GeneratedSongAudio::default()
        });
        let permission_store = MusicPermissionStoreCapture::default();
        let permissions = Arc::new(crate::permissions::ChatPermissionPolicy::new(
            permission_store.clone(),
        ));
        let music_files = MusicReferenceFileStoreCapture::default();
        let music_sender = MusicTelegramSenderCapture::new(vec![]);
        let uploads = Arc::new(Mutex::new(Vec::new()));
        let captured_uploads = uploads.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let uploader = openplotva_media::uploader::UploaderClient::new(
            openplotva_media::uploader::UploaderConfig {
                base_url: format!("http://{}", listener.local_addr()?),
                secret: "test-secret".into(),
                ..Default::default()
            },
        )?;
        let server =
            tokio::spawn(async move {
                axum::serve(listener, axum::Router::new().route("/upload", axum::routing::post(
                move |headers: axum::http::HeaderMap, body: axum::body::Bytes| async move {
                    assert_eq!(headers["authorization"], "Bearer test-secret");
                    captured_uploads.lock().expect("uploads").push(body);
                    axum::Json(serde_json::json!({"url":"https://media.example.test/song.mp3"}))
                }
            ))).await
            });
        let store = openplotva_storage::PostgresTelegramOutboxStore::new(pool.clone());
        let music_effects = crate::music_jobs::TelegramMusicJobEffects::new(
            permissions,
            music_files.clone(),
            music_sender.clone(),
            uploader,
            Arc::new(crate::rich::RichOutbox::new(store.clone(), 7)),
            openplotva_storage::PostgresGeneratedSongStore::new(pool.clone()),
        );
        let worker_report = crate::music_jobs::run_music_queue_once(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &material_provider,
            &generator,
            &music_effects,
            OffsetDateTime::now_utc(),
        )
        .await;
        assert_eq!(
            worker_report,
            crate::music_jobs::MusicQueuePollReport {
                queue_name: MUSIC_VIP_QUEUE_NAME.to_owned(),
                job_id: Some(job_id),
                outcome: crate::music_jobs::MusicQueuePollOutcome::WaitingDelivery,
                error: None,
                activity: crate::telegram_activity::TelegramActivitySnapshot::default(),
            }
        );
        assert_eq!(material_provider.calls(), vec!["99:neon rain".to_owned()]);
        let expected_request = crate::music_jobs::MusicGenerationRequest {
            topic: "neon rain".to_owned(),
            material: crate::music_jobs::SongMaterial {
                title: "Neon Rain".to_owned(),
                lyrics: "[Verse]\nneon rain".to_owned(),
                style: "synthwave, neon, 100 BPM".to_owned(),
                raw_style: "Synthwave, Neon, 100 bpm".to_owned(),
                vocal_language: "en".to_owned(),
                ..crate::music_jobs::SongMaterial::default()
            },
            reference_audio: None,
        };
        assert_eq!(generator.requests(), vec![expected_request]);
        assert_eq!(permission_store.loads(), vec![-100]);
        assert!(permission_store.saves().is_empty());
        assert_eq!(music_files.lookups(), vec![String::new()]);
        assert_eq!(
            music_sender.downloads(),
            Vec::<String>::new(),
            "no reference audio should be downloaded for plain !song"
        );
        assert!(
            music_sender.methods().is_empty(),
            "song now sends one rich message, not classic audio + lyrics"
        );
        assert_eq!(
            queue
                .records()
                .into_iter()
                .find(|record| record.id == job_id)
                .expect("music job")
                .status,
            JobStatus::WaitingDelivery
        );
        assert_eq!(
            queue
                .records()
                .into_iter()
                .find(|record| record.id == job_id)
                .expect("music job")
                .result_message_id,
            None
        );
        runtime.durability_barrier(job_id).await?;
        let payload: serde_json::Value =
            sqlx::query_scalar("SELECT payload FROM telegram_outbox WHERE dialog_job_id = $1")
                .bind(job_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(payload["chat_id"], -100);
        assert_eq!(payload["options"]["reply_to_message_id"], 78);
        let html = payload["html"].as_str().expect("rich HTML");
        for expected in [
            "https://media.example.test/song.mp3",
            "Neon Rain",
            "Synthwave",
            "neon rain",
        ] {
            assert!(html.contains(expected), "{html}");
        }
        {
            let uploads = uploads.lock().expect("uploads");
            assert_eq!(uploads.len(), 1);
            let body = String::from_utf8_lossy(&uploads[0]);
            assert!(body.contains("MP3"));
            assert!(body.contains("audio/mpeg"));
        }
        let (restored, _) =
            crate::task_queue::SharedTaskQueueRuntime::load_from_postgres_with_id_allocator(
                openplotva_storage::PostgresTaskQueueStore::new(pool.clone()),
                openplotva_taskman::TaskQueueIdAllocator::default(),
            )
            .await?;
        let queue = restored.queue();
        assert_eq!(
            queue
                .records()
                .into_iter()
                .find(|record| record.id == job_id)
                .expect("music job")
                .status,
            JobStatus::WaitingDelivery
        );
        let resolver = crate::telegram_outbox::RunAwareTelegramOutboxJobResolver::new(
            restored,
            crate::runtime_llm_runs::RuntimeLlmRunBuffer::new(4),
            openplotva_storage::gradius_ads::PostgresGradiusAdStore::new(pool.clone()),
            store.clone(),
            None,
        );
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(crate::telegram_outbox::run_telegram_outbox_worker_until(
            store,
            openplotva_storage::PostgresHistoryStore::new(pool.clone()),
            MusicReceiptTransport,
            resolver,
            "music-test",
            7,
            crate::telegram_outbox::TelegramOutboxWorkerConfig::default(),
            crate::telegram_outbox::TelegramOutboxWorkerMetrics::default(),
            async {
                let _ = stop_rx.await;
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while queue
                .records()
                .iter()
                .find(|record| record.id == job_id)
                .expect("song")
                .status
                != JobStatus::Completed
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let _ = stop_tx.send(());
        let delivery = worker.await?;
        assert_eq!(delivery.delivered, 1, "{delivery:?}");
        assert_eq!(delivery.errors, 0, "{delivery:?}");
        assert_eq!(
            queue
                .records()
                .into_iter()
                .find(|record| record.id == job_id)
                .expect("music job")
                .result_message_id,
            Some(100)
        );
        let song_message: Option<i32> = sqlx::query_scalar("SELECT result_message_id FROM generated_songs WHERE job_id = $1 AND prepared_delivery IS NOT NULL")
            .bind(job_id).fetch_one(&pool).await?;
        assert_eq!(song_message, Some(100));
        server.abort();
        sqlx::query("DELETE FROM telegram_outbox WHERE dialog_job_id = $1")
            .bind(job_id)
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM generated_songs WHERE job_id = $1")
            .bind(job_id)
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM taskman_jobs WHERE id = $1")
            .bind(job_id)
            .execute(&pool)
            .await?;
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_image_edit_schedules_and_completes_vip_job_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-image-edit:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        update_queue
            .enqueue_update(&photo_caption_update_at("fix contrast", now_secs as i64)?)
            .await?;
        assert_eq!(update_queue.len().await?, 1);
        let decoded = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded image edit update"))?;

        let state_store = UpdateStateStoreStub::default();
        let queue = Arc::new(InMemoryTaskQueue::new());
        let resolver = Arc::new(ImageEditFileResolverStub::successful(
            crate::dialog_tools::ImageEditFileSelection {
                photo_file_id: "latest-photo-file".to_owned(),
                photo_file_ids: vec!["latest-photo-file".to_owned()],
            },
        ));
        let image_scheduler =
            crate::dialog_tools::TaskmanDialogToolAdapter::new(Arc::clone(&queue))
                .with_draw_image_vip_status(Arc::new(VipStatusStub(true)))
                .with_image_edit_file_resolver(resolver.clone());
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };
        let route = Arc::new(Mutex::new(None));
        let captured_route = Arc::clone(&route);

        let report = process_update_with_state_store_at(
            decoded,
            UpdateConsumerConfig {
                dequeue_timeout: Duration::from_millis(1),
                state_timeout: Duration::from_secs(1),
                handle_timeout: Duration::from_secs(1),
                side_effect_max_age: Duration::from_secs(60),
                worker_limit: 1,
            },
            UNIX_EPOCH + Duration::from_secs(now_secs),
            &state_store,
            |update| async {
                let handled = handle_dialog_or_random_message_update_or_else_with_image(
                    (&scheduler, Some(&image_scheduler), None),
                    &settings,
                    &effects,
                    &rng,
                    &test_config(),
                    update,
                    |_update| async {
                        Err::<(), std::io::Error>(std::io::Error::other("should not delegate"))
                    },
                )
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
                *lock(&captured_route) = Some(handled);
                Ok::<(), std::io::Error>(())
            },
        )
        .await;

        assert_eq!(report.update_id, 12346);
        assert_eq!(report.update_name, "message");
        assert_eq!(report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!report.skipped_handle);
        assert_eq!(
            state_store.calls(),
            vec![
                "chat:42:private:Ada:ada_l".to_owned(),
                "user:99:Ada:ada_l".to_owned(),
                "file:photo-1".to_owned(),
            ]
        );
        assert_eq!(
            *lock(&route),
            Some(DialogMessageUpdateRoute::DrawImageScheduled {
                status: "scheduled".to_owned(),
                no_reply: false,
            })
        );
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        assert_eq!(resolver.capture_calls().len(), 0);
        let resolver_calls = resolver.calls();
        assert_eq!(resolver_calls.len(), 1);
        assert_eq!(resolver_calls[0].0.len(), 1);
        assert_eq!(resolver_calls[0].0[0].file_unique_id, "photo-1");
        assert_eq!(resolver_calls[0].0[0].caption, "fix contrast");
        assert_eq!(resolver_calls[0].1, "");

        let job_id = {
            let records = queue.records();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.queue_name, IMAGE_VIP_QUEUE_NAME);
            assert_eq!(record.status, JobStatus::Pending);
            assert_eq!(record.job.title, "image_edit");
            assert_eq!(record.job.priority, HIGHEST_PRIORITY);
            assert_eq!(
                record.job.data.job_type,
                openplotva_taskman::JobType::ImageEdit
            );
            let telegram = record.job.data.telegram_data.as_ref().expect("telegram");
            assert_eq!(telegram.chat_id, 42);
            assert_eq!(telegram.message_id, 77);
            assert_eq!(telegram.user_id, 99);
            let image = record.job.data.image_data.as_ref().expect("image edit");
            assert_eq!(image.prompt, "contrast");
            assert_eq!(image.original_text, "contrast");
            assert_eq!(image.author, "Ada");
            assert_eq!(image.image_file_id, "latest-photo-file");
            assert!(image.image_urls.is_empty());
            assert_eq!(image.image_file_ids, vec!["latest-photo-file".to_owned()]);
            assert!(image.is_image_edit);
            record.id
        };

        let editor = ImageEditProviderStub::success(vec![
            " https://img.test/edit-1.png ".to_owned(),
            String::new(),
            "https://img.test/edit-2.png".to_owned(),
        ]);
        let placeholder_message: carapax::types::Message = serde_json::from_value(json!({
            "message_id": 555,
            "date": 0,
            "chat": {"type": "private", "id": 42, "first_name": "Ada"},
            "from": {"id": 1, "is_bot": true, "first_name": "Plotva"},
        }))?;
        let image_sender = ImageTelegramSenderCapture::new(vec![Ok(
            TelegramOutboundResponse::Message(Box::new(placeholder_message)),
        )]);
        let image_effects = crate::image_jobs::TelegramImageJobEffects::new(image_sender.clone());
        let worker_report = crate::image_jobs::run_image_edit_queue_once(
            &queue,
            IMAGE_VIP_QUEUE_NAME,
            &editor,
            &image_effects,
            "image-edit-smoke-worker",
            OffsetDateTime::now_utc(),
        )
        .await;
        assert_eq!(
            worker_report,
            crate::image_jobs::ImageEditQueuePollReport {
                queue_name: IMAGE_VIP_QUEUE_NAME.to_owned(),
                job_id: Some(job_id),
                outcome: crate::image_jobs::ImageEditQueuePollOutcome::Completed,
                error: None,
                activity: crate::telegram_activity::TelegramActivitySnapshot::default(),
            }
        );
        assert_eq!(
            editor.requests(),
            vec![crate::image_jobs::ImageEditRequest {
                chat_id: 42,
                message_id: 77,
                user_id: 99,
                user_full_name: "Ada".to_owned(),
                thread_id: None,
                prompt: "contrast".to_owned(),
                photo_file_id: "latest-photo-file".to_owned(),
                photo_urls: Vec::new(),
                photo_file_ids: vec!["latest-photo-file".to_owned()],
                caption: String::new(),
            }]
        );
        // Album delivery: one placeholder frame (single editor) filled with the
        // first edit result via editMessageMedia.
        let methods = image_sender.methods();
        assert_eq!(
            methods.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
            vec![
                TelegramOutboundMethodKind::SendPhoto,
                TelegramOutboundMethodKind::EditMessageMedia,
            ]
        );
        let records = queue.records();
        assert_eq!(records[0].status, JobStatus::Completed);
        assert_eq!(
            records[0]
                .job
                .data
                .image_data
                .as_ref()
                .expect("completed image edit")
                .image_urls,
            vec![
                "https://img.test/edit-1.png".to_owned(),
                "https://img.test/edit-2.png".to_owned(),
            ]
        );
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    struct AlbumFileProbeStub;

    impl crate::dialog_tools::ImageEditFileProbe for AlbumFileProbeStub {
        fn image_edit_file_available<'a>(
            &'a self,
            _file_id: &'a str,
        ) -> crate::dialog_tools::ImageEditFileProbeFuture<'a> {
            Box::pin(async { Ok(true) })
        }
    }

    #[tokio::test]
    async fn live_postgres_serialized_album_preserves_caption_and_source_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(dsn) = env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        openplotva_storage::run_migrations_on(&pool).await?;
        let bot_id = i64::from(rand::random::<u32>()) + 1000;
        let store = openplotva_storage::PostgresTelegramDeliveryStore::new(pool.clone());
        let files = openplotva_storage::PostgresTelegramFileStore::new(pool.clone());
        let now = OffsetDateTime::now_utc().unix_timestamp();
        for (case, (count, caption_last)) in [
            (2, false),
            (openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES, false),
            (openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES + 1, false),
            (2, true),
            (openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES, true),
            (openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES + 1, true),
        ]
        .into_iter()
        .enumerate()
        {
            let album = format!("serial-album-{bot_id}-{case}");
            let caption_index = if caption_last { count - 1 } else { 0 };
            let prompt = "возьми лицо с первой картинки и помести вместо лица второй картинки";
            let queue = Arc::new(InMemoryTaskQueue::new());
            let resolver = crate::dialog_tools::TelegramImageEditFileResolver::new(
                files.clone(),
                AlbumFileProbeStub,
            )
            .with_media_group_registry(crate::dialog_tools::MediaGroupImageRegistry::new(
                Duration::ZERO,
                10,
            ))
            .with_pending_albums(bot_id, store.clone());
            let image_scheduler = crate::dialog_tools::TaskmanDialogToolAdapter::new(queue.clone())
                .with_draw_image_vip_status(Arc::new(VipStatusStub(true)))
                .with_image_edit_file_resolver(Arc::new(resolver));
            let scheduler = SchedulerStub::default();
            let mut updates = Vec::new();
            let mut expected_file_ids = Vec::new();
            let mut unique_ids = Vec::new();
            for index in 0..count {
                let id = format!("serial-file-{bot_id}-{case}-{index}");
                let message_id = 77 + index as i64;
                let update_id = case as i64 * 100 + index as i64;
                let caption = if index == caption_index {
                    format!("рисуй {prompt}")
                } else {
                    String::new()
                };
                let update = photo_caption_media_group_update_at(
                    update_id, message_id, &caption, &album, &id, &id, now,
                )?;
                let payload = serde_json::to_vec(&update)?;
                sqlx::query("INSERT INTO telegram_update_inbox (bot_id, update_id, schema_version, source, stream_ms, stream_seq, last_stream_ms, last_stream_seq, raw_payload, payload_sha256, first_received_at, last_received_at, ordering_key, chat_id) VALUES ($1,$2,1,'webhook',1,$2,1,$2,$3,$4,now(),now(),$5,42)")
                    .bind(bot_id).bind(update_id).bind(payload).bind(vec![0_u8;32]).bind(format!("dialog:{bot_id}:42:0")).execute(&pool).await?;
                files
                    .upsert_metadata(&openplotva_storage::TelegramFileMetadataUpsert {
                        file_unique_id: id.clone(),
                        latest_file_id: id.clone(),
                        media_kind: "photo".to_owned(),
                        first_seen_chat_id: Some(42),
                        last_seen_chat_id: Some(42),
                        first_seen_message_id: Some(message_id),
                        last_seen_message_id: Some(message_id),
                        ..Default::default()
                    })
                    .await?;
                unique_ids.push(id.clone());
                expected_file_ids.push(id.clone());
                updates.push(update);
            }
            for (index, update) in updates.into_iter().enumerate() {
                let route = handle_dialog_message_update_or_else_with_image(
                    &scheduler,
                    Some(&image_scheduler),
                    None,
                    &test_config(),
                    update,
                    |_update| async { Err("album should not delegate") },
                )
                .await?;
                if index == caption_index {
                    assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
                } else {
                    assert_eq!(route, DialogMessageUpdateRoute::SkippedEmptyDialogTrigger);
                }
                sqlx::query("UPDATE telegram_update_inbox SET status='completed' WHERE bot_id=$1 AND update_id=$2")
                    .bind(bot_id).bind(case as i64 * 100 + index as i64).execute(&pool).await?;
            }
            assert_eq!(scheduler.calls().len(), 1);
            let meta = scheduler.metas()[0].clone();
            assert_eq!(meta.requested_tool, "draw_image");
            let scheduled = image_scheduler
                .schedule_image(crate::dialog_tools::DrawImageScheduleRequest {
                    chat_id: 42,
                    message_id: 77 + caption_index as i32,
                    user_id: meta.sender_id,
                    user_full_name: meta.sender_name.clone(),
                    prompt: prompt.to_owned(),
                    original_prompt: prompt.to_owned(),
                    message_text: prompt.to_owned(),
                    attachments: meta.attachments,
                    edit_media_group_id: album.clone(),
                    ..Default::default()
                })
                .await;
            if count > openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES {
                let error = scheduled.expect_err("oversized album must be rejected");
                assert_eq!(error.to_string(), "too many album reference images");
                assert!(queue.records().is_empty());
            } else {
                let scheduled =
                    scheduled.map_err(|error| std::io::Error::other(error.to_string()))?;
                assert_eq!(scheduled.status, "scheduled");
                let records = queue.records();
                assert_eq!(records.len(), 1);
                let data = &records[0].job.data;
                let image = data.image_data.as_ref().expect("image edit");
                assert!(image.image_urls.is_empty());
                assert_eq!(image.image_file_ids, expected_file_ids);
                assert_eq!(image.prompt, prompt);
                assert_eq!(image.original_text, prompt);
                assert_eq!(
                    data.telegram_data
                        .as_ref()
                        .expect("telegram target")
                        .message_id,
                    77 + caption_index as i32
                );
            }
            sqlx::query("DELETE FROM telegram_update_inbox WHERE bot_id=$1")
                .bind(bot_id)
                .execute(&pool)
                .await?;
            sqlx::query("DELETE FROM telegram_files WHERE file_unique_id = ANY($1)")
                .bind(unique_ids)
                .execute(&pool)
                .await?;
        }
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn live_redis_decoded_album_image_edit_captures_sibling_media_when_url_is_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(redis_url) = env::var("OPENPLOTVA_TEST_REDIS_URL") else {
            return Ok(());
        };
        let redis_client = redis::Client::open(redis_url)?;
        let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let key = format!("openplotva:test:decoded-album-image-edit:{suffix}");
        let update_queue =
            openplotva_updates::RedisUpdateQueue::with_key(redis_client.clone(), key.clone());
        let mut redis = redis_client.get_multiplexed_async_connection().await?;
        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;

        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        update_queue
            .enqueue_update(&photo_caption_media_group_update_at(
                32368,
                77,
                "fix contrast",
                "album-1",
                "photo-file-1",
                "photo-1",
                now_secs,
            )?)
            .await?;
        update_queue
            .enqueue_update(&photo_media_group_update_at(
                32369,
                78,
                "album-1",
                "photo-file-2",
                "photo-2",
                now_secs,
            )?)
            .await?;
        assert_eq!(update_queue.len().await?, 2);

        let first = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded album edit update"))?;
        let second = update_queue
            .dequeue_update(Duration::from_secs(1))
            .await?
            .ok_or_else(|| std::io::Error::other("expected decoded album sibling update"))?;

        let state_store = UpdateStateStoreStub::default();
        let image_scheduler = AlbumImageSchedulerStub::default();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };
        let first_route = Arc::new(Mutex::new(None));
        let second_route = Arc::new(Mutex::new(None));
        let image_scheduler_ref = &image_scheduler;
        let scheduler_ref = &scheduler;
        let settings_ref = &settings;
        let effects_ref = &effects;
        let rng_ref = &rng;

        let first_route_for_handler = Arc::clone(&first_route);
        let process_first = {
            process_update_with_state_store_at(
                first,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 2,
                },
                UNIX_EPOCH + Duration::from_secs(now_secs as u64),
                &state_store,
                move |update| {
                    let first_route = Arc::clone(&first_route_for_handler);
                    async move {
                        let handled = handle_dialog_or_random_message_update_or_else_with_image(
                            (scheduler_ref, Some(image_scheduler_ref), None),
                            settings_ref,
                            effects_ref,
                            rng_ref,
                            &test_config(),
                            update,
                            |_update| async {
                                Err::<(), std::io::Error>(std::io::Error::other(
                                    "album edit update should not delegate",
                                ))
                            },
                        )
                        .await
                        .map_err(|error| std::io::Error::other(error.to_string()))?;
                        *lock(&first_route) = Some(handled);
                        Ok::<(), std::io::Error>(())
                    }
                },
            )
        };
        let second_route_for_handler = Arc::clone(&second_route);
        let process_second = {
            process_update_with_state_store_at(
                second,
                UpdateConsumerConfig {
                    dequeue_timeout: Duration::from_millis(1),
                    state_timeout: Duration::from_secs(1),
                    handle_timeout: Duration::from_secs(1),
                    side_effect_max_age: Duration::from_secs(60),
                    worker_limit: 2,
                },
                UNIX_EPOCH + Duration::from_secs(now_secs as u64),
                &state_store,
                move |update| {
                    let second_route = Arc::clone(&second_route_for_handler);
                    async move {
                        let handled = handle_dialog_or_random_message_update_or_else_with_image(
                            (scheduler_ref, Some(image_scheduler_ref), None),
                            settings_ref,
                            effects_ref,
                            rng_ref,
                            &test_config(),
                            update,
                            |_update| async {
                                Err::<(), std::io::Error>(std::io::Error::other(
                                    "album sibling media should not delegate",
                                ))
                            },
                        )
                        .await
                        .map_err(|error| std::io::Error::other(error.to_string()))?;
                        *lock(&second_route) = Some(handled);
                        Ok::<(), std::io::Error>(())
                    }
                },
            )
        };

        let (first_report, second_report) = tokio::join!(process_first, process_second);
        assert_eq!(first_report.update_id, 32368);
        assert_eq!(second_report.update_id, 32369);
        assert_eq!(first_report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(second_report.state.outcome, UpdateStageOutcome::Completed);
        assert_eq!(
            first_report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert_eq!(
            second_report.handle.as_ref().map(|stage| &stage.outcome),
            Some(&UpdateStageOutcome::Completed)
        );
        assert!(!first_report.skipped_handle);
        assert!(!second_report.skipped_handle);
        assert_eq!(
            *lock(&first_route),
            Some(DialogMessageUpdateRoute::DrawImageScheduled {
                status: "scheduled".to_owned(),
                no_reply: false,
            })
        );
        assert_eq!(
            *lock(&second_route),
            Some(DialogMessageUpdateRoute::SkippedEmptyDialogTrigger)
        );

        let captures = image_scheduler.capture_calls();
        assert_eq!(captures.len(), 2);
        assert_eq!(captures[0].0, "album-1");
        assert_eq!(captures[0].1, 77);
        assert_eq!(captures[0].2[0].file_unique_id, "photo-1");
        assert_eq!(captures[1].0, "album-1");
        assert_eq!(captures[1].1, 78);
        assert_eq!(captures[1].2[0].file_unique_id, "photo-2");

        let calls = image_scheduler.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].message_id, 77);
        assert_eq!(calls[0].prompt, "contrast");
        assert_eq!(calls[0].edit_media_group_id, "album-1");
        assert_eq!(calls[0].attachments[0].file_unique_id, "photo-1");
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());

        let state_calls = state_store.calls();
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.as_str() == "chat:42:private:Ada:ada_l")
                .count(),
            2
        );
        assert_eq!(
            state_calls
                .iter()
                .filter(|call| call.as_str() == "user:99:Ada:ada_l")
                .count(),
            2
        );
        assert!(state_calls.iter().any(|call| call == "file:photo-1"));
        assert!(state_calls.iter().any(|call| call == "file:photo-2"));
        assert_eq!(update_queue.len().await?, 0);

        let _: i64 = redis::cmd("DEL").arg(&key).query_async(&mut redis).await?;
        Ok(())
    }

    #[tokio::test]
    async fn addressed_edit_without_image_schedules_dialog_like_go()
    -> Result<(), Box<dyn std::error::Error>> {
        let image_scheduler = ImageSchedulerCaptureStub::scheduled();
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 0,
            obscenifier: 0,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, Some(&image_scheduler), None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            message_update("fix contrast")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec!["fix contrast".to_owned()]);
        assert!(image_scheduler.calls().is_empty());
        assert!(effects.sent_song_notices().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn captionless_private_voice_and_audio_schedule_dialog_with_media_context()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::default();
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else_with_image(
            (&scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            private_captionless_voice_update_at(1_710_000_000)?,
            |_update| async { Err("voice should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(scheduler.calls(), vec![String::new()]);
        let metas = scheduler.metas();
        assert_eq!(metas.len(), 1);
        assert_eq!(metas[0].message_type, "voice");
        assert_eq!(metas[0].attachments.len(), 1);
        assert_eq!(metas[0].attachments[0].kind, "voice");
        assert_eq!(
            metas[0].attachments[0].file_unique_id,
            "captionless-voice-1"
        );

        let audio_scheduler = SchedulerStub::default();
        let audio_route = handle_dialog_or_random_message_update_or_else_with_image(
            (&audio_scheduler, None, None),
            &settings,
            &effects,
            &rng,
            &test_config(),
            private_media_payload_update_at(32362, 96, 1_710_000_000, media_audio_empty_json())?,
            |_update| async { Err("audio should not delegate") },
        )
        .await?;

        assert_eq!(
            audio_route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::ZERO,
                replaced: false,
            }
        );
        assert_eq!(audio_scheduler.calls(), vec![String::new()]);
        assert_eq!(audio_scheduler.metas()[0].message_type, "audio");
        Ok(())
    }

    #[tokio::test]
    async fn random_group_message_schedules_dialog_job_when_roll_triggers()
    -> Result<(), Box<dyn std::error::Error>> {
        let queue = Arc::new(InMemoryTaskQueue::new());
        let debounce = Arc::new(InMemoryDialogDebounce::new());
        let scheduler = TaskmanDialogMessageScheduler::new(
            Arc::clone(&queue),
            Arc::clone(&debounce),
            Duration::from_millis(1),
            Arc::new(NoopDialogTaskDurabilityBarrier),
        );
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, false));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else(
            &scheduler,
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_message_update("ordinary group talk")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(
            route,
            DialogMessageUpdateRoute::Scheduled {
                queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
                delay: Duration::from_millis(1),
                replaced: false,
            }
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        let records = queue.records();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.queue_name, DIALOG_AIFARM_QUEUE_NAME);
        assert_eq!(record.job.title, "dialog (random)");
        assert_eq!(record.job.priority, HIGH_PRIORITY);
        let dialog = record.job.data.dialog_data.as_ref().expect("dialog");
        assert_eq!(dialog.message_text, "ordinary group talk");
        assert_eq!(dialog.max_output_tokens, 768);
        assert!(effects.sent_texts().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn random_group_message_skips_when_user_disabled()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings =
            SettingsStoreStub::with_chat(random_chat_settings(100, false)).with_user_disabled(true);
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };

        let route = handle_dialog_or_random_message_update_or_else(
            &scheduler,
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_message_update("ordinary group talk")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert_eq!(route, DialogMessageUpdateRoute::RandomSkippedUserDisabled);
        assert!(scheduler.calls().is_empty());
        assert!(effects.sent_texts().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn random_obscenifier_sends_text_instead_of_dialog()
    -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let settings = SettingsStoreStub::with_chat(random_chat_settings(100, true));
        let effects = EffectsStub::default();
        let rng = RngStub {
            random_response: 99,
            obscenifier: 0,
            obscenify_variant: 3,
        };

        let route = handle_dialog_or_random_message_update_or_else(
            &scheduler,
            &settings,
            &effects,
            &rng,
            &test_config(),
            group_message_update("что происходит")?,
            |_update| async { Err("should not delegate") },
        )
        .await?;

        assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
        assert_eq!(scheduler.calls().len(), 1);
        assert!(scheduler.metas()[0].annotation.contains("пиздоисходит"));
        assert!(effects.sent_texts().is_empty());
        Ok(())
    }

    #[test]
    fn aifarm_token_budget_matches_go_phrase_tiers() {
        assert_eq!(
            aifarm_dialog_max_output_tokens(
                "максимально подробно расскажи",
                &ChatMessageMeta::default(),
                4096,
                1024,
                2048,
            ),
            4096
        );
        assert_eq!(
            aifarm_dialog_max_output_tokens(
                "объясни подробнее",
                &ChatMessageMeta::default(),
                4096,
                1024,
                2048,
            ),
            2048
        );
        assert_eq!(
            aifarm_dialog_max_output_tokens(
                "привет",
                &ChatMessageMeta::default(),
                4096,
                1024,
                2048,
            ),
            1024
        );
    }

    #[test]
    fn random_roll_matches_go_exclusive_bounds() {
        assert!(!random_response_triggers(3, 97));
        assert!(random_response_triggers(3, 98));
        assert!(!random_response_triggers(0, 99));
        assert!(!random_response_triggers(100, 0));
        assert!(random_response_triggers(100, 1));
    }

    #[test]
    fn obscenify_string_matches_go_variant_shapes() {
        assert_eq!(obscenify_string("что происходит", 0), "хуёисходит ");
        assert_eq!(
            obscenify_string("что происходит", 2),
            "происходит-шмоисходит "
        );
        assert_eq!(obscenify_string("без гласных", 1), "жопасных ");
        assert_eq!(obscenify_string("тсс", 1), "");
    }

    #[tokio::test]
    async fn content_shortcuts_enter_the_agent_with_explicit_intent()
    -> Result<(), Box<dyn std::error::Error>> {
        for (text, tool, draw_request) in [
            ("!song neon rain", "generate_song", ""),
            ("/song@plotva_bot neon rain", "generate_song", ""),
            (
                "!video кот ловит снежинку",
                "make_movie",
                "кот ловит снежинку",
            ),
            (
                "!видео кот ловит снежинку",
                "make_movie",
                "кот ловит снежинку",
            ),
            (
                "/video@plotva_bot кот ловит снежинку",
                "make_movie",
                "кот ловит снежинку",
            ),
            (
                "!кино бабушка зовёт внука есть пирожки",
                "make_movie",
                "бабушка зовёт внука есть пирожки",
            ),
            (
                "/gif@plotva_bot кот ловит снежинку",
                "make_video",
                "кот ловит снежинку",
            ),
            (
                "!гиф кот ловит снежинку",
                "make_video",
                "кот ловит снежинку",
            ),
            ("!draw red fish", "draw_image", "red fish"),
            ("/draw@plotva_bot red fish", "draw_image", "red fish"),
            ("@plotva_bot нарисуй рыбу", "draw_image", "рыбу"),
            ("@plotva_bot пожалуйста, нарисуй рыбу", "draw_image", "рыбу"),
            ("@plotva_bot можешь нарисовать рыбу", "draw_image", "рыбу"),
            (
                "@plotva_bot сгенерируй картинку рыбы",
                "draw_image",
                "картинку рыбы",
            ),
            ("@plotva_bot % red fish", "draw_api", "red fish"),
        ] {
            let scheduler = SchedulerStub::default();
            let route = handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                group_message_update(text)?,
                |_| async {
                    Err::<(), std::io::Error>(std::io::Error::other(format!(
                        "shortcut delegated: {text}"
                    )))
                },
            )
            .await?;
            assert!(
                matches!(route, DialogMessageUpdateRoute::Scheduled { .. }),
                "{text}: {route:?}"
            );
            assert_eq!(scheduler.calls().len(), 1, "{text}");
            assert_eq!(scheduler.metas()[0].requested_tool, tool, "{text}");
            assert_eq!(scheduler.metas()[0].draw_request, draw_request, "{text}");
            assert!(
                scheduler.metas()[0].annotation.contains(tool),
                "{text}: {:?}",
                scheduler.metas()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn bang_shortcuts_are_only_for_admins_and_jump_the_queue()
    -> Result<(), Box<dyn std::error::Error>> {
        let not_admin = DialogMessageUpdateConfig {
            admin_ids: vec![1],
            ..test_config()
        };
        for text in [
            "!draw red fish",
            "!рис рыба",
            "!песня море",
            "!видео кот",
            "!кино кот",
        ] {
            let scheduler = SchedulerStub::default();
            let route = handle_dialog_message_update_or_else(
                &scheduler,
                &not_admin,
                group_message_update(text)?,
                |_| async { Ok::<(), std::io::Error>(()) },
            )
            .await?;
            assert_eq!(route, DialogMessageUpdateRoute::Delegated, "{text}");
            assert!(scheduler.calls().is_empty(), "{text}");
        }

        for (text, admin_shortcut) in [
            ("!draw red fish", true),
            ("!кино кот", true),
            ("/draw@plotva_bot red fish", false),
            ("/video@plotva_bot кот", false),
        ] {
            let scheduler = SchedulerStub::default();
            handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                group_message_update(text)?,
                |_| async { Err::<(), std::io::Error>(std::io::Error::other("delegated")) },
            )
            .await?;
            assert_eq!(scheduler.metas()[0].admin_command, admin_shortcut, "{text}");
            assert_eq!(
                scheduler.priorities(),
                [if admin_shortcut {
                    ADMIN_COMMAND_PRIORITY
                } else {
                    HIGH_PRIORITY
                }],
                "{text}"
            );
        }

        let scheduler = SchedulerStub::default();
        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &test_config(),
            group_message_update("/movie@plotva_bot кот")?,
            |_| async { Ok::<(), std::io::Error>(()) },
        )
        .await?;
        assert_eq!(route, DialogMessageUpdateRoute::Delegated, "/movie is gone");
        Ok(())
    }

    #[tokio::test]
    async fn an_empty_generation_command_shows_how_to_use_it_instead_of_a_turn()
    -> Result<(), Box<dyn std::error::Error>> {
        let settings = SettingsStoreStub::with_chat(random_chat_settings(0, false));
        let rng = RngStub {
            random_response: 99,
            obscenifier: 1,
            obscenify_variant: 0,
        };
        for (text, typed) in [
            ("/video@plotva_bot", "/video@plotva_bot"),
            ("/gif@plotva_bot", "/gif@plotva_bot"),
            ("/draw@plotva_bot", "/draw@plotva_bot"),
            ("/song@plotva_bot   ", "/song@plotva_bot"),
            ("!кино", "!кино"),
        ] {
            let scheduler = SchedulerStub::default();
            let effects = EffectsStub::default();
            let route = handle_dialog_or_random_message_update_or_else(
                &scheduler,
                &settings,
                &effects,
                &rng,
                &test_config(),
                group_message_update(text)?,
                |_| async { Err::<(), std::io::Error>(std::io::Error::other("delegated")) },
            )
            .await?;
            assert_eq!(route, DialogMessageUpdateRoute::CommandUsageHint, "{text}");
            assert!(scheduler.calls().is_empty(), "{text}");
            let hints = effects.sent_usage_hints();
            assert_eq!(hints.len(), 1, "{text}");
            let hint = &hints[0];
            assert!(
                hint.notice
                    .message
                    .text
                    .starts_with(&format!("Напишите после <code>{typed}</code>")),
                "{text}: {}",
                hint.notice.message.text
            );
            assert!(
                hint.notice
                    .message
                    .text
                    .contains(&format!("<code>{typed} "))
            );
            assert_eq!(hint.notice.delete_after, COMMAND_USAGE_HINT_TTL);
            assert_eq!(hint.notice.message.allow_sending_without_reply, Some(true));
            assert_eq!(
                (
                    hint.command_message.chat_id,
                    hint.command_message.message_id
                ),
                (-100, 78),
                "{text}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_reply_or_media_gives_an_empty_command_its_subject()
    -> Result<(), Box<dyn std::error::Error>> {
        let message =
            |extra: serde_json::Value| -> Result<carapax::types::Message, serde_json::Error> {
                let mut value = json!({
                    "message_id": 77,
                    "date": 1_710_000_000,
                    "chat": {"id": 42, "type": "private", "first_name": "Ada"},
                    "from": {"id": 99, "is_bot": false, "first_name": "Ada"},
                });
                value
                    .as_object_mut()
                    .expect("message object")
                    .extend(extra.as_object().expect("extra object").clone());
                serde_json::from_value(value)
            };
        assert!(command_subject_missing(
            &message(json!({"text": "/video"}))?,
            ""
        ));
        assert!(!command_subject_missing(
            &message(json!({"text": "/video"}))?,
            "кот"
        ));
        let reply = message(json!({
            "text": "/video",
            "reply_to_message": {
                "message_id": 70,
                "date": 1_709_999_000,
                "chat": {"id": 42, "type": "private", "first_name": "Ada"},
                "text": "кот на крыше"
            }
        }))?;
        assert!(!command_subject_missing(&reply, ""));
        let topic_root = message(json!({
            "text": "/video",
            "message_thread_id": 70,
            "reply_to_message": {
                "message_id": 70,
                "date": 1_709_999_000,
                "chat": {"id": 42, "type": "private", "first_name": "Ada"},
                "text": "Видео"
            }
        }))?;
        assert!(
            command_subject_missing(&topic_root, ""),
            "the topic's first message is not a subject"
        );
        // In a private chat the topic ID is not the ID of its first message.
        let private_topic_root = message(json!({
            "text": "/video",
            "message_thread_id": 71,
            "reply_to_message": {
                "message_id": 70,
                "date": 1_709_999_000,
                "chat": {"id": 42, "type": "private", "first_name": "Ada"},
                "forum_topic_created": {"name": "Видео", "icon_color": 7322096}
            }
        }))?;
        assert!(command_subject_missing(&private_topic_root, ""));
        let photo = message(json!({
            "caption": "/video",
            "photo": [{"file_id": "f", "file_unique_id": "u", "width": 64, "height": 64}]
        }))?;
        assert!(!command_subject_missing(&photo, ""));
        Ok(())
    }

    #[tokio::test]
    async fn draw_api_shortcut_is_only_for_admins() -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = SchedulerStub::default();
        let config = DialogMessageUpdateConfig {
            admin_ids: vec![1],
            ..test_config()
        };
        let route = handle_dialog_message_update_or_else(
            &scheduler,
            &config,
            group_message_update("@plotva_bot % red fish")?,
            |_| async { Err::<(), std::io::Error>(std::io::Error::other("delegated")) },
        )
        .await?;
        assert!(
            matches!(route, DialogMessageUpdateRoute::Scheduled { .. }),
            "{route:?}"
        );
        let metas = scheduler.metas();
        assert_eq!(metas[0].requested_tool, "");
        assert_eq!(metas[0].draw_request, "");
        assert!(!metas[0].annotation.contains("draw_api"), "{metas:?}");
        Ok(())
    }

    #[tokio::test]
    async fn attachment_shortcuts_keep_media_in_agent_context()
    -> Result<(), Box<dyn std::error::Error>> {
        for update in [
            photo_caption_update("@plotva_bot нарисуй рыбу")?,
            reply_photo_text_update("@plotva_bot нарисуй иначе", "рыба")?,
            reply_audio_text_update("!song снова")?,
            reply_video_text_update("@plotva_bot что здесь?")?,
        ] {
            let scheduler = SchedulerStub::default();
            let route = handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                update,
                |_| async { Err("unexpected delegation") },
            )
            .await?;
            assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
            assert!(!scheduler.metas()[0].attachments.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn media_routing_leaves_talk_about_a_song_to_the_agent()
    -> Result<(), Box<dyn std::error::Error>> {
        for text in ["@plotva_bot песня огонь", "@plotva_bot песня про море"]
        {
            let scheduler = SchedulerStub::default();
            let route = handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                group_message_update(text)?,
                |_| async { Err("unexpected delegation") },
            )
            .await?;
            assert!(
                matches!(route, DialogMessageUpdateRoute::Scheduled { .. }),
                "{text}"
            );
            assert_eq!(scheduler.metas()[0].requested_tool, "", "{text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn media_routing_leaves_photo_changes_to_the_agent()
    -> Result<(), Box<dyn std::error::Error>> {
        for update in [
            photo_caption_update("Сделай видео, как трамвай уезжает")?,
            reply_photo_text_update("@plotva_bot Сделай гифку", "Трамвай")?,
            photo_caption_update("Сделай фон светлее")?,
        ] {
            let scheduler = SchedulerStub::default();
            let route = handle_dialog_message_update_or_else(
                &scheduler,
                &test_config(),
                update,
                |_| async { Err("unexpected delegation") },
            )
            .await?;
            assert!(matches!(route, DialogMessageUpdateRoute::Scheduled { .. }));
            let metas = scheduler.metas();
            assert!(!metas[0].attachments.is_empty());
            assert_ne!(metas[0].requested_tool, "draw_image");
        }
        Ok(())
    }

    #[derive(Default)]
    struct SchedulerStub {
        calls: Mutex<Vec<String>>,
        metas: Mutex<Vec<ChatMessageMeta>>,
        priorities: Mutex<Vec<i32>>,
    }

    impl SchedulerStub {
        fn calls(&self) -> Vec<String> {
            lock(&self.calls).clone()
        }

        fn metas(&self) -> Vec<ChatMessageMeta> {
            lock(&self.metas).clone()
        }

        fn priorities(&self) -> Vec<i32> {
            lock(&self.priorities).clone()
        }
    }

    impl DialogMessageScheduler for SchedulerStub {
        type Error = std::convert::Infallible;

        fn schedule_dialog_message<'a>(
            &'a self,
            schedule: DialogMessageSchedule<'a>,
        ) -> DialogMessageFuture<'a, DialogMessageScheduleReport, Self::Error> {
            Box::pin(async move {
                lock(&self.calls).push(schedule.message_text.to_owned());
                lock(&self.metas).push(schedule.meta.clone());
                lock(&self.priorities).push(schedule.priority);
                Ok(DialogMessageScheduleReport {
                    queue_name: schedule.queue_name.to_owned(),
                    delay: Duration::ZERO,
                    replaced: false,
                    rate_limited: false,
                })
            })
        }
    }

    #[derive(Default)]
    struct ImageSchedulerCaptureStub {
        result: crate::dialog_tools::DrawImageScheduleResult,
        calls: Mutex<Vec<DrawImageScheduleRequest>>,
        capture_calls: Mutex<Vec<(String, i32, Vec<openplotva_core::ChatAttachment>)>>,
    }

    impl ImageSchedulerCaptureStub {
        fn scheduled() -> Self {
            Self {
                result: crate::dialog_tools::DrawImageScheduleResult {
                    status: "scheduled".to_owned(),
                    no_reply: false,
                    ..crate::dialog_tools::DrawImageScheduleResult::default()
                },
                ..Self::default()
            }
        }

        fn calls(&self) -> Vec<DrawImageScheduleRequest> {
            lock(&self.calls).clone()
        }
    }

    impl ImageScheduler for ImageSchedulerCaptureStub {
        fn capture_media_group_image(
            &self,
            media_group_id: &str,
            message_id: i32,
            attachments: &[openplotva_core::ChatAttachment],
        ) {
            let mut calls = lock(&self.capture_calls);
            if calls
                .iter()
                .any(|(group_id, id, _)| group_id == media_group_id && *id == message_id)
            {
                return;
            }
            calls.push((media_group_id.to_owned(), message_id, attachments.to_vec()));
        }

        fn schedule_image<'a>(
            &'a self,
            request: DrawImageScheduleRequest,
        ) -> crate::dialog_tools::DrawImageFuture<'a> {
            Box::pin(async move {
                lock(&self.calls).push(request);
                Ok(self.result.clone())
            })
        }
    }

    #[derive(Default)]
    struct AlbumImageSchedulerStub {
        calls: Mutex<Vec<DrawImageScheduleRequest>>,
        capture_calls: Mutex<Vec<(String, i32, Vec<openplotva_core::ChatAttachment>)>>,
    }

    impl AlbumImageSchedulerStub {
        fn calls(&self) -> Vec<DrawImageScheduleRequest> {
            lock(&self.calls).clone()
        }

        fn capture_calls(&self) -> Vec<(String, i32, Vec<openplotva_core::ChatAttachment>)> {
            lock(&self.capture_calls).clone()
        }
    }

    impl ImageScheduler for AlbumImageSchedulerStub {
        fn capture_media_group_image(
            &self,
            media_group_id: &str,
            message_id: i32,
            attachments: &[openplotva_core::ChatAttachment],
        ) {
            let mut calls = lock(&self.capture_calls);
            if calls
                .iter()
                .any(|(group_id, id, _)| group_id == media_group_id && *id == message_id)
            {
                return;
            }
            calls.push((media_group_id.to_owned(), message_id, attachments.to_vec()));
        }

        fn schedule_image<'a>(
            &'a self,
            request: DrawImageScheduleRequest,
        ) -> crate::dialog_tools::DrawImageFuture<'a> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(25)).await;
                lock(&self.calls).push(request);
                Ok(crate::dialog_tools::DrawImageScheduleResult {
                    status: "scheduled".to_owned(),
                    no_reply: false,
                    ..crate::dialog_tools::DrawImageScheduleResult::default()
                })
            })
        }
    }

    #[derive(Debug)]
    struct ImageEditFileResolverStub {
        result: crate::dialog_tools::ImageEditFileSelection,
        calls: Mutex<Vec<(Vec<openplotva_core::ChatAttachment>, String)>>,
        capture_calls: Mutex<Vec<(String, i32, Vec<openplotva_core::ChatAttachment>)>>,
    }

    impl ImageEditFileResolverStub {
        fn successful(result: crate::dialog_tools::ImageEditFileSelection) -> Self {
            Self {
                result,
                calls: Mutex::new(Vec::new()),
                capture_calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<(Vec<openplotva_core::ChatAttachment>, String)> {
            lock(&self.calls).clone()
        }

        fn capture_calls(&self) -> Vec<(String, i32, Vec<openplotva_core::ChatAttachment>)> {
            lock(&self.capture_calls).clone()
        }
    }

    impl crate::dialog_tools::ImageEditFileResolver for ImageEditFileResolverStub {
        fn capture_image_attachments(
            &self,
            media_group_id: &str,
            message_id: i32,
            attachments: &[openplotva_core::ChatAttachment],
        ) {
            lock(&self.capture_calls).push((
                media_group_id.to_owned(),
                message_id,
                attachments.to_vec(),
            ));
        }

        fn resolve_image_edit_files<'a>(
            &'a self,
            attachments: &'a [openplotva_core::ChatAttachment],
            media_group_id: &'a str,
            _chat_id: i64,
            _thread_id: Option<i32>,
        ) -> crate::dialog_tools::ImageEditFileResolveFuture<'a> {
            let result = self.result.clone();
            lock(&self.calls).push((attachments.to_vec(), media_group_id.to_owned()));
            Box::pin(async move { Ok(result) })
        }
    }

    #[derive(Clone, Debug)]
    struct MusicReceiptTransport;

    impl crate::telegram_outbox::TelegramOutboxTransport for MusicReceiptTransport {
        fn execute<'a>(
            &'a self,
            command: openplotva_telegram::OutboundCommand,
        ) -> crate::telegram_outbox::TelegramOutboxTransportFuture<'a> {
            Box::pin(async move {
                let (_, _, payload) = command.into_storage_parts().expect("rich command");
                assert_eq!(payload["chat_id"], -100);
                let message = serde_json::from_value(serde_json::json!({
                    "message_id":100,"date":1,"chat":{"id":-100,"type":"supergroup","title":"Group"}
                }))
                .expect("Telegram receipt");
                Ok(openplotva_telegram::TelegramOutboundResponse::Message(
                    Box::new(message),
                ))
            })
        }
    }

    struct MusicMaterialProviderStub {
        material: crate::music_jobs::SongMaterial,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl MusicMaterialProviderStub {
        fn new(material: crate::music_jobs::SongMaterial) -> Self {
            Self {
                material,
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn calls(&self) -> Vec<String> {
            lock(&self.calls).clone()
        }
    }

    impl crate::music_jobs::SongMaterialProvider for MusicMaterialProviderStub {
        fn build_song_material<'a>(
            &'a self,
            params: &'a MusicGenJobParams,
            topic: &'a str,
        ) -> crate::music_jobs::SongMaterialFuture<'a> {
            let material = self.material.clone();
            lock(&self.calls).push(format!("{}:{}", params.user_id, topic.trim()));
            Box::pin(async move { Ok(material) })
        }
    }

    #[derive(Clone, Debug)]
    struct MusicGeneratorStub {
        result: crate::music_jobs::GeneratedSongAudio,
        requests: Arc<Mutex<Vec<crate::music_jobs::MusicGenerationRequest>>>,
    }

    impl MusicGeneratorStub {
        fn success(result: crate::music_jobs::GeneratedSongAudio) -> Self {
            Self {
                result,
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn requests(&self) -> Vec<crate::music_jobs::MusicGenerationRequest> {
            lock(&self.requests).clone()
        }
    }

    impl crate::music_jobs::MusicGenerator for MusicGeneratorStub {
        fn generate_song<'a>(
            &'a self,
            request: crate::music_jobs::MusicGenerationRequest,
        ) -> crate::music_jobs::MusicGenerationFuture<'a> {
            let result = self.result.clone();
            lock(&self.requests).push(request);
            Box::pin(async move { Ok(result) })
        }
    }

    #[derive(Clone, Debug)]
    struct TestEffectError(&'static str);

    impl fmt::Display for TestEffectError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.0)
        }
    }

    #[tokio::test]
    async fn image_fallback_notice_dispatcher_keeps_explanation_and_reply_context() {
        let queue = Arc::new(DispatcherQueue::new(DispatcherConfig::default()));
        let sender = DrawQueueNoticeDispatcherSender::new(Arc::clone(&queue));
        crate::dialog_tools::ImageFallbackNoticeSender::send_image_fallback_notice(
            &sender,
            &crate::dialog_tools::DrawImageScheduleRequest {
                chat_id: -100,
                thread_id: Some(7),
                message_id: 78,
                ..Default::default()
            },
        )
        .await
        .expect("notice queued");

        let snapshot = queue.snapshot();
        assert_eq!(snapshot.immediate.len(), 1);
        let item = &snapshot.immediate[0];
        assert_eq!(item.chat_id, -100);
        assert_eq!(item.ephemeral_delete_after, None);
        assert!(item.protected);
        let item = queue.dequeue_immediate().expect("outbound item");
        let Some(TelegramOutboundMethod::SendMessage(method)) = item.into_method() else {
            panic!("expected text message");
        };
        let payload = serde_json::to_value(method).expect("payload");
        assert!(payload["text"].as_str().expect("text").contains("VIP"));
        assert!(
            payload["text"]
                .as_str()
                .expect("text")
                .contains("попробую нарисовать новое изображение")
        );
        assert_eq!(payload["reply_parameters"]["message_id"], 78);
        assert_eq!(payload["message_thread_id"], 7);
    }

    #[tokio::test]
    async fn draw_queue_notice_dispatcher_sender_queues_ephemeral_reply() {
        let queue = Arc::new(DispatcherQueue::new(DispatcherConfig::default()));
        let sender = DrawQueueNoticeDispatcherSender::new(Arc::clone(&queue));

        crate::dialog_tools::DrawQueueNoticeSender::send_draw_queue_notice(
            &sender,
            crate::dialog_tools::DrawQueueNotice {
                chat_id: -100,
                thread_id: Some(7),
                reply_to_message_id: 78,
                text: "Заказ записан в очередь".to_owned(),
                render_as: TELEGRAM_PARSE_MODE_HTML.to_owned(),
                delete_after: Duration::from_secs(300),
                notice: crate::notice_rewrite::ServiceNotice::DrawQueue {
                    ahead: 10,
                    estimated_wait: "8 мин.".to_owned(),
                },
                request_text: "нарисуй замок".to_owned(),
            },
        )
        .await;

        let snapshot = queue.snapshot();
        assert!(snapshot.regular.is_empty());
        assert_eq!(snapshot.immediate.len(), 1);
        let item = &snapshot.immediate[0];
        assert_eq!(item.chat_id, -100);
        assert!(item.virtual_id.starts_with("draw-queue-notice-vmsg-"));
        assert_eq!(item.ephemeral_delete_after, Some(Duration::from_secs(300)));
    }

    struct NoticeRewriterStub {
        written: Option<&'static str>,
        seen: Mutex<Vec<(i64, String, crate::notice_rewrite::ServiceNotice)>>,
    }

    impl crate::notice_rewrite::NoticeRewriter for NoticeRewriterStub {
        fn rewrite<'a>(
            &'a self,
            chat_id: i64,
            request_text: &'a str,
            notice: &'a crate::notice_rewrite::ServiceNotice,
        ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
            lock(&self.seen).push((chat_id, request_text.to_owned(), notice.clone()));
            Box::pin(async move { self.written.and_then(|written| notice.render(written)) })
        }
    }

    fn sent_notice(queue: &DispatcherQueue) -> serde_json::Value {
        let item = queue.dequeue_immediate().expect("outbound item");
        let Some(TelegramOutboundMethod::SendMessage(method)) = item.into_method() else {
            panic!("expected text message");
        };
        serde_json::to_value(method).expect("payload")
    }

    #[tokio::test]
    async fn notice_dispatcher_sends_the_reworded_notice_or_the_fixed_text() {
        let queue = Arc::new(DispatcherQueue::new(DispatcherConfig::default()));
        let rewriter = Arc::new(NoticeRewriterStub {
            written: Some("Мур, впереди {ahead}, ждать {wait}. [Лапу сюда]."),
            seen: Mutex::new(Vec::new()),
        });
        let sender = DrawQueueNoticeDispatcherSender::new(Arc::clone(&queue))
            .with_rewriter(Arc::clone(&rewriter) as _);
        let queue_notice = crate::dialog_tools::DrawQueueNotice {
            chat_id: -100,
            thread_id: None,
            reply_to_message_id: 78,
            text: "fixed edit notice".to_owned(),
            render_as: String::new(),
            delete_after: Duration::from_secs(60),
            notice: crate::notice_rewrite::ServiceNotice::DrawQueue {
                ahead: 10,
                estimated_wait: "8 мин.".to_owned(),
            },
            request_text: "нарисуй замок".to_owned(),
        };
        crate::dialog_tools::DrawQueueNoticeSender::send_draw_queue_notice(
            &sender,
            queue_notice.clone(),
        )
        .await;
        let payload = sent_notice(&queue);
        assert_eq!(
            payload["text"],
            "Мур, впереди <u>10</u>, ждать <u>8 мин.</u>. <a href=\"https://t.me/PlotvoBot?start=vip\">Лапу сюда</a>."
        );
        assert_eq!(payload["parse_mode"], TELEGRAM_PARSE_MODE_HTML);
        assert_eq!(
            lock(&rewriter.seen)[0],
            (
                -100,
                "нарисуй замок".to_owned(),
                queue_notice.notice.clone()
            )
        );

        // The VIP fallback notice has no placeholders, so this text loses the VIP
        // condition and the fixed explanation goes out.
        crate::dialog_tools::ImageFallbackNoticeSender::send_image_fallback_notice(
            &sender,
            &crate::dialog_tools::DrawImageScheduleRequest {
                chat_id: -100,
                message_id: 79,
                message_text: "сделай её ночной".to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("notice queued");
        let payload = sent_notice(&queue);
        assert_eq!(
            payload["text"],
            crate::dialog_tools::IMAGE_EDIT_FALLBACK_NOTICE
        );
        assert!(payload.get("parse_mode").is_none());
        assert_eq!(
            lock(&rewriter.seen)[1],
            (
                -100,
                "сделай её ночной".to_owned(),
                crate::notice_rewrite::ServiceNotice::VipEditFallback
            )
        );
    }

    type ImageTelegramSenderCapture = TelegramMethodCapture;
    type MusicTelegramSenderCapture = TelegramMethodCapture;

    #[derive(Clone, Debug)]
    struct TelegramMethodCapture {
        state: Arc<Mutex<TelegramMethodCaptureState>>,
    }

    #[derive(Debug)]
    struct TelegramMethodCaptureState {
        methods: Vec<(TelegramOutboundMethodKind, Value)>,
        responses: VecDeque<Result<TelegramOutboundResponse, String>>,
        downloads: Vec<String>,
    }

    impl TelegramMethodCapture {
        fn new(responses: Vec<Result<TelegramOutboundResponse, String>>) -> Self {
            Self {
                state: Arc::new(Mutex::new(TelegramMethodCaptureState {
                    methods: Vec::new(),
                    responses: responses.into(),
                    downloads: Vec::new(),
                })),
            }
        }

        fn methods(&self) -> Vec<(TelegramOutboundMethodKind, Value)> {
            lock(&self.state).methods.clone()
        }

        fn downloads(&self) -> Vec<String> {
            lock(&self.state).downloads.clone()
        }

        fn record_method(
            &self,
            method: &TelegramOutboundMethod,
        ) -> Result<TelegramOutboundResponse, String> {
            self.record_method_with_payload(method, outbound_method_payload(method))
        }

        fn record_method_with_payload(
            &self,
            method: &TelegramOutboundMethod,
            payload: Value,
        ) -> Result<TelegramOutboundResponse, String> {
            let mut state = lock(&self.state);
            state.methods.push((method.kind(), payload));
            state
                .responses
                .pop_front()
                .unwrap_or(Ok(TelegramOutboundResponse::Boolean(true)))
        }
    }

    impl crate::image_jobs::ImageJobTelegramSender for TelegramMethodCapture {
        fn send_image_job_method<'a>(
            &'a self,
            method: TelegramOutboundMethod,
        ) -> crate::image_jobs::ImageJobEffectFuture<'a, Result<TelegramOutboundResponse, String>>
        {
            Box::pin(async move { self.record_method(&method) })
        }
    }

    impl crate::music_jobs::MusicTelegramSender for TelegramMethodCapture {
        fn download_music_file<'a>(
            &'a self,
            file_id: &'a str,
        ) -> crate::music_jobs::MusicJobEffectFuture<'a, Result<Vec<u8>, String>> {
            Box::pin(async move {
                lock(&self.state).downloads.push(file_id.to_owned());
                Ok(Vec::new())
            })
        }
    }

    impl DirectDrawApiTelegramSender for TelegramMethodCapture {
        fn send_direct_draw_api_photo<'a>(
            &'a self,
            request: PhotoMessageRequest,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<carapax::types::Message, DirectDrawApiSendError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                let plan = openplotva_telegram::build_photo_message_plan(&request)
                    .map_err(|error| DirectDrawApiSendError::plain(error.to_string()))?;
                let payload = plan
                    .to_persistence_payload()
                    .map_err(|error| DirectDrawApiSendError::plain(error.to_string()))?;
                let method = openplotva_telegram::build_photo_message_method(&request)
                    .map_err(|error| DirectDrawApiSendError::plain(error.to_string()))?;
                let response = self
                    .record_method_with_payload(
                        &TelegramOutboundMethod::from(method),
                        persistence_payload_json(&payload)
                            .map_err(DirectDrawApiSendError::plain)?,
                    )
                    .map_err(DirectDrawApiSendError::plain)?;
                match response {
                    TelegramOutboundResponse::Message(message) => Ok(*message),
                    other => Err(DirectDrawApiSendError::plain(format!(
                        "sendPhoto returned {other:?}"
                    ))),
                }
            })
        }
    }

    fn outbound_method_payload(method: &TelegramOutboundMethod) -> Value {
        match method {
            TelegramOutboundMethod::SendMessage(method) => {
                serde_json::to_value(&**method).expect("sendMessage payload")
            }
            TelegramOutboundMethod::SendSticker(method) => {
                json!({ "debug": format!("{method:?}") })
            }
            TelegramOutboundMethod::SendPhoto(method) => {
                json!({ "debug": format!("{method:?}") })
            }
            TelegramOutboundMethod::SendAudio(method) => {
                json!({ "debug": format!("{method:?}") })
            }
            TelegramOutboundMethod::DeleteMessage(method) => {
                serde_json::to_value(&**method).expect("deleteMessage payload")
            }
            _ => Value::Null,
        }
    }

    fn persistence_payload_json(
        payload: &openplotva_telegram::DispatcherPersistencePayload,
    ) -> Result<Value, String> {
        let message: Value =
            serde_json::from_slice(&payload.message).map_err(|error| error.to_string())?;
        Ok(json!({
            "message_type": payload.message_type.clone(),
            "message": message,
        }))
    }

    #[derive(Clone, Debug, Default)]
    struct MusicPermissionStoreCapture {
        loads: Arc<Mutex<Vec<i64>>>,
        saves: Arc<Mutex<Vec<i64>>>,
    }

    impl MusicPermissionStoreCapture {
        fn loads(&self) -> Vec<i64> {
            lock(&self.loads).clone()
        }

        fn saves(&self) -> Vec<i64> {
            lock(&self.saves).clone()
        }
    }

    impl crate::permissions::ChatPermissionStore for MusicPermissionStoreCapture {
        type Error = TestEffectError;

        fn load_context<'a>(
            &'a self,
            chat_id: i64,
        ) -> crate::permissions::ChatPermissionStoreFuture<
            'a,
            Result<crate::permissions::ChatPermissionContext, Self::Error>,
        > {
            Box::pin(async move {
                lock(&self.loads).push(chat_id);
                Ok(crate::permissions::ChatPermissionContext {
                    chat_type: Some("supergroup".to_owned()),
                    settings: None,
                })
            })
        }

        fn save_settings<'a>(
            &'a self,
            update: openplotva_core::ChatSettingsUpdate,
        ) -> crate::permissions::ChatPermissionStoreFuture<'a, Result<(), Self::Error>> {
            Box::pin(async move {
                lock(&self.saves).push(update.chat_id);
                Ok(())
            })
        }
    }

    #[derive(Clone, Debug, Default)]
    struct MusicReferenceFileStoreCapture {
        lookups: Arc<Mutex<Vec<String>>>,
    }

    impl MusicReferenceFileStoreCapture {
        fn lookups(&self) -> Vec<String> {
            lock(&self.lookups).clone()
        }
    }

    impl crate::music_jobs::MusicReferenceFileStore for MusicReferenceFileStoreCapture {
        type Error = TestEffectError;

        fn music_file_by_unique_id<'a>(
            &'a self,
            file_unique_id: &'a str,
        ) -> crate::music_jobs::MusicJobEffectFuture<
            'a,
            Result<Option<openplotva_storage::TelegramFileRecord>, Self::Error>,
        > {
            Box::pin(async move {
                lock(&self.lookups).push(file_unique_id.to_owned());
                Ok(None)
            })
        }
    }

    #[derive(Clone, Debug)]
    struct DialogProviderStub {
        output: openplotva_dialog::DialogOutput,
        inputs: Arc<Mutex<Vec<openplotva_dialog::DialogInput>>>,
    }

    impl DialogProviderStub {
        fn returning(answer: &str) -> Self {
            Self {
                output: openplotva_dialog::DialogOutput {
                    provider: "stub".to_owned(),
                    answer: answer.to_owned(),
                    ..openplotva_dialog::DialogOutput::default()
                },
                inputs: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn inputs(&self) -> Vec<openplotva_dialog::DialogInput> {
            lock(&self.inputs).clone()
        }
    }

    impl openplotva_llm::ChatProvider for DialogProviderStub {
        fn provider_name(&self) -> &str {
            "stub"
        }

        fn as_chat_step(&self) -> Option<&dyn openplotva_llm::ChatStepProvider> {
            Some(self)
        }
    }

    impl openplotva_llm::ChatStepProvider for DialogProviderStub {
        fn provider_name(&self) -> &str {
            "stub"
        }

        fn supports_native_tools(&self) -> bool {
            true
        }

        fn run_chat_step<'a>(
            &'a self,
            request: openplotva_dialog::ChatStepRequest,
        ) -> openplotva_llm::ChatStepFuture<'a> {
            let answer = crate::dialog_jobs::dialog_job_answer(&self.output);
            let provider = self.output.provider.clone();
            lock(&self.inputs).push(request.input);
            Box::pin(async move {
                Ok(openplotva_dialog::ChatStepOutput {
                    provider,
                    text: answer,
                    ..openplotva_dialog::ChatStepOutput::default()
                })
            })
        }
    }

    struct NoToolbox;

    impl openplotva_dialog::DialogToolbox for NoToolbox {}

    fn stub_session_wiring() -> crate::dialog_turn::SessionWorkerWiring {
        crate::dialog_turn::SessionWorkerWiring {
            toolbox: Arc::new(NoToolbox),
            reactor: None,
            gradius: None,
            registry: Arc::new(crate::dialog_turn::DialogSessionRegistry::new()),
            max_iterations: 8,
            max_messages: 4,
            tool_extension_secs: 60,
            hard_cap_secs: 300,
            max_draws: 1,
            max_songs: 1,
        }
    }

    #[derive(Debug)]
    struct VipStatusStub(bool);

    impl crate::dialog_tools::DrawImageVipStatus for VipStatusStub {
        fn is_draw_image_vip<'a>(
            &'a self,
            _user_id: i64,
        ) -> crate::dialog_tools::DrawImageVipStatusFuture<'a> {
            Box::pin(async move { self.0 })
        }
    }

    #[derive(Default)]
    struct SettingsStoreStub {
        chat: Mutex<Option<ChatSettings>>,
        user: Mutex<Option<UserSettings>>,
    }

    impl SettingsStoreStub {
        fn with_chat(chat: ChatSettings) -> Self {
            Self {
                chat: Mutex::new(Some(chat)),
                user: Mutex::new(None),
            }
        }

        fn with_user_disabled(self, disabled: bool) -> Self {
            *lock(&self.user) = Some(UserSettings {
                user_id: 99,
                disable_random_reactivity: disabled,
                hide_original_draw_prompt: false,
                updated: OffsetDateTime::UNIX_EPOCH,
            });
            self
        }
    }

    impl RandomDialogSettingsStore for SettingsStoreStub {
        type Error = std::convert::Infallible;

        fn random_chat_settings<'a>(
            &'a self,
            _chat_id: i64,
        ) -> DialogMessageFuture<'a, Option<ChatSettings>, Self::Error> {
            Box::pin(async move { Ok(lock(&self.chat).clone()) })
        }

        fn random_user_settings<'a>(
            &'a self,
            _user_id: i64,
        ) -> DialogMessageFuture<'a, Option<UserSettings>, Self::Error> {
            Box::pin(async move { Ok(lock(&self.user).clone()) })
        }
    }

    #[derive(Clone, Copy)]
    struct RngStub {
        random_response: i32,
        obscenifier: i32,
        obscenify_variant: i32,
    }

    impl RandomDialogRng for RngStub {
        fn random_response_roll(&self) -> i32 {
            self.random_response
        }

        fn obscenifier_roll(&self) -> i32 {
            self.obscenifier
        }

        fn obscenify_variant_roll(&self) -> i32 {
            self.obscenify_variant
        }
    }

    #[derive(Default)]
    struct EffectsStub {
        texts: Mutex<Vec<String>>,
        song_notices: Mutex<Vec<DirectSongNoticePlan>>,
        draw_failures: Mutex<Vec<DirectDrawFailurePlan>>,
        usage_hints: Mutex<Vec<CommandUsageHintPlan>>,
    }

    impl EffectsStub {
        fn sent_texts(&self) -> Vec<String> {
            lock(&self.texts).clone()
        }

        fn sent_usage_hints(&self) -> Vec<CommandUsageHintPlan> {
            lock(&self.usage_hints).clone()
        }

        fn sent_song_notices(&self) -> Vec<DirectSongNoticePlan> {
            lock(&self.song_notices).clone()
        }
    }

    impl RandomDialogEffects for EffectsStub {
        type Error = std::convert::Infallible;

        fn send_random_obscenified_text<'a>(
            &'a self,
            plan: RandomObscenifiedTextPlan,
        ) -> DialogMessageFuture<'a, (), Self::Error> {
            Box::pin(async move {
                lock(&self.texts).push(plan.message.text);
                Ok(())
            })
        }
    }

    impl DirectSongNoticeEffects for EffectsStub {
        fn send_direct_song_notice<'a>(
            &'a self,
            plan: DirectSongNoticePlan,
        ) -> DirectSongNoticeFuture<'a> {
            Box::pin(async move {
                lock(&self.song_notices).push(plan);
                Ok(())
            })
        }

        fn send_direct_draw_failure<'a>(
            &'a self,
            plan: DirectDrawFailurePlan,
        ) -> DirectDrawFailureFuture<'a> {
            Box::pin(async move {
                lock(&self.draw_failures).push(plan);
                Ok(())
            })
        }

        fn send_command_usage_hint<'a>(
            &'a self,
            plan: CommandUsageHintPlan,
        ) -> DirectSongNoticeFuture<'a> {
            Box::pin(async move {
                lock(&self.usage_hints).push(plan);
                Ok(())
            })
        }
    }

    #[derive(Clone)]
    struct DirectImageGeneratorStub {
        result: Result<ImageGenerationResult, ImageGenerationError>,
        requests: Arc<Mutex<Vec<ImageGenerationRequest>>>,
    }

    impl DirectImageGeneratorStub {
        fn success(result: ImageGenerationResult) -> Self {
            Self {
                result: Ok(result),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn requests(&self) -> Vec<ImageGenerationRequest> {
            lock(&self.requests).clone()
        }
    }

    impl ImageGenerator for DirectImageGeneratorStub {
        fn generate_image<'a>(
            &'a self,
            request: ImageGenerationRequest,
        ) -> crate::image_jobs::ImageGenerationFuture<'a> {
            let result = self.result.clone();
            lock(&self.requests).push(request);
            Box::pin(async move { result })
        }
    }

    #[derive(Clone, Default)]
    struct DirectDrawApiSenderStub {
        requests: Arc<Mutex<Vec<PhotoMessageRequest>>>,
        error: Arc<Mutex<Option<DirectDrawApiSendError>>>,
        response: Arc<Mutex<Option<carapax::types::Message>>>,
    }

    impl DirectDrawApiSenderStub {
        fn success(response: carapax::types::Message) -> Self {
            Self {
                requests: Arc::new(Mutex::new(Vec::new())),
                error: Arc::new(Mutex::new(None)),
                response: Arc::new(Mutex::new(Some(response))),
            }
        }

        fn requests(&self) -> Vec<PhotoMessageRequest> {
            lock(&self.requests).clone()
        }

        fn fail(error: DirectDrawApiSendError) -> Self {
            Self {
                requests: Arc::new(Mutex::new(Vec::new())),
                error: Arc::new(Mutex::new(Some(error))),
                response: Arc::new(Mutex::new(None)),
            }
        }
    }

    impl DirectDrawApiTelegramSender for DirectDrawApiSenderStub {
        fn send_direct_draw_api_photo<'a>(
            &'a self,
            request: PhotoMessageRequest,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<carapax::types::Message, DirectDrawApiSendError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                lock(&self.requests).push(request);
                if let Some(error) = lock(&self.error).clone() {
                    return Err(error);
                }
                lock(&self.response)
                    .clone()
                    .ok_or_else(|| DirectDrawApiSendError::plain("missing response"))
            })
        }
    }

    #[derive(Clone, Debug, Default)]
    struct DirectDrawApiRateLimitEffectsStub {
        rate_limited: bool,
        checks: Arc<Mutex<Vec<i64>>>,
        sets: Arc<Mutex<Vec<(i64, Duration)>>>,
    }

    impl DirectDrawApiRateLimitEffectsStub {
        fn limited() -> Self {
            Self {
                rate_limited: true,
                checks: Arc::new(Mutex::new(Vec::new())),
                sets: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn checks(&self) -> Vec<i64> {
            lock(&self.checks).clone()
        }

        fn sets(&self) -> Vec<(i64, Duration)> {
            lock(&self.sets).clone()
        }
    }

    impl DirectDrawApiRateLimitEffects for DirectDrawApiRateLimitEffectsStub {
        fn is_direct_draw_api_rate_limited<'a>(
            &'a self,
            chat_id: i64,
            _now: OffsetDateTime,
        ) -> Pin<Box<dyn Future<Output = DirectDrawApiRateLimitReport> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.checks).push(chat_id);
                DirectDrawApiRateLimitReport {
                    rate_limited: self.rate_limited,
                    load_error: None,
                }
            })
        }

        fn set_direct_draw_api_rate_limit<'a>(
            &'a self,
            chat_id: i64,
            retry_after: Duration,
            _now: OffsetDateTime,
        ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.sets).push((chat_id, retry_after));
                None
            })
        }
    }

    #[derive(Clone, Debug, Default)]
    struct DirectDrawApiPermissionEffectsStub {
        calls: Arc<Mutex<Vec<i64>>>,
    }

    impl DirectDrawApiPermissionEffectsStub {
        fn calls(&self) -> Vec<i64> {
            lock(&self.calls).clone()
        }
    }

    impl DirectDrawApiPermissionEffects for DirectDrawApiPermissionEffectsStub {
        fn record_direct_draw_api_permission_error<'a>(
            &'a self,
            chat_id: i64,
        ) -> Pin<Box<dyn Future<Output = DirectDrawApiPermissionReport> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.calls).push(chat_id);
                DirectDrawApiPermissionReport {
                    load_error: None,
                    save_error: None,
                }
            })
        }
    }

    #[derive(Clone, Debug)]
    struct ImageEditProviderStub {
        result: Result<crate::image_jobs::ImageEditResult, crate::image_jobs::ImageEditError>,
        requests: Arc<Mutex<Vec<crate::image_jobs::ImageEditRequest>>>,
    }

    impl ImageEditProviderStub {
        fn success(image_urls: Vec<String>) -> Self {
            Self {
                result: Ok(crate::image_jobs::ImageEditResult {
                    image_urls,
                    ..crate::image_jobs::ImageEditResult::default()
                }),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn requests(&self) -> Vec<crate::image_jobs::ImageEditRequest> {
            lock(&self.requests).clone()
        }
    }

    impl crate::image_jobs::ImageEditor for ImageEditProviderStub {
        fn edit_image<'a>(
            &'a self,
            request: crate::image_jobs::ImageEditRequest,
        ) -> crate::image_jobs::ImageEditFuture<'a> {
            let result = self.result.clone();
            lock(&self.requests).push(request);
            Box::pin(async move { result })
        }
    }

    #[derive(Clone, Default)]
    struct DirectDrawApiHistoryStoreStub {
        entries: Arc<Mutex<Vec<HistoryTextEntry>>>,
    }

    impl DirectDrawApiHistoryStoreStub {
        fn entries(&self) -> Vec<HistoryTextEntry> {
            lock(&self.entries).clone()
        }
    }

    impl DirectDrawApiHistoryStore for DirectDrawApiHistoryStoreStub {
        fn record_direct_draw_api_history<'a>(
            &'a self,
            entry: HistoryTextEntry,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.entries).push(entry);
                Ok(())
            })
        }
    }

    #[derive(Clone, Default)]
    struct UpdateStateStoreStub {
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl UpdateStateStoreStub {
        fn calls(&self) -> Vec<String> {
            lock(&self.calls).clone()
        }
    }

    impl UpdateStateStore for UpdateStateStoreStub {
        type Error = std::io::Error;

        fn upsert_chat_state<'a>(
            &'a self,
            chat: &'a openplotva_core::ChatState,
        ) -> UpdateStateStoreFuture<'a, Self::Error> {
            Box::pin(async move {
                lock(&self.calls).push(format!(
                    "chat:{}:{}:{}:{}",
                    chat.id,
                    chat.chat_type,
                    chat.title
                        .as_deref()
                        .or(chat.first_name.as_deref())
                        .unwrap_or_default(),
                    chat.username.as_deref().unwrap_or_default()
                ));
                Ok(())
            })
        }

        fn upsert_user_state<'a>(
            &'a self,
            user: &'a openplotva_core::UserState,
        ) -> UpdateStateStoreFuture<'a, Self::Error> {
            Box::pin(async move {
                lock(&self.calls).push(format!(
                    "user:{}:{}:{}",
                    user.id,
                    user.first_name,
                    user.username.as_deref().unwrap_or_default()
                ));
                Ok(())
            })
        }

        fn upsert_telegram_file_metadata<'a>(
            &'a self,
            params: &'a openplotva_storage::TelegramFileMetadataUpsert,
        ) -> TelegramFileMetadataStoreFuture<'a, Self::Error> {
            Box::pin(async move {
                lock(&self.calls).push(format!("file:{}", params.file_unique_id));
                Ok(())
            })
        }
    }

    #[derive(Default)]
    struct TypingEffectsStub {
        calls: Mutex<Vec<(i64, Option<i32>)>>,
    }

    impl TypingEffectsStub {
        fn calls(&self) -> Vec<(i64, Option<i32>)> {
            lock(&self.calls).clone()
        }
    }

    impl DialogTypingActionEffects for TypingEffectsStub {
        fn send_dialog_typing_action<'a>(
            &'a self,
            chat_id: i64,
            thread_id: Option<i32>,
        ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.calls).push((chat_id, thread_id));
                DialogTypingActionReport::Sent
            })
        }
    }

    struct DurabilityOrderStub {
        queue: Arc<InMemoryTaskQueue>,
        events: Arc<Mutex<Vec<String>>>,
    }

    impl DialogTaskDurabilityBarrier for DurabilityOrderStub {
        fn durability_barrier(&self, task_id: i64) -> DialogTaskDurabilityFuture<'_> {
            Box::pin(async move {
                if self.queue.record(task_id).is_none() {
                    return Err("task missing before barrier".to_owned());
                }
                lock(&self.events).push(format!("barrier:{task_id}"));
                Ok(())
            })
        }
    }

    struct TypingOrderStub {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl DialogTypingActionEffects for TypingOrderStub {
        fn send_dialog_typing_action<'a>(
            &'a self,
            _chat_id: i64,
            _thread_id: Option<i32>,
        ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>> {
            Box::pin(async move {
                lock(&self.events).push("typing".to_owned());
                DialogTypingActionReport::Sent
            })
        }
    }

    struct PendingTypingStub;

    impl DialogTypingActionEffects for PendingTypingStub {
        fn send_dialog_typing_action<'a>(
            &'a self,
            _chat_id: i64,
            _thread_id: Option<i32>,
        ) -> Pin<Box<dyn Future<Output = DialogTypingActionReport> + Send + 'a>> {
            Box::pin(std::future::pending())
        }
    }

    #[derive(Default)]
    struct TaskEnqueueRateLimitStub {
        limited: bool,
        checks: Mutex<Vec<(i64, i64)>>,
        grows: Mutex<Vec<(i64, i64)>>,
    }

    impl TaskEnqueueRateLimitStub {
        fn limited() -> Self {
            Self {
                limited: true,
                ..Self::default()
            }
        }

        fn checks(&self) -> Vec<(i64, i64)> {
            lock(&self.checks).clone()
        }

        fn grows(&self) -> Vec<(i64, i64)> {
            lock(&self.grows).clone()
        }
    }

    impl TaskEnqueueRateLimit for TaskEnqueueRateLimitStub {
        fn check_task_enqueue_rate_limit<'a>(
            &'a self,
            chat_id: i64,
            user_id: i64,
            _now: OffsetDateTime,
        ) -> crate::rate_limits::TaskEnqueueRateLimitFuture<'a> {
            Box::pin(async move {
                lock(&self.checks).push((chat_id, user_id));
                crate::rate_limits::TaskEnqueueRateLimitReport {
                    limited: self.limited,
                    scope: self
                        .limited
                        .then_some(crate::rate_limits::TaskEnqueueRateLimitScope::UserChat),
                    error: None,
                }
            })
        }

        fn grow_task_enqueue_rate_limit<'a>(
            &'a self,
            chat_id: i64,
            user_id: i64,
            _now: OffsetDateTime,
        ) -> crate::rate_limits::TaskEnqueueRateLimitGrowFuture<'a> {
            Box::pin(async move {
                lock(&self.grows).push((chat_id, user_id));
                crate::rate_limits::TaskEnqueueRateLimitGrowReport::default()
            })
        }
    }

    fn test_config() -> DialogMessageUpdateConfig {
        let mut bot_user = TelegramUser::new(555, "Plotva".to_owned(), true);
        bot_user.username = Some("plotva_bot".to_owned().into());
        DialogMessageUpdateConfig {
            bot_user,
            queue_name: DIALOG_AIFARM_QUEUE_NAME.to_owned(),
            use_aifarm_budgets: true,
            aifarm_max_tokens: 4096,
            aifarm_random_max_tokens: 768,
            aifarm_default_max_tokens: 1024,
            aifarm_long_max_tokens: 2048,
            processing_timeout_seconds: 720,
            admin_ids: vec![99],
        }
    }

    fn random_chat_settings(reactivity: i32, obscenifier: bool) -> ChatSettings {
        ChatSettings {
            reactivity_percentage: reactivity,
            enable_obscenifier: obscenifier,
            ..ChatSettings::defaults(-100)
        }
    }

    fn message_update(text: &str) -> Result<TelegramUpdate, serde_json::Error> {
        message_update_at(text, 1_710_000_000)
    }

    fn message_update_at(text: &str, date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 12345,
            "message": {
                "message_id": 77,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text
            }
        }))
    }

    fn sent_private_photo_message() -> Result<carapax::types::Message, serde_json::Error> {
        serde_json::from_value(json!({
            "message_id": 500,
            "date": 1_710_000_100,
            "chat": {
                "id": 42,
                "type": "private",
                "first_name": "Ada",
                "username": "ada_l"
            },
            "from": {
                "id": 555,
                "is_bot": true,
                "first_name": "Plotva",
                "username": "plotva_bot"
            },
            "photo": [
                {
                    "file_id": "generated-photo-file",
                    "file_unique_id": "generated-photo-unique",
                    "height": 512,
                    "width": 512
                }
            ]
        }))
    }

    fn sent_photo_message() -> Result<carapax::types::Message, serde_json::Error> {
        serde_json::from_value(json!({
            "message_id": 500,
            "date": 1_710_000_100,
            "chat": {
                "id": -100,
                "type": "supergroup",
                "title": "Group",
                "is_forum": true
            },
            "from": {
                "id": 555,
                "is_bot": true,
                "first_name": "Plotva",
                "username": "plotva_bot"
            },
            "message_thread_id": 9,
            "photo": [
                {
                    "file_id": "generated-photo-file",
                    "file_unique_id": "generated-photo-unique",
                    "height": 512,
                    "width": 512
                }
            ]
        }))
    }

    fn photo_caption_update(caption: &str) -> Result<TelegramUpdate, serde_json::Error> {
        photo_caption_update_at(caption, 1_710_000_000)
    }

    fn photo_caption_update_at(
        caption: &str,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 12346,
            "message": {
                "message_id": 77,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "caption": caption,
                "photo": [
                    {
                        "file_id": "photo-file-small",
                        "file_unique_id": "photo-small",
                        "height": 64,
                        "width": 64
                    },
                    {
                        "file_id": "photo-file",
                        "file_unique_id": "photo-1",
                        "height": 512,
                        "width": 512
                    }
                ]
            }
        }))
    }

    fn photo_caption_media_group_update_at(
        update_id: i64,
        message_id: i64,
        caption: &str,
        media_group_id: &str,
        file_id: &str,
        file_unique_id: &str,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": date,
                "media_group_id": media_group_id,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "caption": caption,
                "photo": [
                    {
                        "file_id": "photo-file-small",
                        "file_unique_id": "photo-small",
                        "height": 64,
                        "width": 64
                    },
                    {
                        "file_id": file_id,
                        "file_unique_id": file_unique_id,
                        "height": 512,
                        "width": 512
                    }
                ]
            }
        }))
    }

    fn photo_media_group_update_at(
        update_id: i64,
        message_id: i64,
        media_group_id: &str,
        file_id: &str,
        file_unique_id: &str,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": date,
                "media_group_id": media_group_id,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "photo": [
                    {
                        "file_id": "photo-file-small",
                        "file_unique_id": "photo-small",
                        "height": 64,
                        "width": 64
                    },
                    {
                        "file_id": file_id,
                        "file_unique_id": file_unique_id,
                        "height": 512,
                        "width": 512
                    }
                ]
            }
        }))
    }

    fn reply_photo_text_update(
        text: &str,
        reply_caption: &str,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 12347,
            "message": {
                "message_id": 79,
                "date": 1_710_000_000,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text,
                "reply_to_message": {
                    "message_id": 70,
                    "date": 1_709_999_900,
                    "chat": {
                        "id": 42,
                        "type": "private",
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "from": {
                        "id": 99,
                        "is_bot": false,
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "caption": reply_caption,
                    "photo": [
                        {
                            "file_id": "reply-photo-file-small",
                            "file_unique_id": "reply-photo-small",
                            "height": 64,
                            "width": 64
                        },
                        {
                            "file_id": "reply-photo-file",
                            "file_unique_id": "reply-photo-1",
                            "height": 512,
                            "width": 512
                        }
                    ]
                }
            }
        }))
    }

    fn reply_audio_text_update(text: &str) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 12349,
            "message": {
                "message_id": 80,
                "date": 1_710_000_000,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text,
                "reply_to_message": {
                    "message_id": 71,
                    "date": 1_709_999_900,
                    "chat": {
                        "id": 42,
                        "type": "private",
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "from": {
                        "id": 99,
                        "is_bot": false,
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "audio": {
                        "file_id": "audio-file",
                        "file_unique_id": "audio-unique",
                        "duration": 120,
                        "performer": "Artist",
                        "title": "Title",
                        "file_name": "song.mp3",
                        "mime_type": "audio/mpeg"
                    }
                }
            }
        }))
    }

    fn reply_video_text_update(text: &str) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 12351,
            "message": {
                "message_id": 81,
                "date": 1_710_000_000,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text,
                "reply_to_message": {
                    "message_id": 72,
                    "date": 1_709_999_900,
                    "chat": {
                        "id": 42,
                        "type": "private",
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "from": {
                        "id": 99,
                        "is_bot": false,
                        "first_name": "Ada",
                        "username": "ada_l"
                    },
                    "video": {
                        "file_id": "video-file",
                        "file_unique_id": "video-unique",
                        "width": 640,
                        "height": 480,
                        "duration": 12,
                        "file_name": "clip.mp4"
                    }
                }
            }
        }))
    }

    fn group_message_update(text: &str) -> Result<TelegramUpdate, serde_json::Error> {
        group_message_update_at(text, 1_710_000_000)
    }

    fn group_message_update_at(text: &str, date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 22345,
            "message": {
                "message_id": 78,
                "date": date,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "Group"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text
            }
        }))
    }

    fn group_bot_message_update(text: &str) -> Result<TelegramUpdate, serde_json::Error> {
        group_bot_message_update_at(text, 1_710_000_000)
    }

    fn group_bot_message_update_at(
        text: &str,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 22359,
            "message": {
                "message_id": 79,
                "date": date,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "Group"
                },
                "from": {
                    "id": 777,
                    "is_bot": true,
                    "first_name": "HelperBot",
                    "username": "helper_bot"
                },
                "text": text
            }
        }))
    }

    fn group_bot_reply_to_plotva_update_at(
        update_id: i64,
        text: &str,
        message_id: i64,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": date,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "Group"
                },
                "from": {
                    "id": 777,
                    "is_bot": true,
                    "first_name": "HelperBot",
                    "username": "helper_bot"
                },
                "text": text,
                "reply_to_message": {
                    "message_id": 99,
                    "date": date - 1,
                    "chat": {
                        "id": -100,
                        "type": "supergroup",
                        "title": "Group"
                    },
                    "from": {
                        "id": 555,
                        "is_bot": true,
                        "first_name": "Plotva",
                        "username": "plotva_bot"
                    },
                    "text": "old answer"
                }
            }
        }))
    }

    fn group_forum_topic_root_reply_to_plotva_update(
        text: &str,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 22362,
            "message": {
                "message_id": 100,
                "message_thread_id": 99,
                "date": 1_710_000_000,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "Forum",
                    "is_forum": true
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "text": text,
                "reply_to_message": {
                    "message_id": 99,
                    "date": 1_709_999_999,
                    "chat": {
                        "id": -100,
                        "type": "supergroup",
                        "title": "Forum",
                        "is_forum": true
                    },
                    "from": {
                        "id": 555,
                        "is_bot": true,
                        "first_name": "Plotva",
                        "username": "plotva_bot"
                    },
                    "text": "topic starter"
                }
            }
        }))
    }

    fn group_captioned_video_update_at(
        update_id: i64,
        message_id: i64,
        date: i64,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": date,
                "chat": {
                    "id": -100,
                    "type": "supergroup",
                    "title": "Group"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "caption": "смотри что тут",
                "video": {
                    "file_id": "captioned-video-file",
                    "file_unique_id": "captioned-video-1",
                    "duration": 7,
                    "width": 640,
                    "height": 360,
                    "file_name": "clip.mp4"
                }
            }
        }))
    }

    fn group_service_payload_update_at(
        update_id: i64,
        message_id: i64,
        date: i64,
        service: Value,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        let mut message = serde_json::Map::from_iter([
            ("message_id".to_owned(), json!(message_id)),
            ("date".to_owned(), json!(date)),
            (
                "chat".to_owned(),
                json!({
                    "id": -100,
                    "type": "supergroup",
                    "title": "Group"
                }),
            ),
            (
                "from".to_owned(),
                json!({
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                }),
            ),
        ]);
        let (key, value) = service
            .as_object()
            .and_then(|object| object.iter().next())
            .map(|(key, value)| (key.to_owned(), value.clone()))
            .expect("service-message fixture");
        message.insert(key, value);
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": Value::Object(message),
        }))
    }

    fn private_captionless_photo_update() -> Result<TelegramUpdate, serde_json::Error> {
        private_captionless_photo_update_at(1_710_000_000)
    }

    fn group_captionless_photo_update() -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32370,
            "message": {
                "message_id": 110,
                "date": 1_710_000_000,
                "chat": {
                    "id": -10042,
                    "type": "supergroup",
                    "title": "Group"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "photo": [{
                    "file_id": "group-captionless-photo-file",
                    "file_unique_id": "group-captionless-photo-u",
                    "height": 512,
                    "width": 512
                }]
            }
        }))
    }

    fn private_captionless_photo_update_at(date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32345,
            "message": {
                "message_id": 79,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "photo": [
                    {
                        "file_id": "captionless-photo-small",
                        "file_unique_id": "captionless-photo-small",
                        "width": 90,
                        "height": 90
                    },
                    {
                        "file_id": "captionless-photo-file",
                        "file_unique_id": "captionless-photo-1",
                        "width": 1280,
                        "height": 720,
                        "file_size": 1234
                    }
                ]
            }
        }))
    }

    fn private_captionless_voice_update_at(date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32355,
            "message": {
                "message_id": 89,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "voice": {
                    "file_id": "captionless-voice-file",
                    "file_unique_id": "captionless-voice-1",
                    "duration": 7,
                    "file_size": 456
                }
            }
        }))
    }

    fn private_location_update_at(date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32356,
            "message": {
                "message_id": 90,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "location": {
                    "latitude": 52.2297,
                    "longitude": 21.0122
                }
            }
        }))
    }

    fn private_venue_update_at(date: i64) -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32357,
            "message": {
                "message_id": 91,
                "date": date,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "venue": {
                    "location": {
                        "latitude": 52.2297,
                        "longitude": 21.0122
                    },
                    "title": "Cafe",
                    "address": "Main 1"
                }
            }
        }))
    }

    fn private_contact_phone_update() -> Result<TelegramUpdate, serde_json::Error> {
        serde_json::from_value(json!({
            "update_id": 32346,
            "message": {
                "message_id": 80,
                "date": 1_710_000_000,
                "chat": {
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "from": {
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                },
                "contact": {
                    "phone_number": "+123",
                    "first_name": "",
                    "last_name": ""
                }
            }
        }))
    }

    fn private_media_fallback_update(
        update_id: i64,
        message_id: i64,
        media: Value,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        private_media_payload_update_at(update_id, message_id, 1_710_000_000, media)
    }

    fn private_media_payload_update_at(
        update_id: i64,
        message_id: i64,
        date: i64,
        media: Value,
    ) -> Result<TelegramUpdate, serde_json::Error> {
        let mut message = serde_json::Map::from_iter([
            ("message_id".to_owned(), json!(message_id)),
            ("date".to_owned(), json!(date)),
            (
                "chat".to_owned(),
                json!({
                    "id": 42,
                    "type": "private",
                    "first_name": "Ada",
                    "username": "ada_l"
                }),
            ),
            (
                "from".to_owned(),
                json!({
                    "id": 99,
                    "is_bot": false,
                    "first_name": "Ada",
                    "username": "ada_l"
                }),
            ),
        ]);
        let (key, value) = media
            .as_object()
            .and_then(|object| object.iter().next())
            .map(|(key, value)| (key.to_owned(), value.clone()))
            .expect("media fallback fixture");
        message.insert(key, value);
        serde_json::from_value(json!({
            "update_id": update_id,
            "message": Value::Object(message),
        }))
    }

    fn media_audio_title_json() -> Value {
        json!({
            "audio": {
                "file_id": "audio-file",
                "file_unique_id": "audio-unique",
                "duration": 120,
                "performer": "Artist",
                "title": "Title",
                "file_name": "song.mp3",
                "mime_type": "audio/mpeg"
            }
        })
    }

    fn media_audio_file_json() -> Value {
        json!({
            "audio": {
                "file_id": "audio-file",
                "file_unique_id": "audio-unique",
                "duration": 120,
                "file_name": "song.mp3",
                "mime_type": "audio/mpeg"
            }
        })
    }

    fn media_audio_empty_json() -> Value {
        json!({
            "audio": {
                "file_id": "captionless-audio-file",
                "file_unique_id": "captionless-audio-1",
                "duration": 120,
                "mime_type": "audio/mpeg"
            }
        })
    }

    fn media_animation_json() -> Value {
        json!({
            "animation": {
                "file_id": "captionless-animation-file",
                "file_unique_id": "captionless-animation-1",
                "width": 320,
                "height": 240,
                "duration": 3
            }
        })
    }

    fn media_premium_animation_json() -> Value {
        json!({
            "premium_animation": {
                "file_id": "captionless-premium-animation-file",
                "file_unique_id": "captionless-premium-animation-1",
                "width": 320,
                "height": 240,
                "duration": 3
            }
        })
    }

    fn media_video_json() -> Value {
        json!({
            "video": {
                "file_id": "video-file",
                "file_unique_id": "video-unique",
                "duration": 7,
                "width": 640,
                "height": 360,
                "file_name": "clip.mp4"
            }
        })
    }

    fn media_video_empty_json() -> Value {
        json!({
            "video": {
                "file_id": "captionless-video-file",
                "file_unique_id": "captionless-video-1",
                "duration": 7,
                "width": 640,
                "height": 360
            }
        })
    }

    fn media_video_note_json() -> Value {
        json!({
            "video_note": {
                "file_id": "captionless-video-note-file",
                "file_unique_id": "captionless-video-note-1",
                "length": 240,
                "duration": 3
            }
        })
    }

    fn media_document_json() -> Value {
        json!({
            "document": {
                "file_id": "document-file",
                "file_unique_id": "document-unique",
                "file_name": "doc.pdf"
            }
        })
    }

    fn media_document_without_file_name_json() -> Value {
        json!({
            "document": {
                "file_id": "captionless-document-file",
                "file_unique_id": "captionless-document-1"
            }
        })
    }

    fn media_sticker_json() -> Value {
        json!({
            "sticker": {
                "file_id": "sticker-file",
                "file_unique_id": "sticker-unique",
                "type": "regular",
                "width": 512,
                "height": 512,
                "is_animated": false,
                "is_video": false,
                "emoji": "🙂"
            }
        })
    }

    fn media_sticker_empty_emoji_json() -> Value {
        json!({
            "sticker": {
                "file_id": "captionless-sticker-file",
                "file_unique_id": "captionless-sticker-1",
                "type": "regular",
                "width": 512,
                "height": 512,
                "is_animated": false,
                "is_video": false
            }
        })
    }

    fn media_dice_json() -> Value {
        json!({
            "dice": {
                "emoji": "🎲",
                "value": 4
            }
        })
    }

    fn media_paid_media_json() -> Value {
        json!({
            "paid_media": {
                "star_count": 5,
                "paid_media": [
                    {
                        "type": "preview",
                        "width": 640,
                        "height": 480,
                        "duration": 3
                    }
                ]
            }
        })
    }

    fn media_story_json() -> Value {
        json!({
            "story": {
                "chat": {
                    "id": -100777,
                    "type": "channel",
                    "title": "Story Source"
                },
                "id": 8
            }
        })
    }

    fn media_checklist_json() -> Value {
        json!({
            "checklist": {
                "title": "Groceries",
                "tasks": [
                    {
                        "id": 1,
                        "text": "Milk"
                    }
                ]
            }
        })
    }

    fn media_contact_name_json() -> Value {
        json!({
            "contact": {
                "phone_number": "+123",
                "first_name": "Ada",
                "last_name": "Lovelace"
            }
        })
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
