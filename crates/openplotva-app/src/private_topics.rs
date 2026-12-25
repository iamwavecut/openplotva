//! Topics in private chats: `/topic`, `/topics`, renaming, deletion and automatic names.
//!
//! The bot setting `allows_users_to_create_topics` is off: with it on, Telegram clients
//! start a new topic for every message written outside one. Users then cannot create,
//! rename or delete topics themselves, so the bot does it for them.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use carapax::types::{
    CallbackQuery as TelegramCallbackQuery, Chat as TelegramChat, CreateForumTopic,
    DeleteForumTopic, EditForumTopic, ForceReply, MaybeInaccessibleMessage,
    Message as TelegramMessage, ReplyTo, TextEntity, Update as TelegramUpdate, UpdateType,
};
use openplotva_config::AppConfig;
use openplotva_llm::aifarm::{
    AifarmStructuredJsonGenerator, AifarmStructuredJsonMessage, AifarmStructuredJsonRequest,
};
use openplotva_storage::{
    PostgresHistoryStore,
    private_topics::{PostgresPrivateTopicStore, PrivateTopic},
};
use openplotva_telegram::{
    CallbackActionParse, CallbackAnswerRequest, ChatRef, EditTextMessageRequest,
    InlineKeyboardButton, InlineKeyboardMarkup, ReplyMarkup, ReplyMessageRef,
    TELEGRAM_PARSE_MODE_HTML, TelegramClient, TelegramOutboundExecuteError, TelegramOutboundMethod,
    TextMessageRequest, build_callback_answer_method, build_edit_text_message_method,
    build_inline_keyboard_button_data, build_inline_keyboard_button_url, build_text_message_method,
    escape_telegram_html_text, parse_callback_action,
};
use openplotva_updates::parse_leading_bot_command;
use serde::Deserialize;
use serde_json::json;
use thiserror::Error;

use crate::{
    media::aifarm_structured_json_config_for_attempt,
    notice_rewrite::NOTICE_REWRITE_WORKFLOW,
    routed_attempts::{RoutedAttemptWalker, RoutedRequestContext},
    updates::UpdateHandler,
};

const CREATE_COMMAND: &str = "topic";
const LIST_COMMAND: &str = "topics";
/// The list keyboard has to show every topic, and Telegram allows 100 buttons in one.
const MAX_TOPICS: usize = 20;
const MAX_NAME_CHARS: usize = 128;
const MAX_AUTO_NAME_CHARS: usize = 40;
const MAX_NAMING_TEXT_CHARS: usize = 500;
const NAMING_BUDGET: Duration = Duration::from_secs(10);
const NAMING_PROMPT: &str = "chat/topic_title";

const ACTION_LIST: &str = "tp_l";
const ACTION_CARD: &str = "tp_c";
const ACTION_RENAME: &str = "tp_n";
const ACTION_DELETE: &str = "tp_d";
const ACTION_DELETE_CONFIRM: &str = "tp_x";

const UNNAMED_TOPIC: &str = "Новый топик";
const RENAME_PROMPT_PREFIX: &str = "Как теперь назвать топик";
const NO_TOPICS_TEXT: &str = "Топиков пока нет. Создай первый: /topic и название, например «/topic Ремонт». У каждого топика своя история разговора.";
const TOPIC_GONE_TEXT: &str = "Такого топика уже нет.";
const TRY_LATER_TEXT: &str = "Не получилось, попробуй чуть позже.";

type TopicFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, TopicError>> + Send + 'a>>;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum TopicError {
    #[error("the topic no longer exists")]
    Missing,
    #[error("{0}")]
    Failed(String),
}

/// Telegram calls this module makes.
pub trait PrivateTopicApi: Send + Sync {
    fn create_topic<'a>(&'a self, chat_id: i64, name: &'a str) -> TopicFuture<'a, i32>;
    fn rename_topic<'a>(
        &'a self,
        chat_id: i64,
        thread_id: i32,
        name: &'a str,
    ) -> TopicFuture<'a, ()>;
    fn delete_topic(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()>;
    fn send(&self, method: TelegramOutboundMethod) -> TopicFuture<'_, ()>;
}

/// Registry of topics: Bot API has no method that lists them.
pub trait PrivateTopicStore: Send + Sync {
    fn list(&self, chat_id: i64) -> TopicFuture<'_, Vec<PrivateTopic>>;
    fn insert<'a>(
        &'a self,
        chat_id: i64,
        topic: &'a PrivateTopic,
        name_pending: bool,
    ) -> TopicFuture<'a, ()>;
    fn rename<'a>(&'a self, chat_id: i64, thread_id: i32, name: &'a str) -> TopicFuture<'a, ()>;
    fn mark_deleted(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()>;
    fn claim_naming(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, bool>;
    /// Take a service message out of the dialog history.
    fn forget_message(&self, chat_id: i64, message_id: i64) -> TopicFuture<'_, ()>;
}

/// Suggests a topic name from its first message.
pub trait TopicNamer: Send + Sync {
    fn suggest<'a>(&'a self, chat_id: i64, text: &'a str) -> TopicFuture<'a, String>;
}

fn telegram_topic_error(error: carapax::api::ExecuteError) -> TopicError {
    let error = TelegramOutboundExecuteError::Telegram(error);
    if error.is_topic_missing() {
        TopicError::Missing
    } else {
        TopicError::Failed(error.diagnostic_message())
    }
}

impl PrivateTopicApi for TelegramClient {
    fn create_topic<'a>(&'a self, chat_id: i64, name: &'a str) -> TopicFuture<'a, i32> {
        Box::pin(async move {
            let topic = self
                .execute(CreateForumTopic::new(chat_id, name))
                .await
                .map_err(telegram_topic_error)?;
            i32::try_from(topic.message_thread_id).map_err(|_| {
                TopicError::Failed(format!(
                    "topic id {} is out of range",
                    topic.message_thread_id
                ))
            })
        })
    }

    fn rename_topic<'a>(
        &'a self,
        chat_id: i64,
        thread_id: i32,
        name: &'a str,
    ) -> TopicFuture<'a, ()> {
        Box::pin(async move {
            let method = EditForumTopic::new(chat_id, thread_id.into()).with_name(name);
            match self.execute(method).await {
                Ok(_) => Ok(()),
                Err(error) if error.to_string().contains("TOPIC_NOT_MODIFIED") => Ok(()),
                Err(error) => Err(telegram_topic_error(error)),
            }
        })
    }

    fn delete_topic(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()> {
        Box::pin(async move {
            self.execute(DeleteForumTopic::new(chat_id, thread_id.into()))
                .await
                .map(|_| ())
                .map_err(telegram_topic_error)
        })
    }

    fn send(&self, method: TelegramOutboundMethod) -> TopicFuture<'_, ()> {
        Box::pin(async move {
            method
                .execute_with(self)
                .await
                .map(|_| ())
                .map_err(telegram_topic_error)
        })
    }
}

fn storage_topic_error(error: openplotva_storage::StorageError) -> TopicError {
    TopicError::Failed(error.to_string())
}

/// The topic registry together with the dialog history.
pub struct PostgresTopicRecords {
    registry: PostgresPrivateTopicStore,
    history: PostgresHistoryStore,
}

impl PostgresTopicRecords {
    #[must_use]
    pub fn new(registry: PostgresPrivateTopicStore, history: PostgresHistoryStore) -> Self {
        Self { registry, history }
    }
}

impl PrivateTopicStore for PostgresTopicRecords {
    fn list(&self, chat_id: i64) -> TopicFuture<'_, Vec<PrivateTopic>> {
        Box::pin(async move {
            self.registry
                .list(chat_id)
                .await
                .map_err(storage_topic_error)
        })
    }

    fn insert<'a>(
        &'a self,
        chat_id: i64,
        topic: &'a PrivateTopic,
        name_pending: bool,
    ) -> TopicFuture<'a, ()> {
        Box::pin(async move {
            self.registry
                .insert(chat_id, topic, name_pending)
                .await
                .map_err(storage_topic_error)
        })
    }

    fn rename<'a>(&'a self, chat_id: i64, thread_id: i32, name: &'a str) -> TopicFuture<'a, ()> {
        Box::pin(async move {
            self.registry
                .rename(chat_id, thread_id, name)
                .await
                .map_err(storage_topic_error)
        })
    }

    fn mark_deleted(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()> {
        Box::pin(async move {
            self.registry
                .mark_deleted(chat_id, thread_id)
                .await
                .map_err(storage_topic_error)
        })
    }

    fn claim_naming(&self, chat_id: i64, thread_id: i32) -> TopicFuture<'_, bool> {
        Box::pin(async move {
            self.registry
                .claim_naming(chat_id, thread_id)
                .await
                .map_err(storage_topic_error)
        })
    }

    fn forget_message(&self, chat_id: i64, message_id: i64) -> TopicFuture<'_, ()> {
        Box::pin(async move {
            let message_id =
                i32::try_from(message_id).map_err(|error| TopicError::Failed(error.to_string()))?;
            self.history
                .delete_message_entries(chat_id, message_id)
                .await
                .map(|_| ())
                .map_err(storage_topic_error)
        })
    }
}

/// One request over the `notice_rewrite` route: another short text the user reads.
pub struct RoutedTopicNamer {
    walker: RoutedAttemptWalker,
    config: Arc<AppConfig>,
}

impl RoutedTopicNamer {
    #[must_use]
    pub fn new(walker: RoutedAttemptWalker, config: &AppConfig) -> Self {
        Self {
            walker,
            config: Arc::new(config.clone()),
        }
    }
}

impl TopicNamer for RoutedTopicNamer {
    fn suggest<'a>(&'a self, chat_id: i64, text: &'a str) -> TopicFuture<'a, String> {
        Box::pin(async move {
            let system = openplotva_prompts::render(NAMING_PROMPT, &json!({}))
                .map_err(|error| TopicError::Failed(error.to_string()))?;
            let message = text
                .chars()
                .filter(|ch| !matches!(ch, '<' | '>'))
                .take(MAX_NAMING_TEXT_CHARS)
                .collect::<String>();
            let request = AifarmStructuredJsonRequest {
                name: "topic_title".to_owned(),
                messages: vec![
                    AifarmStructuredJsonMessage {
                        role: "system".to_owned(),
                        content: system,
                    },
                    AifarmStructuredJsonMessage {
                        role: "user".to_owned(),
                        content: format!("<message>{message}</message>"),
                    },
                ],
                schema: json!({
                    "type": "object",
                    "properties": { "title": { "type": "string" } },
                    "required": ["title"],
                    "additionalProperties": false,
                }),
                max_tokens: 64,
                temperature: 0.3,
                ..AifarmStructuredJsonRequest::default()
            };
            let run = self.walker.run(
                RoutedRequestContext {
                    workflow_key: NOTICE_REWRITE_WORKFLOW.to_owned(),
                    chat_id: Some(chat_id),
                    deadline: Some(Instant::now() + NAMING_BUDGET),
                    ..RoutedRequestContext::default()
                },
                |attempt| {
                    let request = request.clone();
                    async move {
                        let config =
                            aifarm_structured_json_config_for_attempt(&self.config, &attempt)
                                .map_err(|_| None)?;
                        AifarmStructuredJsonGenerator::new(config)
                            .generate_json(request, &mut |_| {})
                            .await
                            .map_err(|error| openplotva_llm::retry::retryable_reason(&error))
                    }
                },
                |reason| *reason,
            );
            let content = tokio::time::timeout(NAMING_BUDGET, run)
                .await
                .map_err(|_| TopicError::Failed("topic naming timed out".to_owned()))?
                .map_err(|_| TopicError::Failed("topic naming request failed".to_owned()))?;
            decode_title(&content)
        })
    }
}

fn decode_title(content: &str) -> Result<String, TopicError> {
    #[derive(Deserialize)]
    struct Title {
        title: String,
    }
    serde_json::from_str::<Title>(content.trim())
        .map(|value| value.title)
        .map_err(|error| TopicError::Failed(format!("topic naming response: {error}")))
}

/// Everything the bot does with private topics, apart from the dialog itself.
pub struct PrivateTopics {
    api: Arc<dyn PrivateTopicApi>,
    store: Arc<dyn PrivateTopicStore>,
    namer: Arc<dyn TopicNamer>,
    bot_username: String,
}

/// Routes topic commands, buttons and rename replies; delegates every other update.
#[derive(Clone)]
pub struct PrivateTopicsUpdateHandler<Next> {
    topics: Arc<PrivateTopics>,
    next: Arc<Next>,
}

impl<Next> PrivateTopicsUpdateHandler<Next> {
    pub fn new(topics: Arc<PrivateTopics>, next: Arc<Next>) -> Self {
        Self { topics, next }
    }
}

impl<Next> UpdateHandler for PrivateTopicsUpdateHandler<Next>
where
    Next: UpdateHandler + Send + Sync,
{
    type Error = Next::Error;

    async fn handle_update(&self, update: TelegramUpdate) -> Result<(), Self::Error> {
        if self.topics.handle(&update).await {
            return Ok(());
        }
        if let Some(source) = naming_source(&update) {
            let topics = Arc::clone(&self.topics);
            // The dialog must not wait for a name; the task ends within NAMING_BUDGET.
            tokio::spawn(async move { topics.name_unnamed(source).await });
        }
        self.next.handle_update(update).await
    }
}

/// The first text in a topic, which may give the topic its name.
#[derive(Clone, Debug, Eq, PartialEq)]
struct NamingSource {
    chat_id: i64,
    thread_id: i32,
    text: String,
}

fn naming_source(update: &TelegramUpdate) -> Option<NamingSource> {
    let UpdateType::Message(message) = &update.update_type else {
        return None;
    };
    let thread_id = private_thread_id(message)?;
    let text = match parse_leading_bot_command(message) {
        Some(command) => command.arguments,
        None => message.get_text().map(|text| text.data.as_str())?,
    };
    let text = text.trim();
    (!text.is_empty()).then(|| NamingSource {
        chat_id: message.chat.get_id().into(),
        thread_id,
        text: text.to_owned(),
    })
}

fn private_thread_id(message: &TelegramMessage) -> Option<i32> {
    if !matches!(message.chat, TelegramChat::Private(_)) {
        return None;
    }
    message
        .message_thread_id
        .and_then(|thread_id| i32::try_from(thread_id).ok())
        .filter(|thread_id| *thread_id != 0)
}

impl PrivateTopics {
    pub fn new(
        api: Arc<dyn PrivateTopicApi>,
        store: Arc<dyn PrivateTopicStore>,
        namer: Arc<dyn TopicNamer>,
        bot_username: impl Into<String>,
    ) -> Self {
        Self {
            api,
            store,
            namer,
            bot_username: bot_username.into(),
        }
    }

    /// Handle one update; `false` means that it is not about topics.
    async fn handle(&self, update: &TelegramUpdate) -> bool {
        match &update.update_type {
            UpdateType::Message(message) if matches!(message.chat, TelegramChat::Private(_)) => {
                if let Some(command) = parse_leading_bot_command(message) {
                    let for_us = command
                        .target
                        .is_none_or(|target| target.eq_ignore_ascii_case(&self.bot_username));
                    match command.command {
                        CREATE_COMMAND if for_us => self.create(message, command.arguments).await,
                        LIST_COMMAND if for_us => self.send_list(message).await,
                        _ => return false,
                    }
                } else if let Some(thread_id) = self.rename_target(message) {
                    self.rename(message, thread_id).await;
                } else {
                    return false;
                }
                // The bot's side of this exchange is not in the history, so the dialog would
                // read a lone name as something the user said.
                let chat_id = i64::from(message.chat.get_id());
                if let Err(error) = self.store.forget_message(chat_id, message.id).await {
                    tracing::warn!(%error, chat_id, "failed to drop a topic command from history");
                }
                true
            }
            UpdateType::CallbackQuery(query) => self.handle_button(query).await,
            _ => false,
        }
    }

    async fn create(&self, message: &TelegramMessage, raw_name: &str) {
        let chat_id = i64::from(message.chat.get_id());
        let topics = match self.store.list(chat_id).await {
            Ok(topics) => topics,
            Err(error) => {
                tracing::warn!(%error, chat_id, "failed to list private topics");
                return self.reply(message, TRY_LATER_TEXT, None).await;
            }
        };
        if topics.len() >= MAX_TOPICS {
            let text = format!(
                "У тебя уже {} топиков, больше нельзя. Удали лишние через /topics.",
                topics.len()
            );
            return self.reply(message, &text, None).await;
        }

        let chosen = clean_name(raw_name, MAX_NAME_CHARS);
        let name_pending = chosen.is_none();
        let name = chosen.unwrap_or_else(|| UNNAMED_TOPIC.to_owned());
        let thread_id = match self.api.create_topic(chat_id, &name).await {
            Ok(thread_id) => thread_id,
            Err(error) => {
                tracing::warn!(%error, chat_id, "failed to create a private topic");
                return self.reply(message, TRY_LATER_TEXT, None).await;
            }
        };
        let topic = PrivateTopic { thread_id, name };
        if let Err(error) = self.store.insert(chat_id, &topic, name_pending).await {
            tracing::warn!(%error, chat_id, thread_id, "failed to register a private topic");
            // Without a registry row the user could never rename or delete it.
            if let Err(error) = self.api.delete_topic(chat_id, thread_id).await {
                tracing::warn!(%error, chat_id, thread_id, "failed to remove an unregistered topic");
            }
            return self.reply(message, TRY_LATER_TEXT, None).await;
        }

        let greeting = if name_pending {
            "Новый топик готов. Напиши первое сообщение, и я придумаю ему название. Разговор здесь идёт отдельно от остального чата.".to_owned()
        } else {
            format!(
                "Топик «{}» готов. Разговор здесь идёт отдельно от остального чата.",
                escape_telegram_html_text(&topic.name)
            )
        };
        self.send_text(chat_id, Some(thread_id), None, &greeting, None)
            .await;
        let open = InlineKeyboardMarkup::from(vec![vec![build_inline_keyboard_button_url(
            "Открыть",
            self.topic_url(thread_id),
        )]]);
        let text = format!("Топик {} создан.", self.topic_link(&topic));
        self.reply(message, &text, Some(open.into())).await;
    }

    async fn send_list(&self, message: &TelegramMessage) {
        let chat_id = i64::from(message.chat.get_id());
        match self.store.list(chat_id).await {
            Ok(topics) => {
                let (text, keyboard) = self.list_view(&topics);
                self.reply(message, &text, keyboard.map(ReplyMarkup::from))
                    .await;
            }
            Err(error) => {
                tracing::warn!(%error, chat_id, "failed to list private topics");
                self.reply(message, TRY_LATER_TEXT, None).await;
            }
        }
    }

    /// The topic a rename answer is about. The prompt itself carries it as a link, so
    /// an answer still works after a restart.
    fn rename_target(&self, message: &TelegramMessage) -> Option<i32> {
        let Some(ReplyTo::Message(prompt)) = message.reply_to.as_ref() else {
            return None;
        };
        let from_us = prompt.sender.get_user().is_some_and(|user| {
            user.is_bot
                && user
                    .username
                    .as_ref()
                    .is_some_and(|username| *username == *self.bot_username)
        });
        let text = prompt.get_text()?;
        if !from_us || !text.data.starts_with(RENAME_PROMPT_PREFIX) {
            return None;
        }
        text.entities
            .as_ref()?
            .into_iter()
            .find_map(|entity| match entity {
                TextEntity::TextLink { url, .. } => url.trim_end_matches('/').rsplit('/').next(),
                _ => None,
            })?
            .parse()
            .ok()
    }

    async fn rename(&self, message: &TelegramMessage, thread_id: i32) {
        let chat_id = i64::from(message.chat.get_id());
        let raw = message
            .get_text()
            .map(|text| text.data.as_str())
            .unwrap_or_default();
        let Some(name) = clean_name(raw, MAX_NAME_CHARS) else {
            return self
                .reply(message, "Название нужно прислать текстом.", None)
                .await;
        };
        let text = match self.apply_name(chat_id, thread_id, &name).await {
            Ok(()) => format!(
                "Готово, теперь это топик «{}».",
                escape_telegram_html_text(&name)
            ),
            Err(TopicError::Missing) => TOPIC_GONE_TEXT.to_owned(),
            Err(error) => {
                tracing::warn!(%error, chat_id, thread_id, "failed to rename a private topic");
                TRY_LATER_TEXT.to_owned()
            }
        };
        self.reply(message, &text, None).await;
    }

    async fn apply_name(&self, chat_id: i64, thread_id: i32, name: &str) -> Result<(), TopicError> {
        match self.api.rename_topic(chat_id, thread_id, name).await {
            Ok(()) => self.store.rename(chat_id, thread_id, name).await,
            Err(TopicError::Missing) => {
                self.store.mark_deleted(chat_id, thread_id).await?;
                Err(TopicError::Missing)
            }
            Err(error) => Err(error),
        }
    }

    async fn name_unnamed(&self, source: NamingSource) {
        let NamingSource {
            chat_id,
            thread_id,
            text,
        } = source;
        match self.store.claim_naming(chat_id, thread_id).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                tracing::warn!(%error, chat_id, thread_id, "failed to check a topic name");
                return;
            }
        }
        let suggested = match self.namer.suggest(chat_id, &text).await {
            Ok(title) => clean_name(
                title.trim_matches(['"', '«', '»', '.', ' ']),
                MAX_AUTO_NAME_CHARS,
            ),
            Err(error) => {
                tracing::info!(%error, chat_id, thread_id, "naming a topic after its first words");
                None
            }
        };
        let Some(name) = suggested.or_else(|| clean_name(&text, MAX_AUTO_NAME_CHARS)) else {
            return;
        };
        // The user may have renamed or deleted the topic while the name was being written.
        let still_unnamed = self.store.list(chat_id).await.is_ok_and(|topics| {
            topics
                .iter()
                .any(|topic| topic.thread_id == thread_id && topic.name == UNNAMED_TOPIC)
        });
        if !still_unnamed {
            return;
        }
        if let Err(error) = self.apply_name(chat_id, thread_id, &name).await {
            tracing::warn!(%error, chat_id, thread_id, "failed to name a private topic");
            if error != TopicError::Missing {
                let unnamed = PrivateTopic {
                    thread_id,
                    name: UNNAMED_TOPIC.to_owned(),
                };
                // The next message gets another try.
                if let Err(error) = self.store.insert(chat_id, &unnamed, true).await {
                    tracing::warn!(%error, chat_id, thread_id, "failed to keep a topic unnamed");
                }
            }
        }
    }

    async fn handle_button(&self, query: &TelegramCallbackQuery) -> bool {
        let CallbackActionParse::Action { data, action } =
            parse_callback_action(query.data.as_deref().unwrap_or_default())
        else {
            return false;
        };
        if ![
            ACTION_LIST,
            ACTION_CARD,
            ACTION_RENAME,
            ACTION_DELETE,
            ACTION_DELETE_CONFIRM,
        ]
        .contains(&action.as_str())
        {
            return false;
        }
        let user_id = i64::from(query.from.id);
        let Some(control) = control_message(query).filter(|control| control.chat_id == user_id)
        else {
            self.answer(query, "").await;
            return true;
        };
        let chat_id = control.chat_id;
        let topics = match self.store.list(chat_id).await {
            Ok(topics) => topics,
            Err(error) => {
                tracing::warn!(%error, chat_id, "failed to list private topics");
                self.answer(query, TRY_LATER_TEXT).await;
                return true;
            }
        };
        if action == ACTION_LIST {
            let (text, keyboard) = self.list_view(&topics);
            self.edit(control, text, keyboard).await;
            self.answer(query, "").await;
            return true;
        }
        let topic = data
            .get("t")
            .and_then(|raw| raw.parse::<i32>().ok())
            .and_then(|thread_id| topics.iter().find(|topic| topic.thread_id == thread_id));
        let Some(topic) = topic else {
            let (text, keyboard) = self.list_view(&topics);
            self.edit(control, text, keyboard).await;
            self.answer(query, TOPIC_GONE_TEXT).await;
            return true;
        };
        let answer = match action.as_str() {
            ACTION_RENAME => {
                self.ask_name(control, topic).await;
                ""
            }
            ACTION_DELETE => {
                let text = format!(
                    "Удалить топик {}? Вместе с ним навсегда исчезнут все его сообщения.",
                    self.topic_link(topic)
                );
                let keyboard = InlineKeyboardMarkup::from(vec![vec![
                    action_button("🗑 Удалить", ACTION_DELETE_CONFIRM, topic.thread_id),
                    action_button("Отмена", ACTION_CARD, topic.thread_id),
                ]]);
                self.edit(control, text, Some(keyboard)).await;
                ""
            }
            ACTION_DELETE_CONFIRM => self.delete(control, topic, &topics).await,
            _ => {
                let (text, keyboard) = self.card_view(topic);
                self.edit(control, text, Some(keyboard)).await;
                ""
            }
        };
        self.answer(query, answer).await;
        true
    }

    async fn delete(
        &self,
        control: ControlMessage,
        topic: &PrivateTopic,
        topics: &[PrivateTopic],
    ) -> &'static str {
        let (chat_id, thread_id) = (control.chat_id, topic.thread_id);
        let answer = match self.api.delete_topic(chat_id, thread_id).await {
            Ok(()) => "Топик удалён",
            Err(TopicError::Missing) => TOPIC_GONE_TEXT,
            Err(error) => {
                tracing::warn!(%error, chat_id, thread_id, "failed to delete a private topic");
                return TRY_LATER_TEXT;
            }
        };
        if let Err(error) = self.store.mark_deleted(chat_id, thread_id).await {
            tracing::warn!(%error, chat_id, thread_id, "failed to unregister a deleted topic");
        }
        // A list opened inside the deleted topic is gone with it.
        if control.thread_id != Some(thread_id) {
            let left = topics
                .iter()
                .filter(|other| other.thread_id != thread_id)
                .cloned()
                .collect::<Vec<_>>();
            let (text, keyboard) = self.list_view(&left);
            self.edit(control, text, keyboard).await;
        }
        answer
    }

    async fn ask_name(&self, control: ControlMessage, topic: &PrivateTopic) {
        let text = format!(
            "{RENAME_PROMPT_PREFIX} {}? Пришли новое название ответом на это сообщение.",
            self.topic_link(topic)
        );
        let markup =
            ReplyMarkup::from(ForceReply::new(true).with_input_field_placeholder("Новое название"));
        self.send_text(
            control.chat_id,
            control.thread_id,
            None,
            &text,
            Some(markup),
        )
        .await;
    }

    fn topic_url(&self, thread_id: i32) -> String {
        format!("https://t.me/{}/{thread_id}", self.bot_username)
    }

    fn topic_link(&self, topic: &PrivateTopic) -> String {
        format!(
            "<a href=\"{}\">{}</a>",
            self.topic_url(topic.thread_id),
            escape_telegram_html_text(&topic.name)
        )
    }

    fn list_view(&self, topics: &[PrivateTopic]) -> (String, Option<InlineKeyboardMarkup>) {
        if topics.is_empty() {
            return (NO_TOPICS_TEXT.to_owned(), None);
        }
        let links = topics
            .iter()
            .map(|topic| format!("• {}", self.topic_link(topic)))
            .collect::<Vec<_>>()
            .join("\n");
        let rows = topics
            .iter()
            .map(|topic| vec![action_button(&topic.name, ACTION_CARD, topic.thread_id)])
            .collect::<Vec<_>>();
        (
            format!("Твои топики:\n{links}\n\nКнопки ниже — переименовать или удалить."),
            Some(rows.into()),
        )
    }

    fn card_view(&self, topic: &PrivateTopic) -> (String, InlineKeyboardMarkup) {
        let rows = vec![
            vec![build_inline_keyboard_button_url(
                "Открыть",
                self.topic_url(topic.thread_id),
            )],
            vec![
                action_button("✏️ Переименовать", ACTION_RENAME, topic.thread_id),
                action_button("🗑 Удалить", ACTION_DELETE, topic.thread_id),
            ],
            vec![action_button("‹ Все топики", ACTION_LIST, topic.thread_id)],
        ];
        (format!("Топик {}", self.topic_link(topic)), rows.into())
    }

    async fn reply(&self, message: &TelegramMessage, text: &str, markup: Option<ReplyMarkup>) {
        self.send_text(
            message.chat.get_id().into(),
            private_thread_id(message),
            Some(message.id),
            text,
            markup,
        )
        .await;
    }

    /// Send Telegram HTML; topic names in `text` are already escaped.
    async fn send_text(
        &self,
        chat_id: i64,
        thread_id: Option<i32>,
        reply_to_message_id: Option<i64>,
        text: &str,
        markup: Option<ReplyMarkup>,
    ) {
        let chat = ChatRef {
            direct_messages_topic_id: None,
            id: chat_id,
            is_forum: thread_id.is_some(),
        };
        let message_thread_id = thread_id.map(i64::from).unwrap_or_default();
        let request = TextMessageRequest {
            chat: Some(chat),
            message_thread_id,
            disable_notification: false,
            allow_sending_without_reply: None,
            text: text.to_owned(),
            render_as: TELEGRAM_PARSE_MODE_HTML.to_owned(),
            reply_markup: markup,
        };
        let reply_to = reply_to_message_id.map(|message_id| ReplyMessageRef {
            message_id,
            chat,
            is_topic_message: thread_id.is_some(),
            message_thread_id,
        });
        match build_text_message_method(&request, chat, reply_to.as_ref(), text, true) {
            Ok(method) => self.execute(method.into(), chat_id).await,
            Err(error) => tracing::warn!(%error, chat_id, "failed to build a topic message"),
        }
    }

    async fn edit(
        &self,
        control: ControlMessage,
        text: String,
        reply_markup: Option<InlineKeyboardMarkup>,
    ) {
        let request = EditTextMessageRequest {
            chat: ChatRef {
                direct_messages_topic_id: None,
                id: control.chat_id,
                is_forum: false,
            },
            message_id: control.message_id,
            text,
            render_as: TELEGRAM_PARSE_MODE_HTML.to_owned(),
            reply_markup,
        };
        match build_edit_text_message_method(&request) {
            Ok(method) => self.execute(method.into(), control.chat_id).await,
            Err(error) => {
                tracing::warn!(%error, chat_id = control.chat_id, "failed to build a topic list edit");
            }
        }
    }

    async fn answer(&self, query: &TelegramCallbackQuery, text: &str) {
        let method = build_callback_answer_method(&CallbackAnswerRequest {
            callback_query_id: query.id.clone(),
            text: text.to_owned(),
            show_alert: false,
            url: String::new(),
            cache_time: 0,
        });
        self.execute(method.into(), query.from.id.into()).await;
    }

    async fn execute(&self, method: TelegramOutboundMethod, chat_id: i64) {
        let name = method.method_name();
        if let Err(error) = self.api.send(method).await {
            tracing::warn!(%error, chat_id, method = name, "private topic message failed");
        }
    }
}

/// The message whose buttons the user pressed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ControlMessage {
    chat_id: i64,
    thread_id: Option<i32>,
    message_id: i64,
}

fn control_message(query: &TelegramCallbackQuery) -> Option<ControlMessage> {
    Some(match query.message.as_ref()? {
        MaybeInaccessibleMessage::Message(message) => ControlMessage {
            chat_id: message.chat.get_id().into(),
            thread_id: private_thread_id(message),
            message_id: message.id,
        },
        MaybeInaccessibleMessage::InaccessibleMessage(message) => ControlMessage {
            chat_id: message.chat.get_id().into(),
            thread_id: None,
            message_id: message.message_id,
        },
    })
}

fn action_button(text: &str, action: &str, thread_id: i32) -> InlineKeyboardButton {
    build_inline_keyboard_button_data(
        text,
        json!({ "a": action, "t": thread_id.to_string() }).to_string(),
    )
}

/// One line of at most `max_chars`, cut at a word boundary where there is one.
fn clean_name(raw: &str, max_chars: usize) -> Option<String> {
    let name = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if name.is_empty() {
        return None;
    }
    if name.chars().count() <= max_chars {
        return Some(name);
    }
    let cut = name.chars().take(max_chars).collect::<String>();
    let ends_on_word = name.chars().nth(max_chars) == Some(' ');
    match cut.rsplit_once(' ') {
        Some((words, _)) if !ends_on_word => Some(words.to_owned()),
        _ => Some(cut),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::sync::Mutex;

    const USER: i64 = 42;

    #[derive(Default)]
    struct FakeTelegram {
        calls: Mutex<Vec<String>>,
        sent: Mutex<Vec<(String, Value)>>,
        topics_gone: bool,
        rename_failures: Mutex<u32>,
    }

    impl FakeTelegram {
        fn log(&self, call: String) {
            self.calls.lock().expect("calls").push(call);
        }

        fn topic_result(&self) -> Result<(), TopicError> {
            if self.topics_gone {
                Err(TopicError::Missing)
            } else {
                Ok(())
            }
        }
    }

    impl PrivateTopicApi for FakeTelegram {
        fn create_topic<'a>(&'a self, _chat_id: i64, name: &'a str) -> TopicFuture<'a, i32> {
            self.log(format!("create {name}"));
            Box::pin(async { Ok(700) })
        }

        fn rename_topic<'a>(
            &'a self,
            _chat_id: i64,
            thread_id: i32,
            name: &'a str,
        ) -> TopicFuture<'a, ()> {
            self.log(format!("rename {thread_id} {name}"));
            let mut failures = self.rename_failures.lock().expect("failures");
            if *failures > 0 {
                *failures -= 1;
                return Box::pin(async { Err(TopicError::Failed("Too Many Requests".to_owned())) });
            }
            Box::pin(async { self.topic_result() })
        }

        fn delete_topic(&self, _chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()> {
            self.log(format!("delete {thread_id}"));
            Box::pin(async { self.topic_result() })
        }

        fn send(&self, method: TelegramOutboundMethod) -> TopicFuture<'_, ()> {
            let payload = match &method {
                TelegramOutboundMethod::SendMessage(method) => serde_json::to_value(method),
                TelegramOutboundMethod::EditMessageText(method) => serde_json::to_value(method),
                TelegramOutboundMethod::AnswerCallbackQuery(method) => serde_json::to_value(method),
                other => panic!("unexpected method {}", other.method_name()),
            }
            .expect("payload");
            self.sent
                .lock()
                .expect("sent")
                .push((method.method_name().to_owned(), payload));
            Box::pin(async { Ok(()) })
        }
    }

    #[derive(Default)]
    struct FakeStore {
        topics: Mutex<Vec<(PrivateTopic, bool)>>,
        forgotten: Mutex<Vec<i64>>,
        insert_fails: bool,
    }

    impl FakeStore {
        fn with(names: &[(i32, &str, bool)]) -> Self {
            Self {
                topics: Mutex::new(
                    names
                        .iter()
                        .map(|(thread_id, name, pending)| (topic(*thread_id, name), *pending))
                        .collect(),
                ),
                ..Self::default()
            }
        }

        fn names(&self) -> Vec<(i32, String)> {
            self.topics
                .lock()
                .expect("topics")
                .iter()
                .map(|(topic, _)| (topic.thread_id, topic.name.clone()))
                .collect()
        }
    }

    impl PrivateTopicStore for FakeStore {
        fn list(&self, _chat_id: i64) -> TopicFuture<'_, Vec<PrivateTopic>> {
            Box::pin(async {
                Ok(self
                    .topics
                    .lock()
                    .expect("topics")
                    .iter()
                    .map(|(topic, _)| topic.clone())
                    .collect())
            })
        }

        fn insert<'a>(
            &'a self,
            _chat_id: i64,
            topic: &'a PrivateTopic,
            name_pending: bool,
        ) -> TopicFuture<'a, ()> {
            Box::pin(async move {
                if self.insert_fails {
                    return Err(TopicError::Failed("database is down".to_owned()));
                }
                let mut topics = self.topics.lock().expect("topics");
                topics.retain(|(other, _)| other.thread_id != topic.thread_id);
                topics.push((topic.clone(), name_pending));
                Ok(())
            })
        }

        fn rename<'a>(
            &'a self,
            _chat_id: i64,
            thread_id: i32,
            name: &'a str,
        ) -> TopicFuture<'a, ()> {
            Box::pin(async move {
                for (topic, pending) in self.topics.lock().expect("topics").iter_mut() {
                    if topic.thread_id == thread_id {
                        topic.name = name.to_owned();
                        *pending = false;
                    }
                }
                Ok(())
            })
        }

        fn mark_deleted(&self, _chat_id: i64, thread_id: i32) -> TopicFuture<'_, ()> {
            Box::pin(async move {
                self.topics
                    .lock()
                    .expect("topics")
                    .retain(|(topic, _)| topic.thread_id != thread_id);
                Ok(())
            })
        }

        fn claim_naming(&self, _chat_id: i64, thread_id: i32) -> TopicFuture<'_, bool> {
            Box::pin(async move {
                Ok(self
                    .topics
                    .lock()
                    .expect("topics")
                    .iter_mut()
                    .find(|(topic, _)| topic.thread_id == thread_id)
                    .is_some_and(|(_, pending)| std::mem::take(pending)))
            })
        }

        fn forget_message(&self, _chat_id: i64, message_id: i64) -> TopicFuture<'_, ()> {
            self.forgotten.lock().expect("forgotten").push(message_id);
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeNamer(Result<&'static str, TopicError>);

    impl TopicNamer for FakeNamer {
        fn suggest<'a>(&'a self, _chat_id: i64, _text: &'a str) -> TopicFuture<'a, String> {
            Box::pin(async { self.0.clone().map(str::to_owned) })
        }
    }

    struct Fixture {
        telegram: Arc<FakeTelegram>,
        store: Arc<FakeStore>,
        topics: PrivateTopics,
    }

    fn fixture(telegram: FakeTelegram, store: FakeStore) -> Fixture {
        fixture_with_namer(telegram, store, FakeNamer(Ok("Кухня")))
    }

    fn fixture_with_namer(telegram: FakeTelegram, store: FakeStore, namer: FakeNamer) -> Fixture {
        let telegram = Arc::new(telegram);
        let store = Arc::new(store);
        let topics = PrivateTopics::new(
            Arc::clone(&telegram) as _,
            Arc::clone(&store) as _,
            Arc::new(namer),
            "PlotvoBot",
        );
        Fixture {
            telegram,
            store,
            topics,
        }
    }

    impl Fixture {
        fn calls(&self) -> Vec<String> {
            self.telegram.calls.lock().expect("calls").clone()
        }

        fn sent(&self) -> Vec<(String, Value)> {
            self.telegram.sent.lock().expect("sent").clone()
        }

        fn last_sent(&self, method: &str) -> Value {
            self.sent()
                .into_iter()
                .rev()
                .find(|(name, _)| name == method)
                .map(|(_, payload)| payload)
                .unwrap_or_else(|| panic!("no {method} was sent"))
        }
    }

    fn topic(thread_id: i32, name: &str) -> PrivateTopic {
        PrivateTopic {
            thread_id,
            name: name.to_owned(),
        }
    }

    fn private_chat() -> Value {
        json!({"id": USER, "type": "private", "first_name": "Ada"})
    }

    fn user() -> Value {
        json!({"id": USER, "is_bot": false, "first_name": "Ada"})
    }

    fn message_update(text: &str, command: bool, extra: Value) -> TelegramUpdate {
        let mut message = json!({
            "message_id": 5,
            "date": 1_710_000_000,
            "chat": private_chat(),
            "from": user(),
            "text": text,
        });
        if command {
            let length = text.split(' ').next().unwrap_or(text).len();
            message["entities"] = json!([{"type": "bot_command", "offset": 0, "length": length}]);
        }
        for (key, value) in extra.as_object().cloned().unwrap_or_default() {
            message[key] = value;
        }
        serde_json::from_value(json!({"update_id": 1, "message": message})).expect("update")
    }

    fn button_update(action: &str, thread_id: i32, from: i64, message: Value) -> TelegramUpdate {
        let mut control = json!({
            "message_id": 9,
            "date": 1_710_000_000,
            "chat": private_chat(),
            "from": {"id": 7, "is_bot": true, "first_name": "Plotva", "username": "PlotvoBot"},
            "text": "Твои топики:",
        });
        for (key, value) in message.as_object().cloned().unwrap_or_default() {
            control[key] = value;
        }
        serde_json::from_value(json!({
            "update_id": 2,
            "callback_query": {
                "id": "q",
                "chat_instance": "c",
                "from": {"id": from, "is_bot": false, "first_name": "Ada"},
                "message": control,
                "data": json!({"a": action, "t": thread_id.to_string()}).to_string(),
            }
        }))
        .expect("update")
    }

    #[tokio::test]
    async fn topic_command_creates_a_named_topic_and_links_to_it() {
        let f = fixture(FakeTelegram::default(), FakeStore::default());
        assert!(
            f.topics
                .handle(&message_update("/topic  Ремонт  <кухни>", true, json!({})))
                .await
        );

        assert_eq!(f.calls(), ["create Ремонт <кухни>"]);
        assert_eq!(f.store.names(), [(700, "Ремонт <кухни>".to_owned())]);
        let sent = f.sent();
        assert_eq!(sent.len(), 2);
        let (greeting, confirmation) = (&sent[0].1, &sent[1].1);
        assert_eq!(greeting["message_thread_id"], 700);
        assert!(
            greeting["text"]
                .as_str()
                .is_some_and(|text| text.contains("«Ремонт &lt;кухни&gt;» готов"))
        );
        assert!(confirmation.get("message_thread_id").is_none());
        assert_eq!(confirmation["reply_parameters"]["message_id"], 5);
        assert_eq!(
            confirmation["reply_markup"]["inline_keyboard"][0][0]["url"],
            "https://t.me/PlotvoBot/700"
        );
    }

    #[tokio::test]
    async fn unnamed_topic_is_named_once_after_its_first_message() {
        let f = fixture(FakeTelegram::default(), FakeStore::default());
        f.topics
            .handle(&message_update("/topic", true, json!({})))
            .await;
        assert_eq!(f.calls(), ["create Новый топик"]);

        let first = message_update(
            "хочу переделать кухню",
            false,
            json!({"message_thread_id": 700, "is_topic_message": true}),
        );
        let source = naming_source(&first).expect("text in a topic names it");
        f.topics.name_unnamed(source.clone()).await;
        f.topics.name_unnamed(source).await;
        assert_eq!(f.calls(), ["create Новый топик", "rename 700 Кухня"]);
        assert_eq!(f.store.names(), [(700, "Кухня".to_owned())]);
    }

    #[tokio::test]
    async fn failed_naming_request_falls_back_to_the_first_words() {
        let f = fixture_with_namer(
            FakeTelegram::default(),
            FakeStore::with(&[(700, UNNAMED_TOPIC, true)]),
            FakeNamer(Err(TopicError::Failed("no provider".to_owned()))),
        );
        f.topics
            .name_unnamed(NamingSource {
                chat_id: USER,
                thread_id: 700,
                text: "помоги выбрать плитку для ванной и коридора".to_owned(),
            })
            .await;
        assert_eq!(
            f.store.names(),
            [(700, "помоги выбрать плитку для ванной и".to_owned())]
        );
    }

    #[tokio::test]
    async fn automatic_name_yields_to_the_user_and_survives_a_telegram_failure() {
        struct RenamingNamer(Arc<FakeStore>);
        impl TopicNamer for RenamingNamer {
            fn suggest<'a>(&'a self, chat_id: i64, _text: &'a str) -> TopicFuture<'a, String> {
                Box::pin(async move {
                    self.0.rename(chat_id, 700, "Моё название").await?;
                    Ok("Кухня".to_owned())
                })
            }
        }
        let source = NamingSource {
            chat_id: USER,
            thread_id: 700,
            text: "хочу переделать кухню".to_owned(),
        };
        let telegram = Arc::new(FakeTelegram::default());
        let store = Arc::new(FakeStore::with(&[(700, UNNAMED_TOPIC, true)]));
        let topics = PrivateTopics::new(
            Arc::clone(&telegram) as _,
            Arc::clone(&store) as _,
            Arc::new(RenamingNamer(Arc::clone(&store))),
            "PlotvoBot",
        );
        topics.name_unnamed(source.clone()).await;
        assert!(telegram.calls.lock().expect("calls").is_empty());
        assert_eq!(store.names(), [(700, "Моё название".to_owned())]);

        let f = fixture(
            FakeTelegram {
                rename_failures: Mutex::new(1),
                ..FakeTelegram::default()
            },
            FakeStore::with(&[(700, UNNAMED_TOPIC, true)]),
        );
        f.topics.name_unnamed(source.clone()).await;
        assert_eq!(f.store.names(), [(700, UNNAMED_TOPIC.to_owned())]);
        f.topics.name_unnamed(source).await;
        assert_eq!(f.store.names(), [(700, "Кухня".to_owned())]);
    }

    #[test]
    fn only_text_in_private_topics_names_them() {
        let thread = json!({"message_thread_id": 700, "is_topic_message": true});
        assert_eq!(
            naming_source(&message_update("/draw кот", true, thread.clone()))
                .map(|source| source.text),
            Some("кот".to_owned())
        );
        assert_eq!(naming_source(&message_update("/draw", true, thread)), None);
        assert_eq!(
            naming_source(&message_update("привет", false, json!({}))),
            None
        );
        let group = json!({
            "message_thread_id": 700,
            "chat": {"id": -100, "type": "supergroup", "title": "Group", "is_forum": true},
        });
        assert_eq!(naming_source(&message_update("привет", false, group)), None);
    }

    #[tokio::test]
    async fn topic_limit_and_registry_failure_leave_no_stray_topic() {
        let many = (0..MAX_TOPICS as i32)
            .map(|id| (id + 1, "t", false))
            .collect::<Vec<_>>();
        let f = fixture(FakeTelegram::default(), FakeStore::with(&many));
        f.topics
            .handle(&message_update("/topic ещё", true, json!({})))
            .await;
        assert!(f.calls().is_empty());
        assert!(
            f.last_sent("sendMessage")["text"]
                .as_str()
                .is_some_and(|text| text.contains("20 топиков"))
        );

        let f = fixture(
            FakeTelegram::default(),
            FakeStore {
                insert_fails: true,
                ..FakeStore::default()
            },
        );
        f.topics
            .handle(&message_update("/topic Дача", true, json!({})))
            .await;
        assert_eq!(f.calls(), ["create Дача", "delete 700"]);
        assert_eq!(f.last_sent("sendMessage")["text"], TRY_LATER_TEXT);
    }

    #[tokio::test]
    async fn list_opens_a_card_and_rename_works_through_a_reply() {
        let f = fixture(
            FakeTelegram::default(),
            FakeStore::with(&[(10, "Дача", false), (20, "Учёба", false)]),
        );
        f.topics
            .handle(&message_update("/topics", true, json!({})))
            .await;
        let list = f.last_sent("sendMessage");
        assert!(list["text"].as_str().is_some_and(|text| {
            text.contains("<a href=\"https://t.me/PlotvoBot/10\">Дача</a>")
        }));
        assert_eq!(
            list["reply_markup"]["inline_keyboard"]
                .as_array()
                .map(Vec::len),
            Some(2)
        );

        assert!(
            f.topics
                .handle(&button_update(ACTION_RENAME, 10, USER, json!({})))
                .await
        );
        let prompt = f.last_sent("sendMessage");
        assert_eq!(prompt["reply_markup"]["force_reply"], true);

        // Telegram returns the prompt with the link as an entity.
        let reply = json!({"reply_to_message": {
            "message_id": 11,
            "date": 1_710_000_000,
            "chat": private_chat(),
            "from": {"id": 7, "is_bot": true, "first_name": "Plotva", "username": "PlotvoBot"},
            "text": "Как теперь назвать топик Дача? Пришли новое название ответом на это сообщение.",
            "entities": [{"type": "text_link", "offset": 25, "length": 4, "url": "https://t.me/PlotvoBot/10"}],
        }});
        assert!(
            f.topics
                .handle(&message_update("Огород", false, reply))
                .await
        );
        assert_eq!(f.calls(), ["rename 10 Огород"]);
        assert_eq!(f.store.names()[0], (10, "Огород".to_owned()));
        // The command and the bare name must not look like turns of the conversation.
        assert_eq!(*f.store.forgotten.lock().expect("forgotten"), [5, 5]);
    }

    #[tokio::test]
    async fn deletion_needs_a_second_press_and_only_the_owner_can_do_it() {
        let f = fixture(
            FakeTelegram::default(),
            FakeStore::with(&[(10, "Дача", false), (20, "Учёба", false)]),
        );
        f.topics
            .handle(&button_update(ACTION_DELETE, 10, USER, json!({})))
            .await;
        assert!(f.calls().is_empty());

        f.topics
            .handle(&button_update(
                ACTION_DELETE_CONFIRM,
                10,
                USER + 1,
                json!({}),
            ))
            .await;
        assert!(f.calls().is_empty());

        f.topics
            .handle(&button_update(ACTION_DELETE_CONFIRM, 10, USER, json!({})))
            .await;
        assert_eq!(f.calls(), ["delete 10"]);
        assert_eq!(f.store.names(), [(20, "Учёба".to_owned())]);
        assert!(
            f.last_sent("editMessageText")["text"]
                .as_str()
                .is_some_and(|text| text.contains("Учёба") && !text.contains("Дача"))
        );
        assert_eq!(f.last_sent("answerCallbackQuery")["text"], "Топик удалён");
    }

    #[tokio::test]
    async fn topics_deleted_elsewhere_leave_the_registry() {
        let gone = || FakeTelegram {
            topics_gone: true,
            ..FakeTelegram::default()
        };
        let f = fixture(gone(), FakeStore::with(&[(10, "Дача", false)]));
        // Deleting from a list that lives inside the same topic must not edit that list.
        f.topics
            .handle(&button_update(
                ACTION_DELETE_CONFIRM,
                10,
                USER,
                json!({"message_thread_id": 10}),
            ))
            .await;
        assert!(f.store.names().is_empty());
        assert!(f.sent().iter().all(|(name, _)| name != "editMessageText"));

        let f = fixture(gone(), FakeStore::with(&[(10, "Дача", false)]));
        assert_eq!(
            f.topics.apply_name(USER, 10, "Огород").await,
            Err(TopicError::Missing)
        );
        assert!(f.store.names().is_empty());
    }

    #[tokio::test]
    async fn other_updates_pass_through() {
        let f = fixture(FakeTelegram::default(), FakeStore::default());
        let in_group = json!({"chat": {"id": -100, "type": "supergroup", "title": "Group"}});
        for update in [
            message_update("привет", false, json!({})),
            message_update("/reset", true, json!({})),
            message_update("/topic Дача", true, in_group),
            message_update("/topic@OtherBot Дача", true, json!({})),
            button_update("del_i", 10, USER, json!({})),
        ] {
            assert!(!f.topics.handle(&update).await);
        }
        assert!(f.calls().is_empty() && f.sent().is_empty());
        assert!(f.store.forgotten.lock().expect("forgotten").is_empty());
    }

    #[test]
    fn names_are_single_line_and_cut_between_words() {
        assert_eq!(clean_name(" \n ", 10), None);
        assert_eq!(clean_name("a\n b", 10), Some("a b".to_owned()));
        assert_eq!(clean_name("один два три", 8), Some("один два".to_owned()));
        assert_eq!(clean_name("один двадцать", 8), Some("один".to_owned()));
        assert_eq!(clean_name("длинноеслово", 5), Some("длинн".to_owned()));
        assert_eq!(
            decode_title("{\"title\":\"Отпуск\"}"),
            Ok("Отпуск".to_owned())
        );
        assert!(openplotva_prompts::render(NAMING_PROMPT, &json!({})).is_ok());
    }
}
