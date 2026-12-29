//! Provider-neutral dialog contracts and tool parsing.

use std::{error::Error, fmt, future::Future, pin::Pin};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

mod dispatch;
mod history;
mod json_codec;
mod leak_guard;
mod persona;
pub mod persona_voice;
pub mod reply_shape;
pub mod tool_telemetry;
pub mod transcript;
pub mod turn;

pub use dispatch::{
    VERBATIM_DRAW_CAPTION_MAX_WORDS, dispatch_dialog_tool, verbatim_draw_caption,
    verbatim_video_caption,
};
pub use leak_guard::{DialogLeak, ReplyLeakGuard, ReplyLeakGuardBuilder};

pub use history::{
    CapturedMemory, DEFAULT_CONTEXT_HISTORY_LIMIT, DailyPersona, DialogContext, DialogInput,
    DialogMessage, DialogOutput, DialogSampling, DialogTraceArtifacts, DialogTraceUsage,
    DialogUser, HistoryMessage, HistoryWindows, MESSAGE_KIND_TEXT, MESSAGE_KIND_TOOL_REQUEST,
    MESSAGE_KIND_TOOL_RESPONSE, MessageKind, MultimodalImage, Persona, PersonaSnapshot,
    REPLY_CHAIN_MEDIA_DEPTH, REPLY_CHAIN_NEAR_DEPTH, ROLE_MODEL, ROLE_TOOL, ROLE_USER, SettingKv,
    TurnContextArtifact, clone_history_messages, conversation_projection,
    history_message_has_context_content, history_meta_has_context_content,
    normalize_history_message, normalize_history_message_kind, reply_context_ancestor_ids,
    select_history_messages_for_context, select_llm_history_messages_for_context,
    unique_history_text,
};
pub use json_codec::{
    PlotvaFinalResponse, coerce_bool_value, coerce_f64_value, coerce_i64_value,
    coerce_string_value, coerce_u64_value, decode_plotva_final_response_with_salvage,
    find_json_key_value, parse_json_object_tolerant, plotva_known_keys, salvage_json_object_text,
    salvage_json_object_value,
};
pub use persona::{daily_persona_for_day, daily_persona_for_unix_timestamp};
pub use transcript::{
    ChatStepOutput, ChatStepRequest, ChatStepToolCall, SessionMessage, SessionToolCall, ToolsMode,
    dialog_tool_context, media_reference_ids,
};

/// Human-readable crate purpose used by scaffold tests and docs.
pub const PURPOSE: &str = "dialog";

pub const PROVIDER_GENKIT: &str = "genkit";
pub const PROVIDER_AIFARM: &str = "aifarm";
pub const PROVIDER_NVIDIA: &str = "nvidia";
pub const PROVIDER_VMLX: &str = "vmlx";

pub const TOOL_RESULT_STATUS_OK: &str = "ok";
pub const TOOL_RESULT_STATUS_QUEUED: &str = "queued";
pub const TOOL_RESULT_STATUS_FAILED: &str = "failed";
pub const TOOL_RESULT_STATUS_NOOP: &str = "noop";
pub const TOOL_RESULT_STATUS_EXECUTED: &str = "executed";

pub const IMAGE_GENERATION_NOT_SCHEDULED_MESSAGE: &str = "Не удалось запустить генерацию изображения. Проверьте лимиты, доступ по подписке или настройки чата.";
pub const SONG_GENERATION_NOT_SCHEDULED_MESSAGE: &str = "Не удалось запустить генерацию песни. Проверьте лимиты, доступ по подписке или настройки чата.";
pub const VIDEO_GENERATION_NOT_SCHEDULED_MESSAGE: &str =
    "Не удалось запустить генерацию видео. Проверьте лимиты или настройки чата.";

/// Error wrapper carrying hidden provider trace events without changing the visible error text.
#[derive(Debug)]
pub struct DialogTraceError {
    source: Box<dyn Error + Send + Sync + 'static>,
    trace_events: Vec<DialogTraceArtifacts>,
}

impl DialogTraceError {
    /// Wrap a source error with trace events.
    #[must_use]
    pub fn new(
        source: Box<dyn Error + Send + Sync + 'static>,
        trace_events: Vec<DialogTraceArtifacts>,
    ) -> Self {
        Self {
            source,
            trace_events,
        }
    }

    /// Hidden trace events collected before the error.
    #[must_use]
    pub fn trace_events(&self) -> &[DialogTraceArtifacts] {
        &self.trace_events
    }
}

impl fmt::Display for DialogTraceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.source)
    }
}

impl Error for DialogTraceError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref() as &(dyn Error + 'static))
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ToolContext {
    /// Stable operation identity assigned by the tool execution owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    /// Telegram chat ID.
    #[serde(default)]
    pub chat_id: i64,
    /// Forum topic ID, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<i32>,
    /// Source Telegram message ID.
    #[serde(default)]
    pub message_id: i32,
    /// Caller Telegram user ID.
    #[serde(default)]
    pub user_id: i64,
    /// Caller display name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub user_full_name: String,
    /// Source message text.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message_text: String,
    /// History/dialog message metadata.
    #[serde(default)]
    pub message_meta: openplotva_core::ChatMessageMeta,
    /// Image references from the materialized dialog, available for explicit edits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub image_attachments: Vec<openplotva_core::ChatAttachment>,
    /// Message-scoped media handles mapped to stable IDs within this dialog.
    /// The serialized field name also remains compatible with stored checkpoints.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub image_reference_ids: std::collections::BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Eq, Deserialize, PartialEq, Serialize)]
pub struct ToolSideEffect {
    /// Side-effect kind, such as `image_generation_job`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    /// Optional side-effect ticket ID.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticket_id: String,
    /// Optional estimated completion time.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub eta: String,
    /// Side-effect state, such as `queued`, `failed`, or `noop`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub state: String,
}

/// Why a tool call failed, written for the model: from it the model picks its next tool call
/// or tells the user the actual cause.
#[derive(Clone, Debug, Eq, Deserialize, PartialEq, Serialize)]
pub struct ToolError {
    /// Stable error code.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    /// What happened and why, without internal addresses or raw provider text.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// What to do now: how to correct the call, which tool to use instead, what to tell the user.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub next_step: String,
    /// Whether a corrected call of the same tool can succeed in this turn. The same call again
    /// always returns the result it already got.
    #[serde(default)]
    pub retryable: bool,
}

impl ToolError {
    /// A call corrected as `next_step` says can succeed.
    #[must_use]
    pub fn retryable(
        code: impl Into<String>,
        reason: impl Into<String>,
        next_step: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            reason: reason.into(),
            next_step: next_step.into(),
            retryable: true,
        }
    }

    /// No call of this tool for the same thing can succeed in this turn.
    #[must_use]
    pub fn permanent(
        code: impl Into<String>,
        reason: impl Into<String>,
        next_step: impl Into<String>,
    ) -> Self {
        Self {
            retryable: false,
            ..Self::retryable(code, reason, next_step)
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ToolResult {
    /// Result status string.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    /// Result message.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    /// Whether the dialog should not reply.
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_reply: bool,
    /// Structured side effect produced by the tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side_effect: Option<ToolSideEffect>,
    /// Tool-specific data payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    /// Structured tool error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ToolError>,
}

impl ToolResult {
    #[must_use]
    pub fn failed(error: ToolError) -> Self {
        Self {
            status: TOOL_RESULT_STATUS_FAILED.to_owned(),
            message: error.reason.clone(),
            error: Some(error),
            ..Self::default()
        }
    }
}

#[must_use]
pub fn user_facing_not_scheduled_message(message: &str, fallback: &str) -> String {
    let message = message.trim();
    let fallback = fallback.trim();
    if is_internal_not_scheduled_instruction(message) {
        return fallback.to_owned();
    }
    if message.is_empty() {
        fallback.to_owned()
    } else {
        message.to_owned()
    }
}

#[must_use]
pub fn is_internal_not_scheduled_instruction(message: &str) -> bool {
    let message = message.trim();
    message
        == "Запрос не поставлен в очередь. Пользователь уже получил причину (лимиты, доступ или настройки)."
        || message
            == "Запрос не поставлен в очередь. Пользователь уже получил причину (лимиты, доступ или настройки). Не утверждай, что генерация запущена."
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct DrawRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Technical image prompt; never used as the caption when a source request is available.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    /// Image subject in the user's language, separate from generation instructions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caption: String,
    /// Stable image IDs selected from the current dialog context.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_ids: Vec<String>,
    /// The user's words that restrict the attached album to specific pictures.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub album_selection: String,
    /// Negative prompt.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub negative_prompt: String,
    /// Aspect ratio.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub aspect_ratio: String,
    /// Seed.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub seed: String,
}

/// Run one Python script in the sandbox session of the current chat.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct PythonRunRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Full Python source.
    pub code: String,
    /// Chat file references to copy into the session home before the run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_ids: Vec<String>,
    /// Session-home paths to deliver to the chat after a successful run;
    /// empty delivers the files the run created or changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub send_files: Vec<String>,
    /// Caption for the delivered files.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caption: String,
    /// Run the script and report its files as sent without sending them,
    /// so a test dialog continues the way a real chat would.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub withhold_delivery: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct SongRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Song topic.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub topic: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct VideoRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Clip brief in the user's words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    /// Short clip title in the user's language.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caption: String,
    /// Render quality of a video with sound: "high" (more detail, slower) or empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quality: String,
    /// Frame of a video with sound: "portrait" (vertical) or empty for landscape.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub orientation: String,
    /// Pictures a video with sound starts from (and ends on, with two).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_ids: Vec<String>,
    /// The user's words that restrict the attached album to specific pictures.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub album_selection: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct VisionRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Vision attachment handle.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file_id: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct RatesRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Optional requested rate pairs/symbols, comma or space separated.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pairs: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct HistorySummaryRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Summary window.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub window: String,
    /// Window hours.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub hours: i32,
    /// Message count.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub message_count: i32,
    /// Since timestamp.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub since: String,
    /// Scope.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct YouTubeRequest {
    /// YouTube URL or video ID.
    pub video: String,
    /// Also fetch the top viewer comments.
    pub comments: bool,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct HistorySearchRequest {
    /// Tool context.
    pub context: ToolContext,
    /// Keyword query for chat history search.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub query: String,
}

/// Dialog toolbox error.
#[derive(Debug)]
pub struct DialogToolboxError {
    message: String,
}

impl DialogToolboxError {
    fn unsupported(tool: &'static str) -> Self {
        Self {
            message: format!("dialog toolbox method not implemented: {tool}"),
        }
    }
}

impl fmt::Display for DialogToolboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for DialogToolboxError {}

/// Boxed dialog toolbox error.
pub type ToolboxError = Box<dyn Error + Send + Sync + 'static>;

/// Boxed async dialog toolbox future.
pub type ToolboxFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ToolResult, ToolboxError>> + Send + 'a>>;

pub trait DialogToolbox: Send + Sync {
    /// Whether this toolbox can run the catalog tool `name`; sessions do not
    /// advertise a tool whose backend is not configured.
    fn offers_tool(&self, _name: &str) -> bool {
        true
    }

    /// Context and memory tools share the same caller-bound execution boundary.
    fn agent_tool<'a>(&'a self, _context: ToolContext, _step: ToolStep) -> ToolboxFuture<'a> {
        unsupported_tool_future("agent_tool")
    }

    /// Currency rates tool.
    fn currency_rates<'a>(&'a self, _req: RatesRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future("currency_rates")
    }

    /// Draw image tool.
    fn draw_image<'a>(&'a self, _req: DrawRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_DRAW_IMAGE)
    }

    /// Generate song tool.
    fn generate_song<'a>(&'a self, _req: SongRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_GENERATE_SONG)
    }

    /// Make video tool.
    fn make_video<'a>(&'a self, _req: VideoRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_MAKE_VIDEO)
    }

    /// Make a video with sound (VIP).
    fn make_movie<'a>(&'a self, _req: VideoRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_MAKE_MOVIE)
    }

    /// Understand a supported visual, video, voice, or audio attachment.
    fn understand_media<'a>(&'a self, _req: VisionRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_UNDERSTAND_MEDIA)
    }

    /// Web search tool.
    fn web_search<'a>(&'a self, _query: String) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_WEB_SEARCH)
    }

    /// Crawl URL tool.
    fn crawl_url<'a>(&'a self, _url: String) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_CRAWL_URL)
    }

    /// YouTube summary tool.
    fn youtube_summary<'a>(&'a self, _req: YouTubeRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_YOUTUBE_SUMMARY)
    }

    /// YouTube search tool.
    fn youtube_search<'a>(&'a self, _query: String) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_YOUTUBE_SEARCH)
    }

    /// Queue status tool.
    fn queue_status<'a>(&'a self, _user_id: i64) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_QUEUE_STATUS)
    }

    /// Cancel drawing tool.
    fn cancel_drawing<'a>(&'a self, _user_id: i64, _chat_id: i64) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_CANCEL_DRAWING)
    }

    /// Translate text tool.
    fn translate_text<'a>(&'a self, _text: String, _target_lang: String) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_TRANSLATE_TEXT)
    }

    /// Chat history summary tool.
    fn chat_history_summary<'a>(&'a self, _req: HistorySummaryRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_CHAT_HISTORY_SUMMARY)
    }

    /// Chat history keyword search tool.
    fn history_search<'a>(&'a self, _req: HistorySearchRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_HISTORY_SEARCH)
    }

    /// Python sandbox tool.
    fn run_python<'a>(&'a self, _req: PythonRunRequest) -> ToolboxFuture<'a> {
        unsupported_tool_future(STEP_RUN_PYTHON)
    }
}

fn unsupported_tool_future<'a>(tool: &'static str) -> ToolboxFuture<'a> {
    Box::pin(async move { Err(Box::new(DialogToolboxError::unsupported(tool)) as ToolboxError) })
}

pub const STEP_DRAW_IMAGE: &str = "draw_image";
pub const STEP_GENERATE_SONG: &str = "generate_song";
pub const STEP_MAKE_VIDEO: &str = "make_video";
pub const STEP_MAKE_MOVIE: &str = "make_movie";
pub const STEP_UNDERSTAND_MEDIA: &str = "understand_media";
const LEGACY_STEP_VISION_IMAGE: &str = "vision_image";
pub const STEP_CURRENCY_RATES: &str = "currency_rates";
pub const STEP_WEB_SEARCH: &str = "web_search";
pub const STEP_CRAWL_URL: &str = "crawl_url";
pub const STEP_YOUTUBE_SUMMARY: &str = "youtube_summary";
pub const STEP_YOUTUBE_SEARCH: &str = "youtube_search";
pub const STEP_QUEUE_STATUS: &str = "queue_status";
pub const STEP_CANCEL_DRAWING: &str = "cancel_drawing";
pub const STEP_TRANSLATE_TEXT: &str = "translate_text";
pub const STEP_CHAT_HISTORY_SUMMARY: &str = "chat_history_summary";
pub const STEP_HISTORY_SEARCH: &str = "history_search";
pub const STEP_MEMORY_SEARCH: &str = "memory_search";
pub const STEP_RUN_PYTHON: &str = "run_python";
/// Most files one `run_python` call delivers to the chat.
pub const MAX_SEND_FILES: usize = 10;

/// Session-engine tool: post an intermediate chat message without ending the
/// turn. Never part of the shared catalog — the legacy provider loop must not
/// advertise it (rollback safety); the session engine injects it itself.
pub const STEP_SEND_MESSAGE: &str = "send_message";

/// Session-engine tool: set a semantic emoji reaction on a chat message.
/// Never part of the shared catalog, same as [`STEP_SEND_MESSAGE`].
pub const STEP_REACT_TO_MESSAGE: &str = "react_to_message";

const ALL_STEPS: &[&str] = &[
    STEP_DRAW_IMAGE,
    STEP_GENERATE_SONG,
    STEP_MAKE_VIDEO,
    STEP_MAKE_MOVIE,
    STEP_UNDERSTAND_MEDIA,
    LEGACY_STEP_VISION_IMAGE,
    STEP_CURRENCY_RATES,
    STEP_WEB_SEARCH,
    STEP_CRAWL_URL,
    STEP_YOUTUBE_SUMMARY,
    STEP_YOUTUBE_SEARCH,
    STEP_QUEUE_STATUS,
    STEP_CANCEL_DRAWING,
    STEP_TRANSLATE_TEXT,
    STEP_CHAT_HISTORY_SUMMARY,
    STEP_HISTORY_SEARCH,
    STEP_MEMORY_SEARCH,
    STEP_RUN_PYTHON,
    "draw_api",
    "get_messages",
    "get_user_status",
    "get_job_status",
    "memory_manage",
    "finish_turn",
    STEP_SEND_MESSAGE,
    STEP_REACT_TO_MESSAGE,
];

const INLINE_TOOL_ARG_KEYS: &[&str] = &[
    "message_ids",
    "author_id",
    "card_id",
    "job_id",
    "action",
    "memory_scope",
    "quote",
    "final_reply",
    "gift",
    "prompt",
    "caption",
    "topic",
    "quality",
    "orientation",
    "file_id",
    "file_ids",
    "album_selection",
    "query",
    "url",
    "video",
    "comments",
    "pairs",
    "text",
    "target_lang",
    "window",
    "hours",
    "message_count",
    "since",
    "scope",
    "negative_prompt",
    "aspect_ratio",
    "seed",
    "emoji",
    "chat_id",
    "thread_id",
    "message_id",
    "code",
    "send_files",
];

const INLINE_ARG_END_MARKERS: &[&str] = &[
    "}<tool_call|>",
    "</|tool_call>",
    "</|tool_call|>",
    "</tool_call>",
    "<|tool_call>",
    "<|tool_call|>",
    "<|tool_call:",
    "<tool_call|>",
    "</tool>",
    "<tool ",
    "<tool:",
];

const TOOL_PROTOCOL_ARTIFACT_MARKERS: &[&str] = &[
    "<|tool_call",
    "<tool_call",
    "</|tool_call",
    "</tool_call",
    "<|tool_response",
    "<tool_response",
    "</|tool_response",
    "</tool_response",
    "<|channel>",
    "<channel|>",
    "</|channel>",
    "TOOL_REQUEST\n",
    "TOOL_RESULT\n",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ToolArgSpec {
    /// Argument name.
    pub name: &'static str,
    /// Whether the argument is required.
    pub required: bool,
    /// Tool prompt description.
    pub description: &'static str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolContinuation {
    RequiresFollowup,
    Sidecar,
    MayTerminateOnSuccess,
    ExplicitIntermediate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ToolSpec {
    /// Tool name.
    pub name: &'static str,
    /// Short summary.
    pub summary: &'static str,
    /// When the model should call this tool.
    pub when_to_use: &'static str,
    /// Expected result.
    pub result: &'static str,
    /// How this call's result affects the surrounding dialog session.
    pub continuation: ToolContinuation,
    /// Tool arguments.
    pub args: &'static [ToolArgSpec],
}

const ALBUM_SELECTION_ARG: ToolArgSpec = ToolArgSpec {
    name: "album_selection",
    required: false,
    description: "Use the whole attached album by default. Omit file_ids and album_selection when the user wants both pictures or all pictures. If the user selects a subset, copy the exact phrase here, such as 'только второе фото'. Put the selected pictures in file_ids.",
};

const DRAW_IMAGE_ARGS: &[ToolArgSpec] = &[
    ALBUM_SELECTION_ARG,
    ToolArgSpec {
        name: "gift",
        required: false,
        description: "True only for your own spontaneous gift when runtime grants an opportunity. Never fulfill a non-VIP media request or edit through a gift.",
    },
    ToolArgSpec {
        name: "prompt",
        required: true,
        description: "Technical visual instructions for generation, separate from the visible caption. Keep the user's requested content.",
    },
    ToolArgSpec {
        name: "caption",
        required: true,
        description: "Short image title in the user's language. Preserve the requested subject, names and details. For edits, carry forward the source image's subject and add the requested change or style. Remove the bot address, drawing request and politeness. Start with a capital letter. Never include technical instructions or details added for generation.",
    },
    ToolArgSpec {
        name: "file_ids",
        required: false,
        description: "Required when editing or combining earlier images: list every requested source using its file_id handle or file_unique_id from the dialog attachments. A style change to a previous generation must reference its generated result. Pass up to 4 references together in ONE draw_image call. Describing images in prompt does not attach them. Omit only for a new image or when all sources are attached to or quoted by the current message.",
    },
    ToolArgSpec {
        name: "negative_prompt",
        required: false,
        description: "Optional exclusions or undesired details.",
    },
    ToolArgSpec {
        name: "aspect_ratio",
        required: false,
        description: "Optional. Target aspect ratio, one of 1:1, 2:3, 3:2, 3:4, 4:3, 9:16, 16:9, 1:2, 2:1. Omit unless the user asked for a specific shape or orientation; the image pipeline infers a ratio otherwise.",
    },
    ToolArgSpec {
        name: "seed",
        required: false,
        description: "Optional deterministic seed.",
    },
];

const GENERATE_SONG_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "gift",
        required: false,
        description: "True only for your own spontaneous gift when runtime grants an opportunity. Never fulfill a non-VIP media request or edit through a gift.",
    },
    ToolArgSpec {
        name: "topic",
        required: true,
        description: "The song brief in the user's own words: the topic or story plus every wish the \
                  user stated about genre, mood, language of the lyrics, vocals (male, female, \
                  instrumental), length and references. Keep names and specific details; do not \
                  summarize them away.",
    },
];

/// `make_video` and `make_movie` share their arguments: the bot, not the tool name, decides
/// between a video with sound and a silent clip.
const MAKE_VIDEO_ARGS: &[ToolArgSpec] = &[
    ALBUM_SELECTION_ARG,
    ToolArgSpec {
        name: "prompt",
        required: true,
        description: "The clip brief in the user's own words: who or what is shown, the action, \
                  the place, the mood and every style wish. Keep names and specific details.",
    },
    ToolArgSpec {
        name: "caption",
        required: true,
        description: "Short clip title in the user's language. Preserve the requested subject, \
                  names and details. Remove the bot address, the request to make a video and \
                  politeness. Start with a capital letter. Never include technical instructions \
                  or details added for generation.",
    },
    ToolArgSpec {
        name: "orientation",
        required: false,
        description: "\"portrait\" for a vertical video: the user asks for a vertical, upright, \
                  9:16, portrait or phone-screen video, or the video is for Stories, Reels, \
                  TikTok, Shorts or another vertical feed, in the latest message or earlier in the \
                  conversation. \"landscape\" only when the user asks for a horizontal or \
                  widescreen video. Omit it otherwise: videos are landscape by default.",
    },
    ToolArgSpec {
        name: "quality",
        required: false,
        description: "\"high\" only when the user explicitly asks for a more detailed, sharper or \
                  higher-quality video with sound; it takes about twice as long. Omit it otherwise.",
    },
    ToolArgSpec {
        name: "file_ids",
        required: false,
        description: "Pictures for a video with sound, at most three, in order: the people, \
                  animals, objects or places to show in a new scene, or, when the user asks to \
                  animate a picture, its first frame and the last one. Copy their file_id handle \
                  or file_unique_id from the dialog attachments. Omit for a video from text, or \
                  when the pictures are attached to or quoted by the current message: they are \
                  used automatically.",
    },
];

const VISION_IMAGE_ARGS: &[ToolArgSpec] = &[ToolArgSpec {
    name: "file_id",
    required: false,
    description: "Copy file_id from the relevant message's attachments. Do not invent a handle. Supported media includes images, raster/video stickers, animations, videos, video notes, voice, audio, and MIME-typed documents. Video returns visual description and audio transcription; voice and audio return transcription. Omit only when the latest message has exactly one supported media attachment. Permanent file and format errors must not be retried.",
}];

const CURRENCY_RATES_ARGS: &[ToolArgSpec] = &[ToolArgSpec {
    name: "pairs",
    required: false,
    description: "Optional comma-separated known pairs or symbols, for example USD/RUB, BTC/USD, gold, Brent. Omit for the default set.",
}];

const WEB_SEARCH_ARGS: &[ToolArgSpec] = &[ToolArgSpec {
    name: "query",
    required: true,
    description: "Search query string.",
}];

const CRAWL_URL_ARGS: &[ToolArgSpec] = &[ToolArgSpec {
    name: "url",
    required: true,
    description: "Full URL to fetch.",
}];

const HISTORY_SEARCH_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "author_id",
        required: false,
        description: "Optional author ID; combines with the text query.",
    },
    ToolArgSpec {
        name: "query",
        required: true,
        description: "Keywords to find relevant earlier messages in THIS chat's history.",
    },
];

const MEMORY_SEARCH_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "memory_scope",
        required: false,
        description: "Use self_global only in the requester's private chat to recall their own facts across chats. Omit for current chat memory.",
    },
    ToolArgSpec {
        name: "query",
        required: true,
        description: "What to recall from long-term memory about the user or chat.",
    },
];

const YOUTUBE_SUMMARY_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "video",
        required: true,
        description: "YouTube URL or video ID.",
    },
    ToolArgSpec {
        name: "comments",
        required: false,
        description: "true only when the user asks what viewers write under the video. Adds the top comments.",
    },
];

const YOUTUBE_SEARCH_ARGS: &[ToolArgSpec] = &[ToolArgSpec {
    name: "query",
    required: true,
    description: "What to look for on YouTube, in the language the videos should be in.",
}];

const TRANSLATE_TEXT_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "text",
        required: true,
        description: "Source text to translate.",
    },
    ToolArgSpec {
        name: "target_lang",
        required: false,
        description: "Target language code such as ru, en, de, fr, es. Default is ru.",
    },
];

const CHAT_HISTORY_SUMMARY_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "window",
        required: false,
        description: "Optional window: day, hours, messages, or since. Default is day.",
    },
    ToolArgSpec {
        name: "hours",
        required: false,
        description: "Optional number of hours for window=hours, 1-24.",
    },
    ToolArgSpec {
        name: "message_count",
        required: false,
        description: "Optional recent message count for window=messages, maximum 500.",
    },
    ToolArgSpec {
        name: "since",
        required: false,
        description: "Optional RFC3339 timestamp for window=since.",
    },
    ToolArgSpec {
        name: "scope",
        required: false,
        description: "Optional scope: thread or chat. Default is current thread when present, otherwise chat.",
    },
];

const RUN_PYTHON_ARGS: &[ToolArgSpec] = &[
    ToolArgSpec {
        name: "code",
        required: true,
        description: "Complete Python 3.14 script. The working directory is /home; save every output file there under a short Latin name, for example chart.png. Write titles, labels and text in the user's language. Preinstalled: numpy, pandas, scipy, sympy, statsmodels, scikit-learn, networkx, shapely, matplotlib (Agg backend), seaborn, pillow, wordcloud, qrcode, graphviz, cairosvg, openpyxl, xlrd, python-docx, pypdf, fpdf2, lxml, beautifulsoup4, pyyaml, tabulate, ffmpeg-python with the ffmpeg binary. There is no network and no pip. Each call may use 256 MiB of memory, one CPU and 30 seconds. DejaVu Sans renders Cyrillic; its file is /usr/share/fonts/truetype/dejavu/DejaVuSans.ttf.",
    },
    ToolArgSpec {
        name: "file_ids",
        required: false,
        description: "Chat files to copy into /home before the run. Copy file_id or file_unique_id values from message attachments; the result lists the file names they get.",
    },
    ToolArgSpec {
        name: "send_files",
        required: false,
        description: "Paths in /home to send to the chat when the script succeeds, up to 10, for example [\"chart.png\"]. Omit it to send every file this call creates or changes. Images are sent as photos, .gif as an animation, .mp4 as a video, .mp3 and .m4a as audio, other files as documents.",
    },
    ToolArgSpec {
        name: "caption",
        required: false,
        description: "Optional short caption for the sent files, in the user's language.",
    },
];

const ALTERNATIVE_DIALOG_TOOL_CATALOG: &[ToolSpec] = &[
    ToolSpec {
        name: "draw_api",
        summary: "Generate and send an image through the direct Draw API.",
        when_to_use: "Use only for the bot owner's explicit % image shortcut; draw_image handles every other generation and edit.",
        result: "Confirmed delivery completes the image request without another text reply. Continue on failure.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: &[
            ToolArgSpec {
                name: "prompt",
                required: true,
                description: "Technical generation instructions after the % shortcut.",
            },
            ToolArgSpec {
                name: "caption",
                required: true,
                description: "Short image title in the user's language. Preserve the requested subject, names and details. Remove the bot address, drawing request, % shortcut and politeness. Start with a capital letter. Never include technical instructions or details added for generation.",
            },
        ],
    },
    ToolSpec {
        name: "get_messages",
        summary: "Read exact messages, reply chains and nearby context from this chat. Use IDs from history or search results.",
        when_to_use: "Use when it helps complete the active task or participate appropriately.",
        result: "Returns a structured result or an explicit error.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[ToolArgSpec {
            name: "message_ids",
            required: true,
            description: "Message IDs to read, up to 20.",
        }],
    },
    ToolSpec {
        name: "get_user_status",
        summary: "Read verified VIP status and action permissions for the requester. Unknown status is not a denial.",
        when_to_use: "Use when it helps complete the active task or participate appropriately.",
        result: "Returns a structured result or an explicit error.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[],
    },
    ToolSpec {
        name: "get_job_status",
        summary: "Read the status of a job belonging to this requester in this chat.",
        when_to_use: "Use when it helps complete the active task or participate appropriately.",
        result: "Returns a structured result or an explicit error.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[ToolArgSpec {
            name: "job_id",
            required: true,
            description: "Job ID returned by a tool.",
        }],
    },
    ToolSpec {
        name: "memory_manage",
        summary: "Remember, update or forget facts about the requester or this chat. Never change another person's facts or disguise personal facts as chat facts.",
        when_to_use: "Use when it helps complete the active task or participate appropriately.",
        result: "Returns a structured result or an explicit error.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[
            ToolArgSpec {
                name: "action",
                required: true,
                description: "remember, update, or forget.",
            },
            ToolArgSpec {
                name: "memory_scope",
                required: true,
                description: "self = facts about the requester, chat = shared chat facts. self_global is only for explicit forgetting in the requester's private chat.",
            },
            ToolArgSpec {
                name: "card_id",
                required: false,
                description: "Existing card ID for update or forget.",
            },
            ToolArgSpec {
                name: "text",
                required: false,
                description: "Fact text for remember or update.",
            },
        ],
    },
    ToolSpec {
        name: "finish_turn",
        summary: "End a random participation silently or after a reaction. Addressed requests need an answer or a clarification.",
        when_to_use: "Use when it helps complete the active task or participate appropriately.",
        result: "Returns a structured result or an explicit error.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[],
    },
    ToolSpec {
        name: STEP_DRAW_IMAGE,
        summary: "Create or edit an image from the user's request.",
        when_to_use: "Use when the latest user message asks to draw, generate, create, redraw, or edit an image. Pass selected references even without VIP. The executor checks access. For non-VIP users, it explains the edit restriction and generates a new image using Vision descriptions of the references.",
        result: "Schedules image generation and ENDS your turn; the image arrives asynchronously. \
                 Call it without accompanying text or a promise to draw: text alongside a tool \
                 call is not published.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: DRAW_IMAGE_ARGS,
    },
    ToolSpec {
        name: STEP_GENERATE_SONG,
        summary: "Generate a song from a topic or idea.",
        when_to_use: "Use only when the latest user message explicitly asks for a song, track, \
                      lyrics-based song, or music generation. Never use it for stories, fairy \
                      tales, prose, poems, roleplay, or other text-only creative writing unless \
                      the user explicitly asks to turn that writing into a song.",
        result: "Schedules music generation and ENDS your turn; the song arrives asynchronously. \
                 Call it without accompanying text or a promise to make the song: text alongside a \
                 tool call is not published.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: GENERATE_SONG_ARGS,
    },
    ToolSpec {
        name: STEP_MAKE_VIDEO,
        summary: "Generate a GIF: a short silent video clip from a text description.",
        when_to_use: "Use when the latest user message asks for a GIF (гифка, gif) or explicitly \
                      for a clip without sound. For any other video request call make_movie. It \
                      makes one continuous five-second shot from text only; it cannot animate a \
                      picture.",
        result: "Schedules video generation and ENDS your turn; the clip arrives asynchronously. \
                 Call it without accompanying text or a promise to make the clip: text alongside \
                 a tool call is not published.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: MAKE_VIDEO_ARGS,
    },
    ToolSpec {
        name: STEP_MAKE_MOVIE,
        summary: "Generate a video from a text description: ten seconds with sound (speech, \
                  effects, music) for VIP users, a five-second silent GIF-like clip for other \
                  users.",
        when_to_use: "Use when the latest user message asks for a video, clip, short film, \
                      animation or moving picture (видео, ролик, клип, фильм, анимация, \
                      сгенерируй видео) and does not ask for a GIF. Call it for every user: the \
                      bot checks VIP itself and makes a silent clip for users without VIP. Pass \
                      any line the user wants spoken verbatim in prompt. A VIP video can show \
                      the people, animals, objects or places from up to three pictures in a new \
                      scene, or animate a picture (оживи картинку) from its first frame to a \
                      second picture; describe in prompt what should happen.",
        result: "Schedules video generation and ENDS your turn; the video arrives asynchronously. \
                 Call it without accompanying text or a promise to make the video: text alongside \
                 a tool call is not published.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: MAKE_VIDEO_ARGS,
    },
    ToolSpec {
        name: STEP_UNDERSTAND_MEDIA,
        summary: "Understand supported visual media, voice, and audio from chat context.",
        when_to_use: "Use when the latest user message asks about an image, supported sticker, animation, video, video note, voice, audio, or media document, including what is shown or what is said.",
        result: "Returns visual description for images and video, transcription for voice and audio, and both together for video. A missing audio track is an explicit note rather than a visual failure. Partial modality failures, unsupported media, missing references, and Telegram's permanent oversized-file download limit are returned with stable retryability.",
        continuation: ToolContinuation::RequiresFollowup,
        args: VISION_IMAGE_ARGS,
    },
    ToolSpec {
        name: STEP_CURRENCY_RATES,
        summary: "Fetch current fiat and crypto exchange rates.",
        when_to_use: "Use first when the latest user message asks for a current fiat or crypto rate. Add web_search only when the user also needs external context, causes, comparison, or verification that this specialized live tool does not provide.",
        result: "Sends the rates table to the chat as the reply; the turn needs no further text unless the user also asked something else.",
        continuation: ToolContinuation::MayTerminateOnSuccess,
        args: CURRENCY_RATES_ARGS,
    },
    ToolSpec {
        name: STEP_WEB_SEARCH,
        summary: "Search the web for current, changeable, or uncertain external facts.",
        when_to_use: "Search when current or uncertain external facts need verification. If the task refers to a specific URL in current or earlier messages, FIRST read that exact URL with crawl_url; search snippets cannot verify what that page says. Use search afterwards for independent evidence. Prefer specialized tools for rates and similar live data. Skip search for ordinary conversation.",
        result: "Returns search results with source titles, snippets, and links. Follow promising links with crawl_url when snippets are not enough.",
        continuation: ToolContinuation::RequiresFollowup,
        args: WEB_SEARCH_ARGS,
    },
    ToolSpec {
        name: STEP_CRAWL_URL,
        summary: "Fetch and extract readable text from a URL.",
        when_to_use: "Use FIRST when checking, summarizing or quoting a specific page, including a URL from earlier messages referred to as this, that link or check above. Resolve the URL from chat context or history tools. Do not replace reading that page with a general search.",
        result: "Returns the content of the exact page. If unavailable, state that limitation and use web_search for other evidence.",
        continuation: ToolContinuation::RequiresFollowup,
        args: CRAWL_URL_ARGS,
    },
    ToolSpec {
        name: STEP_HISTORY_SEARCH,
        summary: "Search earlier messages in THIS chat by keywords.",
        when_to_use: "Use to ground on what was said before — recall references, in-jokes, decisions, names, or context the user implies from past conversation.",
        result: "Returns matching past messages (sender, time, text).",
        continuation: ToolContinuation::RequiresFollowup,
        args: HISTORY_SEARCH_ARGS,
    },
    ToolSpec {
        name: STEP_MEMORY_SEARCH,
        summary: "Search long-term memory for facts about the user or chat.",
        when_to_use: "Use to personalize or ground on durable facts (preferences, identity, ongoing topics) the bot has remembered.",
        result: "Returns relevant remembered facts and recent episode summaries.",
        continuation: ToolContinuation::RequiresFollowup,
        args: MEMORY_SEARCH_ARGS,
    },
    ToolSpec {
        name: STEP_YOUTUBE_SUMMARY,
        summary: "Read a YouTube video: its details, summary and transcript.",
        when_to_use: "Use when the latest user message asks about a YouTube video: what it says, who made it, when it came out, how long or popular it is, its chapters or comments. Use it instead of crawl_url for YouTube links.",
        result: "Returns info (title, channel, date, duration, counts, description, chapters), a summary with timecodes and the transcript. notes name what is missing or incomplete.",
        continuation: ToolContinuation::RequiresFollowup,
        args: YOUTUBE_SUMMARY_ARGS,
    },
    ToolSpec {
        name: STEP_YOUTUBE_SEARCH,
        summary: "Search YouTube for videos.",
        when_to_use: "Use when the latest user message asks to find a video, or names a video without a link. To tell what a found video says, call youtube_summary with its url.",
        result: "Returns up to 5 videos with title, channel, duration and url. Give the user the links exactly as returned.",
        continuation: ToolContinuation::RequiresFollowup,
        args: YOUTUBE_SEARCH_ARGS,
    },
    ToolSpec {
        name: STEP_QUEUE_STATUS,
        summary: "Check the image-generation queue state.",
        when_to_use: "Use when the latest user message asks about queue position, current load, or wait time for image generation.",
        result: "Returns queue depth, active jobs, and estimated wait time.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[],
    },
    ToolSpec {
        name: STEP_CANCEL_DRAWING,
        summary: "Cancel the user's active or queued image-generation jobs.",
        when_to_use: "Use when the latest user message asks to stop, cancel, or discard pending image generation.",
        result: "Cancels active jobs for the requesting user in the current chat.",
        continuation: ToolContinuation::RequiresFollowup,
        args: &[],
    },
    ToolSpec {
        name: STEP_TRANSLATE_TEXT,
        summary: "Translate text into a target language.",
        when_to_use: "Use when the latest user message asks to translate a word, phrase, sentence, or passage.",
        result: "Returns the translated text with language information.",
        continuation: ToolContinuation::RequiresFollowup,
        args: TRANSLATE_TEXT_ARGS,
    },
    ToolSpec {
        name: STEP_CHAT_HISTORY_SUMMARY,
        summary: "Summarize recent conversation history for the current chat or Telegram thread.",
        when_to_use: "Use when the latest user message asks what people discussed, what happened recently, or asks for a recap of the last day, hours, or messages.",
        result: "Returns a saved summary with event bullets and an artistic recap of actors and events.",
        continuation: ToolContinuation::RequiresFollowup,
        args: CHAT_HISTORY_SUMMARY_ARGS,
    },
    ToolSpec {
        name: STEP_RUN_PYTHON,
        summary: "Run a Python script in a disposable sandbox without network access and send the files it creates to the chat.",
        when_to_use: "Use for charts, plots, diagrams, floor plans, tables, file conversion, audio and video processing, data analysis and exact calculations, including data from chat files or from web_search and crawl_url results. To change an earlier chart or file, take the code of that earlier run_python call from the history and change only what the user asked for.",
        result: "Returns the exit status, stdout, stderr and the files in /home. Files stay in /home for 60 seconds after the last call and at most 5 minutes, so the next call can use them. When the script succeeds, the files it created or changed (or only the files in send_files) are sent to the chat; after a delivery, reply briefly and do not describe the file again. On an error, fix the code and run it again.",
        continuation: ToolContinuation::RequiresFollowup,
        args: RUN_PYTHON_ARGS,
    },
];

#[must_use]
pub fn alternative_dialog_tools() -> Vec<ToolSpec> {
    ALTERNATIVE_DIALOG_TOOL_CATALOG.to_vec()
}

/// Tools exposed only to the reasoning agent (via an explicit allow-list), not to
/// the conversational model. Kept in the catalog so the agent can resolve their
/// schemas, but filtered out of the conversational tool list.
pub const AGENT_ONLY_TOOL_NAMES: &[&str] = &[];

#[must_use]
pub fn alternative_dialog_tool_names() -> Vec<&'static str> {
    ALTERNATIVE_DIALOG_TOOL_CATALOG
        .iter()
        .map(|spec| spec.name)
        .filter(|name| !AGENT_ONLY_TOOL_NAMES.contains(name))
        .collect()
}

#[must_use]
pub fn dialog_tool_continuation(name: &str) -> Option<ToolContinuation> {
    ALTERNATIVE_DIALOG_TOOL_CATALOG
        .iter()
        .copied()
        .chain([SESSION_SEND_MESSAGE_SPEC, SESSION_REACT_TO_MESSAGE_SPEC])
        .find(|spec| spec.name.eq_ignore_ascii_case(name.trim()))
        .map(|spec| spec.continuation)
}

/// Serialize only arguments declared by the selected native tool schema.
#[must_use]
pub fn tool_call_arguments(step: &ToolStep) -> Value {
    let spec = ALTERNATIVE_DIALOG_TOOL_CATALOG
        .iter()
        .copied()
        .chain([SESSION_SEND_MESSAGE_SPEC, SESSION_REACT_TO_MESSAGE_SPEC])
        .find(|spec| spec.name.eq_ignore_ascii_case(step.step.trim()));
    let mut arguments = serde_json::to_value(step).unwrap_or_else(|_| serde_json::json!({}));
    if let Some(object) = arguments.as_object_mut() {
        object.retain(|name, _| {
            spec.is_some_and(|spec| spec.args.iter().any(|arg| arg.name == name))
        });
    }
    arguments
}

/// Return whether a tool call should be omitted from dialog history.
#[must_use]
pub fn is_dialog_history_noise_tool_call_name(name: &str) -> bool {
    let name = name.trim();
    name.eq_ignore_ascii_case(STEP_TRANSLATE_TEXT)
        || name.eq_ignore_ascii_case(STEP_CHAT_HISTORY_SUMMARY)
        // Session mechanics: a sent message is already real history, and a
        // reaction result carries nothing worth re-reading next turn.
        || name.eq_ignore_ascii_case(STEP_SEND_MESSAGE)
        || name.eq_ignore_ascii_case(STEP_REACT_TO_MESSAGE)
}

#[must_use]
pub fn filter_dialog_tool_calls_for_history(
    calls: &[openplotva_core::ToolCall],
) -> Vec<openplotva_core::ToolCall> {
    openplotva_core::filter_non_terminator_tool_calls(calls)
        .into_iter()
        .filter(|call| !is_dialog_history_noise_tool_call_name(&call.name))
        .collect()
}

/// OpenAI-compatible chat-completion tool definition used by AIFarm.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ChatCompletionTool {
    /// Tool type, always `function`.
    #[serde(rename = "type")]
    pub tool_type: String,
    /// Function schema.
    pub function: ChatCompletionFunction,
}

/// OpenAI-compatible chat-completion function definition.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ChatCompletionFunction {
    /// Function name.
    pub name: String,
    /// Function description.
    pub description: String,
    /// JSON-schema parameter object.
    pub parameters: Value,
}

#[must_use]
pub fn chat_completion_tools_for_names(names: &[&str]) -> Vec<ChatCompletionTool> {
    chat_completion_tools_for_specs(
        &ALTERNATIVE_DIALOG_TOOL_CATALOG
            .iter()
            .filter(|spec| names.contains(&spec.name))
            .copied()
            .collect::<Vec<_>>(),
    )
}

/// Build native tool definitions from explicit specs — the session engine
/// uses this to add its own tools without putting them in the shared catalog.
#[must_use]
pub fn chat_completion_tools_for_specs(specs: &[ToolSpec]) -> Vec<ChatCompletionTool> {
    specs
        .iter()
        .map(|spec| ChatCompletionTool {
            tool_type: "function".to_owned(),
            function: ChatCompletionFunction {
                name: spec.name.to_owned(),
                description: join_tool_description(spec),
                parameters: tool_parameters_schema(spec),
            },
        })
        .collect()
}

/// Emoji the `react_to_message` tool may set: the Bot API bot-reaction list
/// minus the service ones (👀 queued, ✍ generating, 🤔 failure) so a semantic
/// reaction can never be mistaken for a lifecycle signal. Must stay in sync
/// with the list embedded in [`SESSION_REACT_TO_MESSAGE_SPEC`].
pub const SESSION_REACTION_ALLOWED_EMOJI: &[&str] = &[
    "❤",
    "👍",
    "👎",
    "🔥",
    "🥰",
    "👏",
    "😁",
    "🤯",
    "😱",
    "🤬",
    "😢",
    "🎉",
    "🤩",
    "🤮",
    "💩",
    "🙏",
    "👌",
    "🕊",
    "🤡",
    "🥱",
    "🥴",
    "😍",
    "🐳",
    "❤‍🔥",
    "🌚",
    "🌭",
    "💯",
    "🤣",
    "⚡",
    "🍌",
    "🏆",
    "💔",
    "🤨",
    "😐",
    "🍓",
    "🍾",
    "💋",
    "🖕",
    "😈",
    "😴",
    "😭",
    "🤓",
    "👻",
    "👨‍💻",
    "🎃",
    "🙈",
    "😇",
    "😨",
    "🤝",
    "🤗",
    "🫡",
    "🎅",
    "🎄",
    "☃",
    "💅",
    "🤪",
    "🗿",
    "🆒",
    "💘",
    "🙉",
    "🦄",
    "😘",
    "💊",
    "🙊",
    "😎",
    "👾",
    "🤷‍♂",
    "🤷",
    "🤷‍♀",
    "😡",
];

/// `send_message` spec, injected by the session engine only.
pub const SESSION_SEND_MESSAGE_SPEC: ToolSpec = ToolSpec {
    name: STEP_SEND_MESSAGE,
    summary: "Send an intermediate chat reply before continuing work, optionally replying to a retained message.",
    when_to_use: "Use it for a short heads-up before slow work (a search, reading pages), or to \
                  split a long reply into several messages sent back to back. Plain assistant \
                  text WITHOUT tool calls always ends your turn — call send_message when you \
                  intend to continue working or writing afterwards. Never repeat a message you \
                  already sent this turn. A simple answer or acknowledgment needs plain assistant text, not this tool.",
    result: "Delivers the message immediately; returns ok, or an error when the per-turn message \
             limit is reached or the text is empty after sanitization. Already delivered text \
             returns success without another send; an unavailable optional quote is omitted.",
    continuation: ToolContinuation::ExplicitIntermediate,
    args: &[
        ToolArgSpec {
            name: "message_id",
            required: false,
            description: "Target message ID in this chat; defaults to the original request.",
        },
        ToolArgSpec {
            name: "quote",
            required: false,
            description: "Exact substring of the target message, at most 1024 characters.",
        },
        ToolArgSpec {
            name: "text",
            required: true,
            description: "Message text (Telegram HTML, same format as your normal replies).",
        },
    ],
};

/// `react_to_message` spec, injected by the session engine only.
pub const SESSION_REACT_TO_MESSAGE_SPEC: ToolSpec = ToolSpec {
    name: STEP_REACT_TO_MESSAGE,
    summary: "Set one emoji reaction on a chat message — usually the message you are answering, \
              or another message visible in the conversation.",
    when_to_use: "A semantic, occasional gesture: react when an emoji genuinely fits the message \
                  (something funny, impressive, sad, or deserving a thumbs-up). Do not overuse \
                  it. Exactly ONE emoji per message, and there is no point calling this more \
                  than once for the same message — a new reaction only replaces the previous \
                  one. Allowed emoji (nothing else is accepted): ❤ 👍 👎 🔥 🥰 👏 😁 🤯 😱 🤬 😢 \
                  🎉 🤩 🤮 💩 🙏 👌 🕊 🤡 🥱 🥴 😍 🐳 ❤‍🔥 🌚 🌭 💯 🤣 ⚡ 🍌 🏆 💔 🤨 😐 🍓 🍾 💋 \
                  🖕 😈 😴 😭 🤓 👻 👨‍💻 🎃 🙈 😇 😨 🤝 🤗 🫡 🎅 🎄 ☃ 💅 🤪 🗿 🆒 💘 🙉 🦄 😘 💊 \
                  🙊 😎 👾 🤷‍♂ 🤷 🤷‍♀ 😡",
    result: "Sets the reaction; returns ok, or an error for a disallowed emoji or a message you \
             already reacted to this turn. Accompanying text becomes your final reply only \
             when every tool call in the batch is react_to_message. Text beside a mixed batch \
             is not delivered; use send_message for an intermediate message.",
    continuation: ToolContinuation::Sidecar,
    args: &[
        ToolArgSpec {
            name: "chat_id",
            required: true,
            description: "Chat id of the target message (the current chat).",
        },
        ToolArgSpec {
            name: "thread_id",
            required: false,
            description: "Forum thread id, when the chat uses topics.",
        },
        ToolArgSpec {
            name: "message_id",
            required: true,
            description: "Id of the message to react to.",
        },
        ToolArgSpec {
            name: "emoji",
            required: true,
            description: "One emoji from the allowed list.",
        },
    ],
};

fn join_tool_description(spec: &ToolSpec) -> String {
    let mut parts = Vec::with_capacity(3);
    if !spec.summary.trim().is_empty() {
        parts.push(spec.summary.trim().to_owned());
    }
    if !spec.when_to_use.trim().is_empty() {
        parts.push(format!("When to use: {}", spec.when_to_use.trim()));
    }
    if !spec.result.trim().is_empty() {
        parts.push(format!("Result: {}", spec.result.trim()));
    }
    parts.join(" ")
}

fn tool_parameters_schema(spec: &ToolSpec) -> Value {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for arg in spec.args {
        properties.insert(arg.name.to_owned(), tool_argument_schema(arg));
        if arg.required {
            required.push(Value::String(arg.name.to_owned()));
        }
    }

    let mut schema = Map::new();
    schema.insert("type".to_owned(), Value::String("object".to_owned()));
    schema.insert("additionalProperties".to_owned(), Value::Bool(false));
    schema.insert("properties".to_owned(), Value::Object(properties));
    if !required.is_empty() {
        schema.insert("required".to_owned(), Value::Array(required));
    }
    Value::Object(schema)
}

fn tool_argument_schema(arg: &ToolArgSpec) -> Value {
    let mut schema = Map::new();
    match arg.name {
        "message_ids" => {
            schema.extend(
                serde_json::from_value::<Map<String, Value>>(
                    json!({"type":"array","items":{"type":"integer"},"maxItems":20}),
                )
                .expect("static schema"),
            );
        }
        "author_id" | "card_id" | "job_id" | "message_id" => {
            schema.insert("type".into(), json!("integer"));
        }
        "final_reply" | "gift" | "comments" => {
            schema.insert("type".into(), json!("boolean"));
        }
        "file_ids" => {
            schema.insert("type".to_owned(), Value::String("array".to_owned()));
            schema.insert(
                "items".to_owned(),
                json!({"type": "string", "minLength": 1}),
            );
            schema.insert(
                "maxItems".to_owned(),
                Value::from(openplotva_core::MAX_IMAGE_EDIT_SOURCE_IMAGES),
            );
        }
        "send_files" => {
            schema.insert("type".to_owned(), Value::String("array".to_owned()));
            schema.insert(
                "items".to_owned(),
                json!({"type": "string", "minLength": 1}),
            );
            schema.insert("maxItems".to_owned(), Value::from(MAX_SEND_FILES));
        }
        "hours" => {
            schema.insert("type".to_owned(), Value::String("integer".to_owned()));
            schema.insert("minimum".to_owned(), Value::from(1));
            schema.insert("maximum".to_owned(), Value::from(24));
        }
        "message_count" => {
            schema.insert("type".to_owned(), Value::String("integer".to_owned()));
            schema.insert("minimum".to_owned(), Value::from(1));
            schema.insert("maximum".to_owned(), Value::from(500));
        }
        _ => {
            schema.insert("type".to_owned(), Value::String("string".to_owned()));
            if arg.required {
                schema.insert("minLength".to_owned(), Value::from(1));
            }
        }
    }
    match arg.name {
        "emoji" => {
            schema.insert("enum".to_owned(), json!(SESSION_REACTION_ALLOWED_EMOJI));
        }
        "memory_scope" => {
            schema.insert("enum".to_owned(), json!(["self", "chat", "self_global"]));
        }
        "action" => {
            schema.insert("enum".to_owned(), json!(["remember", "update", "forget"]));
        }
        "scope" => {
            schema.insert("enum".to_owned(), json!(["thread", "chat"]));
        }
        "window" => {
            schema.insert(
                "enum".to_owned(),
                json!(["day", "hours", "messages", "since"]),
            );
        }
        "orientation" => {
            schema.insert("enum".to_owned(), json!(["landscape", "portrait"]));
        }
        "quality" => {
            schema.insert("enum".to_owned(), json!(["standard", "high"]));
        }
        _ => {}
    }
    if !arg.description.trim().is_empty() {
        schema.insert(
            "description".to_owned(),
            Value::String(arg.description.trim().to_owned()),
        );
    }
    Value::Object(schema)
}

#[must_use]
pub fn sanitize_tool_text(value: &str) -> String {
    let mut cleaned = value.trim();
    if cleaned.is_empty() {
        return String::new();
    }
    let mut cut_at = None;
    for marker in TOOL_PROTOCOL_ARTIFACT_MARKERS {
        if let Some(idx) = cleaned.find(marker)
            && cut_at.is_none_or(|prev| idx < prev)
        {
            cut_at = Some(idx);
        }
    }
    if let Some(idx) = cut_at {
        cleaned = cleaned[..idx].trim();
        return trim_protocol_boundary_suffix(cleaned);
    }
    cleaned.to_owned()
}

#[must_use]
pub fn sanitize_final_text(value: &str) -> String {
    sanitize_assistant_text(value).text
}

/// Provider-visible assistant text after known reasoning and message protocol
/// scaffolding has been removed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SanitizedAssistantText {
    /// Text that may be shown to the user.
    pub text: String,
    /// Whether known model protocol scaffolding was removed.
    pub removed_scaffolding: bool,
    /// Whether an ambiguous protocol fragment remained.
    pub residual_protocol: bool,
    /// Whether the text was recovered from an explicit answer envelope
    /// (`<answer>…</answer>`) that the model wrapped around its reply.
    pub answer_envelope: bool,
}

/// Extract only user-visible assistant text. This deliberately recognizes a
/// small protocol vocabulary instead of treating arbitrary HTML as model
/// metadata.
#[must_use]
pub fn sanitize_assistant_text(value: &str) -> SanitizedAssistantText {
    let raw = value.trim();
    if raw.is_empty() {
        return SanitizedAssistantText::default();
    }
    let decoded = unescape_xmlish(raw);
    let original = if decoded.trim() != raw && starts_with_known_protocol(decoded.trim()) {
        decoded.trim()
    } else {
        raw
    };

    let channel_stripped = strip_reasoning_channels(original);
    let mut cleaned = channel_stripped.trim().to_owned();
    let mut removed = cleaned != original;

    while let Some((rest, did_remove, malformed)) = strip_one_leading_reasoning_block(&cleaned) {
        removed |= did_remove;
        if malformed {
            return SanitizedAssistantText {
                removed_scaffolding: true,
                residual_protocol: true,
                ..SanitizedAssistantText::default()
            };
        }
        cleaned = rest;
    }

    if cleaned.is_empty() || has_leading_plain_context_message(&cleaned) {
        return SanitizedAssistantText {
            removed_scaffolding: removed || !original.is_empty(),
            ..SanitizedAssistantText::default()
        };
    }

    if starts_with_xml_tag(&cleaned.to_ascii_lowercase(), "assist_message") {
        return SanitizedAssistantText {
            removed_scaffolding: true,
            ..SanitizedAssistantText::default()
        };
    }

    let (without_context, context_removed, context_malformed) =
        strip_leading_user_context_envelopes(&cleaned);
    removed |= context_removed;
    if context_malformed {
        return SanitizedAssistantText {
            removed_scaffolding: true,
            residual_protocol: true,
            ..SanitizedAssistantText::default()
        };
    }
    cleaned = without_context;

    let without_model_notes = strip_known_model_meta_notes(&cleaned);
    removed |= without_model_notes != cleaned;
    cleaned = without_model_notes;

    let (without_reasoning, reasoning_removed, reasoning_malformed) =
        strip_closed_reasoning_blocks(&cleaned);
    removed |= reasoning_removed;
    if reasoning_malformed {
        return SanitizedAssistantText {
            removed_scaffolding: true,
            residual_protocol: true,
            ..SanitizedAssistantText::default()
        };
    }
    cleaned = without_reasoning;

    let mut answer_envelope = false;
    if let Some(inner) = extract_answer_envelope(&cleaned) {
        cleaned = inner;
        removed = true;
        answer_envelope = true;
    }

    if cleaned.is_empty() {
        return SanitizedAssistantText {
            removed_scaffolding: removed,
            answer_envelope,
            ..SanitizedAssistantText::default()
        };
    }

    if starts_with_message_scaffolding(&cleaned) {
        let text = extract_protocol_text_bodies(&cleaned);
        return SanitizedAssistantText {
            residual_protocol: text.is_none(),
            text: text.unwrap_or_default(),
            removed_scaffolding: true,
            answer_envelope,
        };
    }

    let cleaned = sanitize_tool_text(&cleaned);
    let residual_protocol = reply_has_residual_leak(&cleaned);
    SanitizedAssistantText {
        text: if residual_protocol {
            String::new()
        } else {
            cleaned
        },
        removed_scaffolding: removed,
        residual_protocol,
        answer_envelope,
    }
}

const REASONING_BLOCK_TAGS: &[&str] = &[
    "think",
    "thought",
    "thinking",
    "reasoning",
    "analysis",
    "eigen_thought",
    "scratchpad",
];

// Block-form reasoning (opening a line or spanning lines) is removed wherever
// the model put it; unclosed block-form is a reasoning dump. An inline mention
// such as "в <think> теги" or "<think>x</think> — это тег" is prose and stays.
// A closing tag with no opening one ends a reasoning run that started at the
// top of the content; the reply is what follows it.
fn strip_closed_reasoning_blocks(value: &str) -> (String, bool, bool) {
    let mut cleaned = value.to_owned();
    let mut removed = false;
    let mut from = 0;
    loop {
        // Offsets of the masked copy map 1:1 onto `cleaned`; markup quoted
        // inside code is an example and stays.
        let lower = leak_guard::mask_code_spans(&cleaned).to_ascii_lowercase();
        let next_open = next_reasoning_block_open(&lower, from);
        if let Some(close_end) =
            orphan_reasoning_close_end(&lower, from, next_open.map(|(at, _)| at))
        {
            cleaned.replace_range(..close_end, "");
            if cleaned.trim().is_empty() {
                return (String::new(), true, true);
            }
            removed = true;
            from = 0;
            continue;
        }
        let Some((open, tag)) = next_open else {
            return (cleaned.trim().to_owned(), removed, false);
        };
        let Some(open_end) = lower[open..].find('>').map(|idx| open + idx + 1) else {
            return (cleaned.trim().to_owned(), removed, false);
        };
        let opens_line = lower[..open]
            .rsplit('\n')
            .next()
            .is_some_and(|prefix| prefix.trim().is_empty());
        let close = format!("</{tag}>");
        if let Some(close_start) = lower[open_end..].find(&close).map(|idx| open_end + idx) {
            if opens_line || lower[open_end..close_start].contains('\n') {
                cleaned.replace_range(open..close_start + close.len(), "");
                removed = true;
                from = open;
            } else {
                from = close_start + close.len();
            }
            continue;
        }
        let block_form = lower[open_end..]
            .chars()
            .next()
            .is_none_or(|ch| ch == '\n' || ch == '\r');
        if opens_line && block_form {
            return (String::new(), true, true);
        }
        from = open_end;
    }
}

fn next_reasoning_block_open(lower: &str, from: usize) -> Option<(usize, &'static str)> {
    let mut best: Option<(usize, &'static str)> = None;
    for tag in REASONING_BLOCK_TAGS {
        let mut search = from;
        while let Some(rel) = lower[search..].find('<') {
            let at = search + rel;
            if starts_with_xml_tag(&lower[at..], tag) {
                if best.is_none_or(|(prev, _)| at < prev) {
                    best = Some((at, tag));
                }
                break;
            }
            search = at + 1;
        }
    }
    best
}

// Only a close tag that ends its line closes a reasoning run; one mentioned
// mid-sentence is prose about the tag.
fn orphan_reasoning_close_end(lower: &str, from: usize, next_open: Option<usize>) -> Option<usize> {
    let limit = next_open.unwrap_or(lower.len());
    let mut best: Option<usize> = None;
    for tag in REASONING_BLOCK_TAGS {
        let close = format!("</{tag}>");
        let mut search = from;
        while let Some(rel) = lower[search..limit].find(&close) {
            let end = search + rel + close.len();
            search = end;
            let ends_line = lower[end..]
                .chars()
                .next()
                .is_none_or(|ch| ch == '\n' || ch == '\r');
            if ends_line {
                if best.is_none_or(|prev| end < prev) {
                    best = Some(end);
                }
                break;
            }
        }
    }
    best
}

/// How deep a reply may nest the transcript envelope before we stop unwrapping it.
const TRANSCRIPT_ENVELOPE_MAX_DEPTH: usize = 3;

/// The transcript element a reply is wrapped in, when the reply opens with one. Siblings
/// outside it (`<attach_id>`, a second element) mean copied context rather than a reply
/// wearing the shape it was handed, so those keep their leak verdict.
fn transcript_envelope_element(trimmed: &str) -> Option<&'static str> {
    let lower = trimmed.to_ascii_lowercase();
    if starts_with_xml_tag(&lower, "last_message") {
        return Some("last_message");
    }
    let opens_message = starts_with_xml_tag(&lower, "message")
        && lower.split_once('>').is_some_and(|(open, _)| {
            ["id=", "thread_id=", "timestamp="]
                .iter()
                .any(|attr| open.contains(attr))
        });
    opens_message.then_some("message")
}

/// Where the element opened at the start of `lower` closes, counting nesting. Two entries
/// in a row therefore close at the first tag and leave the second outside, which is what
/// tells a copied transcript from a single reply wrapped in one element.
fn matching_close(lower: &str, element: &str, open_end: usize) -> Option<usize> {
    let open_tag = format!("<{element}");
    let close_tag = format!("</{element}>");
    let mut depth = 1usize;
    let mut at = open_end;
    while at < lower.len() {
        let next_open = lower[at..]
            .match_indices(open_tag.as_str())
            .map(|(offset, _)| at + offset)
            .find(|start| {
                lower[start + open_tag.len()..].starts_with([' ', '\t', '\r', '\n', '>', '/'])
            });
        let next_close = lower[at..].find(close_tag.as_str()).map(|off| at + off);
        match (next_open, next_close) {
            (Some(open), Some(close)) if open < close => {
                depth += 1;
                at = open + open_tag.len();
            }
            (_, Some(close)) => {
                depth -= 1;
                if depth == 0 {
                    return Some(close);
                }
                at = close + close_tag.len();
            }
            _ => return None,
        }
    }
    None
}

/// The reply the model wrapped in the prompt's own history element.
///
/// Models continue in the shape they were handed: with `<last_message><message …>` as the
/// last thing before the generation point, the answer comes back inside that element. The
/// body is returned as-is so the caller can judge it — an actual transcript copy is still
/// caught by the leak guard, and a tool call inside it still has to be parsed.
fn unwrap_transcript_envelope(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let element = transcript_envelope_element(trimmed)?;
    let open_end = trimmed.find('>')? + 1;
    let close = format!("</{element}>");
    let lower = trimmed.to_ascii_lowercase();
    let (body_end, close_len) = matching_close(&lower, element, open_end)
        .map_or((trimmed.len(), 0), |at| (at, close.len()));
    // Only a reply that is nothing but the envelope was wrapped; prose or code after the
    // closing tag means the transcript was narrated next to an answer.
    if !trimmed[(body_end + close_len).min(trimmed.len())..]
        .trim()
        .is_empty()
    {
        return None;
    }
    let body = trimmed[open_end..body_end].trim();
    if body.is_empty() {
        return None;
    }
    // `<text>` carries the reply; without it the element body is the reply, minus the
    // scaffolding elements that describe the message rather than say anything.
    let inner =
        extract_protocol_text_bodies(body).unwrap_or_else(|| strip_transcript_scaffolding(body));
    let inner = inner.trim();
    if inner.is_empty() || inner == trimmed {
        return None;
    }
    Some(inner.to_owned())
}

/// Drop the elements that describe a history entry (`<user>`, `<message_type>`, …) and keep
/// what the model actually wrote.
fn strip_transcript_scaffolding(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    let mut rest = body;
    while let Some(open) = rest.find('<') {
        out.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('>') else {
            // Unterminated markup is kept verbatim, once: everything before it is already
            // in `out`, so the trailing push must start at the stray tag.
            rest = &rest[open..];
            break;
        };
        let tag = &rest[open..open + close + 1];
        let name = xmlish_tool_tag_name(tag);
        let name = name.trim_start_matches('/');
        if matches!(
            name,
            "user" | "message_type" | "reply_to" | "reply_to_id" | "attach_id" | "sender"
        ) {
            let closing = format!("</{name}>");
            let after_open = open + close + 1;
            let skip_to = index_fold(&rest[after_open..], &closing)
                .map_or(after_open, |at| after_open + at + closing.len());
            rest = &rest[skip_to..];
            continue;
        }
        out.push_str(tag);
        rest = &rest[open + close + 1..];
    }
    out.push_str(rest);
    out
}

const ANSWER_ENVELOPE_TAGS: &[&str] = &["answer", "final_answer", "final_response", "response"];

// The model sometimes wraps its reply in an explicit answer element next to a
// self-review; only the last envelope's body is the reply. An envelope quoted
// inside code is an example, not a wrapper.
fn extract_answer_envelope(value: &str) -> Option<String> {
    let lower = leak_guard::mask_code_spans(value).to_ascii_lowercase();
    let mut best: Option<(usize, &str)> = None;
    for tag in ANSWER_ENVELOPE_TAGS {
        let mut search = 0;
        while let Some(rel) = lower[search..].find('<') {
            let at = search + rel;
            // Only an element that opens a line is a wrapper; one mentioned
            // mid-sentence is prose about the format.
            let opens_line = lower[..at]
                .rsplit('\n')
                .next()
                .is_some_and(|prefix| prefix.trim().is_empty());
            if opens_line
                && starts_with_xml_tag(&lower[at..], tag)
                && best.is_none_or(|(prev, _)| at > prev)
            {
                best = Some((at, tag));
            }
            search = at + 1;
        }
    }
    let (open, tag) = best?;
    let open_end = lower[open..].find('>')? + open + 1;
    let close = format!("</{tag}>");
    let close_start = lower[open_end..]
        .find(&close)
        .map_or(value.len(), |idx| open_end + idx);
    let inner = value[open_end..close_start].trim();
    if inner.is_empty() {
        return None;
    }
    if inner.to_ascii_lowercase().contains("<text>") {
        return extract_protocol_text_bodies(inner);
    }
    Some(inner.to_owned())
}

fn starts_with_known_protocol(value: &str) -> bool {
    let lower = value.trim_start().to_ascii_lowercase();
    [
        "<|channel",
        "<channel|",
        "<type:",
        "<tool_call",
        "<|tool_call",
        "<tool_result",
        "<tool_use",
        "<use_tool",
        "<call_tool",
        "<invoke",
        "<action_call",
        "<function_call",
    ]
    .into_iter()
    .any(|prefix| lower.starts_with(prefix))
        || [
            "thought",
            "analysis",
            "eigen_thought",
            "message",
            "last_message",
            "chat_context",
            "reference_context",
            "attach_id",
            "call",
            "assist_message",
            "assistant_message",
            "assistants_message",
            "reply",
            "assistant",
            "message_type",
            "text",
        ]
        .into_iter()
        .any(|tag| starts_with_xml_tag(&lower, tag))
}

fn strip_one_leading_reasoning_block(value: &str) -> Option<(String, bool, bool)> {
    let trimmed = value.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    let tag = ["thought", "analysis", "eigen_thought"]
        .into_iter()
        .find(|tag| starts_with_xml_tag(&lower, tag))?;
    let open_end = trimmed.find('>')? + 1;
    let close = format!("</{tag}>");
    let Some(close_start) = lower[open_end..].find(&close).map(|idx| open_end + idx) else {
        return Some((String::new(), true, true));
    };
    let rest = trimmed[close_start + close.len()..].trim_start().to_owned();
    Some((rest, true, false))
}

fn strip_leading_user_context_envelopes(value: &str) -> (String, bool, bool) {
    let mut cleaned = value.trim().to_owned();
    let mut removed = false;
    loop {
        let lower = cleaned.to_ascii_lowercase();
        let tag = if starts_with_xml_tag(&lower, "message") {
            "message"
        } else if starts_with_xml_tag(&lower, "last_message") {
            "last_message"
        } else if starts_with_xml_tag(&lower, "chat_context") {
            "chat_context"
        } else if starts_with_xml_tag(&lower, "reference_context") {
            "reference_context"
        } else {
            return (cleaned, removed, false);
        };
        let close = format!("</{tag}>");
        let Some(end) = lower.find(&close) else {
            return (String::new(), true, true);
        };
        cleaned = cleaned[end + close.len()..].trim_start().to_owned();
        removed = true;
    }
}

fn starts_with_xml_tag(value: &str, tag: &str) -> bool {
    let prefix = format!("<{tag}");
    let Some(rest) = value.strip_prefix(&prefix) else {
        return false;
    };
    rest.chars()
        .next()
        .is_some_and(|ch| matches!(ch, '>' | '/') || ch.is_whitespace())
}

fn starts_with_message_scaffolding(value: &str) -> bool {
    let lower = value.trim_start().to_ascii_lowercase();
    [
        "assistant_message",
        "assistants_message",
        "reply",
        "assistant",
        "message_type",
        "text",
    ]
    .into_iter()
    .any(|tag| starts_with_xml_tag(&lower, tag))
}

fn extract_protocol_text_bodies(value: &str) -> Option<String> {
    let lower = value.to_ascii_lowercase();
    let mut from = 0;
    let mut bodies = Vec::new();
    while let Some(relative_open) = lower[from..].find("<text>") {
        let body_start = from + relative_open + "<text>".len();
        if let Some(relative_close) = lower[body_start..].find("</text>") {
            let body_end = body_start + relative_close;
            let body = value[body_start..body_end].trim();
            if !body.is_empty() {
                bodies.push(body.to_owned());
            }
            from = body_end + "</text>".len();
            continue;
        }
        let body = value[body_start..].trim();
        if !body.is_empty() && !body.contains('<') {
            bodies.push(body.to_owned());
        }
        break;
    }
    (!bodies.is_empty()).then(|| bodies.join("\n\n"))
}

fn strip_known_model_meta_notes(value: &str) -> String {
    let mut removed = false;
    let mut cleaned = String::with_capacity(value.len());
    for segment in value.split_inclusive("\n\n") {
        let paragraph = segment.strip_suffix("\n\n").unwrap_or(segment).trim();
        let lower = paragraph.to_ascii_lowercase();
        let is_model_note = lower.starts_with("(note:")
            && lower.ends_with(')')
            && [
                "tool response",
                "tool call",
                "persona rules",
                "simulated restriction",
            ]
            .into_iter()
            .any(|marker| lower.contains(marker));
        if is_model_note {
            removed = true;
        } else {
            cleaned.push_str(segment);
        }
    }
    if removed {
        cleaned.trim().to_owned()
    } else {
        value.to_owned()
    }
}

#[must_use]
pub fn has_leading_context_message(value: &str) -> bool {
    let cleaned = sanitize_tool_text(value);
    let cleaned = cleaned.trim();
    let lower = cleaned.to_ascii_lowercase();
    starts_with_xml_tag(&lower, "message")
        || starts_with_xml_tag(&lower, "attach_id")
        || starts_with_xml_tag(&lower, "assist_message")
        || starts_with_xml_tag(&lower, "assistant_message")
        || starts_with_xml_tag(&lower, "assistants_message")
        || starts_with_xml_tag(&lower, "last_message")
        || has_leading_plain_context_message(cleaned)
}

fn has_leading_plain_context_message(value: &str) -> bool {
    let cleaned = value.trim();
    has_prefix_fold(cleaned, "previous bot message")
        || has_prefix_fold(cleaned, "предыдущая реплика")
}

// Harmony/channel framing (qwen3.6, Gemma variants) labels its reasoning channel
// "thought"; when the framing collapses the label/reasoning leaks ahead of the answer.
const REASONING_CHANNEL_MARKERS: &[&str] =
    &["<|channel|>", "<|channel>", "<channel|>", "</|channel>"];

const REASONING_CHANNEL_LABELS: &[&str] = &["thought", "analysis", "commentary"];

const REPLY_LEAK_MARKERS: &[&str] = &[
    "wait, looking at the system rules",
    "(this is my mental scratchpad",
    "<|channel",
    "<channel|",
    "</|channel",
    "<think",
    "</think",
    "<|tool_call",
    "<tool_call",
    "<|tool_response",
    "<tool_response",
    "<tool_result",
    "<tool_use",
    "<use_tool",
    "<call_tool",
    "<invoke",
    "<action_call",
    "<action_calls",
    "<function_call",
    "<function_calls",
    "tool_request\n",
    "tool_result\n",
    "<chat_context",
    "<reference_context",
    "relevant memory (read-only",
    "<message id=",
    "<last_message",
    "<type:",
];

const REPLY_LEAK_TAGS: &[&str] = &[
    "thought",
    "analysis",
    "eigen_thought",
    "assist_message",
    "assistant_message",
    "assistants_message",
    "reply",
    "assistant",
    "message_type",
    "attach_id",
    "call",
    "tool_result",
    "tool_name",
    "tool_use",
    "use_tool",
    "call_tool",
    "invoke",
    "action",
    "action_call",
    "action_calls",
    "function_call",
    "function_calls",
];

#[must_use]
pub fn strip_reasoning_channels(content: &str) -> String {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut last_end: Option<usize> = None;
    for marker in REASONING_CHANNEL_MARKERS {
        let mut from = 0;
        while let Some(rel) = trimmed[from..].find(marker) {
            let end = from + rel + marker.len();
            last_end = Some(last_end.map_or(end, |prev| prev.max(end)));
            from = end;
        }
    }
    if let Some(end) = last_end {
        return strip_leading_channel_label(trimmed[end..].trim()).to_owned();
    }
    // A leading bare reasoning label with no answer channel is a reasoning-only leak.
    if strip_leading_channel_label(trimmed).len() != trimmed.len() {
        return String::new();
    }
    content.to_owned()
}

fn strip_leading_channel_label(value: &str) -> &str {
    let value = value.trim_start();
    for label in REASONING_CHANNEL_LABELS {
        let Some(head) = value.get(..label.len()) else {
            continue;
        };
        if head.eq_ignore_ascii_case(label) {
            let rest = &value[label.len()..];
            // Only when the label is on its own line — "thought" mid-reply stays.
            if rest.is_empty() || rest.starts_with('\n') || rest.starts_with('\r') {
                return rest.trim_start();
            }
        }
    }
    value
}

#[must_use]
pub fn reply_has_residual_leak(value: &str) -> bool {
    // Only a leak that *opens* the reply — a tag quoted mid-text is fine.
    let lower = value.trim_start().to_lowercase();
    let tool_envelope = serde_json::Deserializer::from_str(value)
        .into_iter::<Value>()
        .next()
        .is_some_and(|value| {
            value.is_ok_and(|value| {
                value
                    .get("tool")
                    .and_then(Value::as_str)
                    .is_some_and(is_known_step)
                    && value.get("ref").is_some()
                    && value.get("output").is_some()
            })
        });
    let outside_code = leak_guard::mask_code_spans(value).to_ascii_lowercase();
    let self_instruction = outside_code.lines().any(|line| {
        let line = line.trim_start_matches([' ', '\t', '(', '*']);
        let correction = line.starts_with("wait,") || line.starts_with("actually,");
        let self_rewrite = (line.contains("i should ")
            && ["just", "reformat", "re-format"]
                .iter()
                .any(|term| line.contains(term)))
            || (line.contains("let me ") && (line.contains("actual ") || line.contains("clean ")))
            || (line.contains("i see ")
                && (line.contains("system") || line.contains("logic loop")));
        let output_contract = [
            "response",
            "output",
            "format",
            "instruction",
            "system prompt",
            "normally",
            "logic loop",
        ]
        .iter()
        .any(|term| line.contains(term));
        (correction && self_rewrite && output_contract)
            || (line.starts_with("note:") && line.contains("i am simulating") && output_contract)
            || line.starts_with("final response construction:")
            || (line.starts_with("//")
                && line.contains("scratchpad")
                && line.contains("shouldn't be seen"))
    });
    let gemma_call_syntax = GEMMA_PROTOCOL_TOKENS
        .iter()
        .any(|token| value.contains(token))
        || outside_code.lines().any(|line| {
            let line = line.trim_start();
            let end = line.find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_');
            end.is_some_and(|end| {
                let tail = line[end..].trim_start();
                is_known_step(&line[..end])
                    && (tail.starts_with(['{', '('])
                        || tail.split_once(['=', ':']).is_some_and(|(key, _)| {
                            let key = key.trim_end();
                            !key.is_empty()
                                && key
                                    .chars()
                                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                        }))
            })
        });
    let compact_tool_result_leak = outside_code.lines().any(|line| {
        let Some(rest) = line.trim_start().strip_prefix("[tool:") else {
            return false;
        };
        let name_len = rest
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            .count();
        if name_len == 0 {
            return false;
        }
        let after_name = &rest[name_len..];
        if let Some(after_bracket) = after_name.strip_prefix(']') {
            let tail = after_bracket.trim_start();
            return tail.is_empty() || tail.starts_with('{');
        }
        after_name.starts_with(char::is_whitespace) && after_name.trim_start().starts_with('{')
    });
    tool_envelope
        || self_instruction
        || gemma_call_syntax
        || compact_tool_result_leak
        || REPLY_LEAK_MARKERS
            .iter()
            .any(|marker| lower.starts_with(marker))
        || REPLY_LEAK_TAGS
            .iter()
            .any(|tag| starts_with_xml_tag(&lower, tag))
}

fn is_cyrillic(ch: char) -> bool {
    ('\u{0400}'..='\u{052f}').contains(&ch)
        || ('\u{2de0}'..='\u{2dff}').contains(&ch)
        || ('\u{a640}'..='\u{a69f}').contains(&ch)
}

const MIN_REPEATED_BLOCK_CHARS: usize = 160;
const MIN_REPEATED_SINGLE_PARAGRAPH_CHARS: usize = 320;
const MAX_FINAL_REPLY_PARAGRAPHS: usize = 256;

fn has_adjacent_repeated_block(paragraphs: &[String]) -> bool {
    // Restrict rejection to substantial contiguous copies so ordinary short
    // rhetorical repetition remains valid user-visible text.
    let mut paragraph_ids = std::collections::BTreeMap::<&str, usize>::new();
    let mut ids = Vec::with_capacity(paragraphs.len());
    let mut character_prefix = Vec::with_capacity(paragraphs.len() + 1);
    character_prefix.push(0);
    for paragraph in paragraphs {
        let next_id = paragraph_ids.len();
        let id = *paragraph_ids.entry(paragraph.as_str()).or_insert(next_id);
        ids.push(id);
        let character_count =
            character_prefix.last().copied().unwrap_or_default() + paragraph.chars().count();
        character_prefix.push(character_count);
    }

    for block_len in 1..=paragraphs.len() / 2 {
        let mut equal_run = 0;
        for index in 0..paragraphs.len() - block_len {
            if ids[index] == ids[index + block_len] {
                equal_run += 1;
            } else {
                equal_run = 0;
            }
            if equal_run < block_len {
                continue;
            }

            let start = index + 1 - block_len;
            let content_chars = character_prefix[start + block_len] - character_prefix[start];
            if content_chars >= MIN_REPEATED_BLOCK_CHARS
                && (block_len > 1 || content_chars >= MIN_REPEATED_SINGLE_PARAGRAPH_CHARS)
            {
                return true;
            }
        }
    }
    false
}

fn normalized_paragraphs(value: &str) -> Vec<String> {
    let mut paragraphs = Vec::new();
    let mut paragraph = String::new();
    for line in value.lines() {
        if line.trim().is_empty() {
            if !paragraph.is_empty() {
                paragraphs.push(std::mem::take(&mut paragraph));
            }
            continue;
        }
        for word in line.split_whitespace() {
            if !paragraph.is_empty() {
                paragraph.push(' ');
            }
            paragraph.push_str(word);
        }
    }
    if !paragraph.is_empty() {
        paragraphs.push(paragraph);
    }
    paragraphs
}

fn strip_http_urls_for_repetition(value: &str) -> String {
    let mut stripped = String::with_capacity(value.len());
    let mut remainder = value;
    loop {
        let url_start = [remainder.find("https://"), remainder.find("http://")]
            .into_iter()
            .flatten()
            .min();
        let Some(url_start) = url_start else {
            stripped.push_str(remainder);
            return stripped;
        };
        stripped.push_str(&remainder[..url_start]);
        let url = &remainder[url_start..];
        let url_end = url
            .char_indices()
            .find_map(|(index, ch)| {
                (index > 0
                    && (ch.is_whitespace() || matches!(ch, '"' | '\'' | '<' | '>' | ')' | ']')))
                .then_some(index)
            })
            .unwrap_or(url.len());
        remainder = &url[url_end..];
    }
}

/// Whether the `<` that `rest` starts with can open markup. A tag name starts with a letter
/// and a closing tag with `/`; anything else — the `>_<` and `<3` of chat, or `a < b` — is text.
fn opens_xmlish_tag(rest: &str) -> bool {
    rest.strip_prefix('<')
        .and_then(|after| after.chars().next())
        .is_some_and(|ch| ch.is_ascii_alphabetic() || matches!(ch, '/' | '!' | '?'))
}

fn strip_html_tags_for_repetition(value: &str) -> String {
    let mut stripped = String::with_capacity(value.len());
    let mut remainder = value;
    while let Some(tag_start) = remainder.find('<') {
        let after_start = &remainder[tag_start + 1..];
        if opens_xmlish_tag(&remainder[tag_start..])
            && let Some(tag_end) = after_start.find('>')
        {
            stripped.push_str(&remainder[..tag_start]);
            remainder = &after_start[tag_end + 1..];
        } else {
            stripped.push_str(&remainder[..=tag_start]);
            remainder = after_start;
        }
    }
    stripped.push_str(remainder);
    stripped
}

#[must_use]
pub fn pathological_final_answer_reason(value: &str) -> Option<String> {
    let mut max_run = 0;
    let mut current_run = 0;
    let mut previous = '\0';
    let mut cyrillic = 0;
    let mut spaces = 0;
    for ch in value.trim().chars() {
        if ch.is_whitespace() {
            spaces += 1;
        }
        if is_cyrillic(ch) {
            cyrillic += 1;
        }
        if ch == previous && ch.is_alphanumeric() {
            current_run += 1;
        } else {
            current_run = 1;
            previous = ch;
        }
        max_run = max_run.max(current_run);
    }
    if max_run >= 24 {
        return Some("repeated character run".to_owned());
    }
    if cyrillic >= 80 && spaces <= 1 {
        return Some("missing word spaces".to_owned());
    }
    let paragraphs = normalized_paragraphs(value);
    if paragraphs.len() > MAX_FINAL_REPLY_PARAGRAPHS {
        return Some("excessive paragraph count".to_owned());
    }
    if has_adjacent_repeated_block(&paragraphs) {
        return Some("repeated block".to_owned());
    }
    has_looping_phrase(value).then(|| "repeated phrase".to_owned())
}

const MIN_REPEATED_PHRASE_OCCURRENCES: usize = 3;
/// Share of the prose, in percent, that one run of back-to-back copies must cover.
const MIN_ADJACENT_PHRASE_SHARE_PERCENT: usize = 50;
/// Share of the prose, in percent, that all phrases seen three or more times must cover.
/// A chorus spread across verses stays under it; a model stuck in a sentence cycle does not.
const MIN_SPREAD_PHRASE_SHARE_PERCENT: usize = 80;

/// A phrase segment: its normalized text when it is long enough to compare, and its weight
/// in characters of normalized text.
struct PhraseSegment {
    key: Option<String>,
    weight: usize,
}

fn phrase_segments(value: &str) -> Vec<PhraseSegment> {
    // Code repeats lines by nature (`return None`, `}`), so only the prose is checked.
    let prose = leak_guard::mask_code_spans(value);
    let prose = strip_html_tags_for_repetition(&strip_http_urls_for_repetition(&prose));
    prose
        .split(['\n', '.', '!', '?'])
        .filter_map(|segment| {
            let tokens = phrase_tokens(segment);
            if tokens.is_empty() {
                return None;
            }
            let words = tokens
                .iter()
                .filter(|token| token.chars().any(char::is_alphanumeric))
                .count();
            let normalized = tokens.join(" ");
            let weight = normalized.chars().count();
            let key = (words >= 2 && weight >= 8).then_some(normalized);
            Some(PhraseSegment { key, weight })
        })
        .collect()
}

/// Lowercased words plus operator symbols, so `a + b` and `a - b` stay different phrases.
fn phrase_tokens(segment: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut word = String::new();
    for ch in segment.chars() {
        if ch.is_alphanumeric() {
            word.extend(ch.to_lowercase());
            continue;
        }
        if !word.is_empty() {
            tokens.push(std::mem::take(&mut word));
        }
        if matches!(
            ch,
            '+' | '-' | '*' | '/' | '=' | '<' | '>' | '%' | '^' | '&' | '|' | '~'
        ) {
            tokens.push(ch.to_string());
        }
    }
    if !word.is_empty() {
        tokens.push(word);
    }
    tokens
}

/// Whether one phrase repeats enough to read as a sampling loop: back-to-back copies that
/// fill half the prose, or phrases seen three or more times that fill most of it.
fn has_looping_phrase(value: &str) -> bool {
    let segments = phrase_segments(value);
    let total = segments.iter().map(|segment| segment.weight).sum::<usize>();
    if total == 0 {
        return false;
    }
    let covers = |weight: usize, percent: usize| weight * 100 >= total * percent;

    let mut run_key: Option<&str> = None;
    let mut run_len = 0;
    let mut occurrences = std::collections::HashMap::<&str, (usize, usize)>::new();
    for segment in &segments {
        let Some(key) = segment.key.as_deref() else {
            run_key = None;
            run_len = 0;
            continue;
        };
        if run_key == Some(key) {
            run_len += 1;
        } else {
            run_key = Some(key);
            run_len = 1;
        }
        if run_len >= MIN_REPEATED_PHRASE_OCCURRENCES
            && covers(run_len * segment.weight, MIN_ADJACENT_PHRASE_SHARE_PERCENT)
        {
            return true;
        }
        let entry = occurrences.entry(key).or_insert((0, segment.weight));
        entry.0 += 1;
    }
    let repeated = occurrences
        .values()
        .filter(|(count, _)| *count >= MIN_REPEATED_PHRASE_OCCURRENCES)
        .map(|(count, weight)| count * weight)
        .sum::<usize>();
    covers(repeated, MIN_SPREAD_PHRASE_SHARE_PERCENT)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DialogReplySuppression {
    Empty,
    ContextLeak,
    ProtocolOnly,
    ReasoningLeak,
    /// The reply reproduces the system contract, runtime context or memory.
    PromptLeak,
    /// The reply reproduces the chat transcript it was shown.
    TranscriptLeak,
    Pathological(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DialogReplyOutcome {
    Reply(String),
    Suppressed(DialogReplySuppression),
}

// Provider-agnostic reply finalization: every LLM provider funnels raw assistant
// content through here to recover the answer and refuse to emit internal leaks.
#[must_use]
pub fn finalize_dialog_reply(content: &str) -> DialogReplyOutcome {
    finalize_dialog_reply_with_guard(content, &ReplyLeakGuard::default())
}

#[must_use]
pub fn finalize_dialog_reply_with_guard(
    content: &str,
    guard: &ReplyLeakGuard,
) -> DialogReplyOutcome {
    finalize_dialog_reply_at_depth(content, guard, 0)
}

fn finalize_dialog_reply_at_depth(
    content: &str,
    guard: &ReplyLeakGuard,
    depth: usize,
) -> DialogReplyOutcome {
    use DialogReplySuppression::{
        ContextLeak, Empty, Pathological, PromptLeak, ProtocolOnly, ReasoningLeak, TranscriptLeak,
    };
    if content.trim().is_empty() {
        return DialogReplyOutcome::Suppressed(Empty);
    }
    // An answer wearing the history element is judged by what it says, not by the shape it
    // copied: the guard below still suppresses an actual transcript copy.
    if depth < TRANSCRIPT_ENVELOPE_MAX_DEPTH
        && let Some(inner) = unwrap_transcript_envelope(content)
    {
        return finalize_dialog_reply_at_depth(&inner, guard, depth + 1);
    }
    let sanitized = sanitize_assistant_text(content);
    let mut answer = sanitized.text;
    if answer.trim().is_empty() {
        if has_leading_context_message(content) {
            return DialogReplyOutcome::Suppressed(ContextLeak);
        }
        if sanitized.residual_protocol {
            return DialogReplyOutcome::Suppressed(ReasoningLeak);
        }
        return DialogReplyOutcome::Suppressed(ProtocolOnly);
    }
    if reply_has_residual_leak(&answer) {
        return DialogReplyOutcome::Suppressed(ReasoningLeak);
    }
    match recover_json_envelope(&answer) {
        JsonEnvelope::Recovered(text) => answer = text,
        JsonEnvelope::Empty => return DialogReplyOutcome::Suppressed(ProtocolOnly),
        JsonEnvelope::None => {}
    }
    // A copied history block ahead of the text means the model narrated the
    // transcript; only an explicit answer envelope separates a real reply from it.
    if !sanitized.answer_envelope && has_leading_transcript_echo(content) {
        return DialogReplyOutcome::Suppressed(ContextLeak);
    }
    match guard.detect(&answer) {
        Some(DialogLeak::Prompt) => return DialogReplyOutcome::Suppressed(PromptLeak),
        Some(DialogLeak::Transcript) => return DialogReplyOutcome::Suppressed(TranscriptLeak),
        None => {}
    }
    if let Some(reason) = pathological_final_answer_reason(&answer) {
        return DialogReplyOutcome::Suppressed(Pathological(reason));
    }
    DialogReplyOutcome::Reply(answer)
}

fn has_leading_transcript_echo(value: &str) -> bool {
    let lower = value.trim_start().to_ascii_lowercase();
    if starts_with_xml_tag(&lower, "last_message")
        || starts_with_xml_tag(&lower, "attach_id")
        || starts_with_xml_tag(&lower, "history")
    {
        return true;
    }
    starts_with_xml_tag(&lower, "message")
        && lower.split_once('>').is_some_and(|(open, _)| {
            ["id=", "thread_id=", "timestamp="]
                .iter()
                .any(|attr| open.contains(attr))
        })
}

enum JsonEnvelope {
    None,
    Recovered(String),
    Empty,
}

const JSON_ENVELOPE_TEXT_KEYS: &[&str] =
    &["answer", "response", "text", "content", "message", "reply"];
// Only the reply-target fields of the rendered history mark a copied
// envelope; `sender`/`message_id`-style keys are plausible in JSON a user
// asked for.
const JSON_ENVELOPE_TRANSCRIPT_KEYS: &[&str] = &["reply_to_id", "reply_to_user"];

// A reply that is one JSON document shaped like a history entry (it carries a
// transcript key) yields its text under a known key; without any text it is
// protocol only. JSON without transcript keys may be what the user asked for
// and is left alone.
fn recover_json_envelope(value: &str) -> JsonEnvelope {
    let body = strip_code_fence(value.trim());
    let is_document = (body.starts_with('{') && body.ends_with('}'))
        || (body.starts_with('[') && body.ends_with(']'));
    if !is_document {
        return JsonEnvelope::None;
    }
    let Ok(parsed) = serde_json::from_str::<Value>(body) else {
        return JsonEnvelope::None;
    };
    if !matches!(parsed, Value::Object(_) | Value::Array(_)) {
        return JsonEnvelope::None;
    }
    let history_shaped = JSON_ENVELOPE_TRANSCRIPT_KEYS
        .iter()
        .any(|key| json_codec::find_json_key_value(&parsed, key).is_some());
    if !history_shaped {
        return JsonEnvelope::None;
    }
    for key in JSON_ENVELOPE_TEXT_KEYS {
        if let Some(text) =
            json_codec::find_json_key_value(&parsed, key).and_then(json_codec::coerce_string_value)
            && !text.trim().is_empty()
        {
            return JsonEnvelope::Recovered(text.trim().to_owned());
        }
    }
    JsonEnvelope::Empty
}

fn strip_code_fence(value: &str) -> &str {
    let Some(rest) = value.strip_prefix("```") else {
        return value;
    };
    let body = rest.split_once('\n').map_or("", |(_, body)| body);
    let body = body.trim_end();
    body.strip_suffix("```").unwrap_or(body).trim()
}

fn trim_protocol_boundary_suffix(value: &str) -> String {
    let mut cleaned = value.trim().to_owned();
    loop {
        let mut next = cleaned.trim().to_owned();
        for suffix in [r#"\"\"\"}"#, r#""""}"#, "'''}", "`}"] {
            next = next.trim_end_matches(suffix).trim().to_owned();
        }
        for suffix in [r#"\"\"\""#, r#"""""#, "'''", "```"] {
            next = next.trim_end_matches(suffix).trim().to_owned();
        }
        if next == cleaned {
            return cleaned;
        }
        cleaned = next;
    }
}

/// Recursively sanitize strings inside a decoded tool value.
#[must_use]
pub fn sanitize_tool_value(value: Value) -> Value {
    match value {
        Value::String(value) => Value::String(sanitize_tool_text(&value)),
        Value::Array(values) => Value::Array(values.into_iter().map(sanitize_tool_value).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, sanitize_tool_value(value)))
                .collect(),
        ),
        other => other,
    }
}

/// A parsed dialog tool step.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ToolStep {
    #[serde(default)]
    pub gift: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub message_ids: Vec<i32>,
    #[serde(default)]
    pub author_id: i64,
    #[serde(default)]
    pub card_id: i64,
    #[serde(default)]
    pub job_id: i64,
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub memory_scope: String,
    #[serde(default)]
    pub quote: String,
    #[serde(default)]
    pub final_reply: bool,

    /// Tool name.
    #[serde(default, rename = "step")]
    pub step: String,
    /// Technical image prompt; never used as the caption when a source request is available.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    /// Image subject in the user's language, separate from generation instructions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caption: String,
    /// Song topic.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub topic: String,
    /// Render quality of a video with sound: "high" or empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quality: String,
    /// Frame of a video: "portrait", "landscape" or empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub orientation: String,
    /// Vision attachment handle.
    #[serde(default, rename = "file_id", skip_serializing_if = "String::is_empty")]
    pub file_id: String,
    /// Image references to edit together.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_ids: Vec<String>,
    /// The user's words that restrict the attached album to specific pictures.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub album_selection: String,
    /// Web search query.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub query: String,
    /// Crawl URL.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    /// YouTube URL or ID.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub video: String,
    /// Whether to read the top comments of a YouTube video.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub comments: bool,
    /// Optional requested currency/market pairs.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pairs: String,
    /// Text to translate.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    /// Target language.
    #[serde(
        default,
        rename = "target_lang",
        skip_serializing_if = "String::is_empty"
    )]
    pub target_lang: String,
    /// History-summary window.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub window: String,
    /// History-summary hours.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub hours: i32,
    /// History-summary message count.
    #[serde(default, rename = "message_count", skip_serializing_if = "is_zero_i32")]
    pub message_count: i32,
    /// History-summary since timestamp.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub since: String,
    /// History-summary scope.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    /// Image negative prompt.
    #[serde(
        default,
        rename = "negative_prompt",
        skip_serializing_if = "String::is_empty"
    )]
    pub negative_prompt: String,
    /// Image aspect ratio.
    #[serde(
        default,
        rename = "aspect_ratio",
        skip_serializing_if = "String::is_empty"
    )]
    pub aspect_ratio: String,
    /// Image seed.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub seed: String,
    /// Python source (`run_python`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    /// Session-home paths to deliver (`run_python`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub send_files: Vec<String>,
    /// Reaction emoji (`react_to_message`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub emoji: String,
    /// Reaction target chat (`react_to_message`; the engine clamps it to the
    /// session's chat regardless of what the model passes).
    #[serde(default, rename = "chat_id", skip_serializing_if = "is_zero_i64")]
    pub target_chat_id: i64,
    /// Reaction target thread (`react_to_message`).
    #[serde(default, rename = "thread_id", skip_serializing_if = "is_zero_i64")]
    pub target_thread_id: i64,
    /// Reaction target message (`react_to_message`).
    #[serde(default, rename = "message_id", skip_serializing_if = "is_zero_i64")]
    pub target_message_id: i64,
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

/// OpenAI-compatible native tool call.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NativeToolCall {
    /// Provider tool-call ID/ref.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    /// Tool call type.
    #[serde(default, rename = "type", skip_serializing_if = "String::is_empty")]
    pub call_type: String,
    /// Function call payload.
    pub function: NativeToolFunction,
}

/// OpenAI-compatible native function call.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct NativeToolFunction {
    /// Function name.
    #[serde(default)]
    pub name: String,
    /// Function arguments, either object or JSON string.
    #[serde(default)]
    pub arguments: Value,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ToolParseDecision {
    /// Parser form.
    pub form: String,
    /// Parsed or ignored tool.
    pub tool: String,
    /// Outcome: detected, ignored, none, or error.
    pub outcome: String,
    /// Reason for non-detected outcome.
    pub reason: String,
}

/// Typed interpretation of one assistant content string.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParsedAssistantContent {
    /// User-visible text after protocol sanitization.
    pub text: String,
    /// Ordered pseudo-tool calls recovered from the content channel.
    pub tool_steps: Vec<ToolStep>,
    /// Parser decision used for observability.
    pub decision: ToolParseDecision,
    /// Whether known reasoning or message scaffolding was removed.
    pub removed_scaffolding: bool,
    /// Whether ambiguous protocol markup remains.
    pub residual_protocol: bool,
}

/// Tool parse error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolParseError {
    message: String,
}

impl ToolParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ToolParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ToolParseError {}

/// Parse pseudo-tool calls before sanitizing the remaining assistant text.
pub fn parse_assistant_content(
    raw_content: &str,
) -> Result<ParsedAssistantContent, ToolParseError> {
    parse_assistant_content_at_depth(raw_content, 0)
}

fn parse_assistant_content_at_depth(
    raw_content: &str,
    depth: usize,
) -> Result<ParsedAssistantContent, ToolParseError> {
    // A reply that is nothing but the history element is judged by its contents, so a call
    // wrapped in it still runs and keeps the text that travels with it.
    if depth < TRANSCRIPT_ENVELOPE_MAX_DEPTH
        && let Some(inner) = unwrap_transcript_envelope(raw_content)
    {
        return parse_assistant_content_at_depth(&inner, depth + 1);
    }
    let (tool_steps, decision) = extract_content_tool_steps(raw_content)?;
    let sanitized = if tool_steps.is_empty() {
        sanitize_assistant_text(raw_content)
    } else {
        let Some(remainder) = content_without_pseudo_tool_calls(raw_content, &decision) else {
            return Ok(ParsedAssistantContent {
                tool_steps,
                decision,
                removed_scaffolding: true,
                residual_protocol: true,
                ..ParsedAssistantContent::default()
            });
        };
        let mut sanitized = sanitize_assistant_text(&remainder);
        sanitized.removed_scaffolding = true;
        sanitized
    };
    Ok(ParsedAssistantContent {
        text: sanitized.text,
        tool_steps,
        decision,
        removed_scaffolding: sanitized.removed_scaffolding,
        residual_protocol: sanitized.residual_protocol,
    })
}

/// Gemma's own call protocol: special tokens that never belong in a reply.
const GEMMA_PROTOCOL_TOKENS: &[&str] = &[
    GEMMA_STRING_DELIMITER,
    "<|tool_call>",
    "<tool_call|>",
    "<|tool_response>",
    "<tool_response|>",
];

/// Delimits a string value inside a Gemma call, on both sides.
const GEMMA_STRING_DELIMITER: &str = "<|\"|>";

/// Gemma writes a tool call as `call:NAME{key:<|"|>text<|"|>,count:3}` between
/// `<|tool_call>` and `<tool_call|>`. When the engine does not lift it into native tool
/// calls, the reply text keeps it, sometimes without the markers and after an empty
/// thinking block. Returns the prose before the calls and the calls, when everything
/// from the first call to the end is calls of known tools.
fn split_gemma_native_calls(raw: &str) -> Option<(String, Vec<ToolStep>)> {
    let mut content = raw.trim();
    while let Some(rest) = content.strip_prefix("<think>") {
        content = rest.split_once("</think>")?.1.trim_start();
    }
    let mut line_start = 0;
    loop {
        if let Some(steps) = parse_gemma_call_sequence(&content[line_start..]) {
            return Some((content[..line_start].trim().to_owned(), steps));
        }
        line_start += content[line_start..].find('\n')? + 1;
    }
}

fn parse_gemma_call_sequence(text: &str) -> Option<Vec<ToolStep>> {
    let mut rest = text.trim();
    let mut steps = Vec::new();
    while !rest.is_empty() {
        rest = rest
            .strip_prefix("<|tool_call>")
            .unwrap_or(rest)
            .trim_start();
        rest = rest.strip_prefix("call:").unwrap_or(rest);
        let (name, body) = rest.split_once('{')?;
        let name = name.trim();
        if !is_known_step(name) {
            return None;
        }
        let mut parser = GemmaValueParser {
            input: body,
            offset: 0,
        };
        let arguments = parser.object_body()?;
        steps.push(
            parse_native_tool_step(&[NativeToolCall {
                id: String::new(),
                call_type: "function".to_owned(),
                function: NativeToolFunction {
                    name: name.to_owned(),
                    arguments,
                },
            }])
            .ok()?,
        );
        rest = body[parser.offset..].trim_start();
        rest = rest
            .strip_prefix("<tool_call|>")
            .unwrap_or(rest)
            .trim_start();
    }
    (!steps.is_empty()).then_some(steps)
}

/// Reads Gemma's argument notation: bare keys, `<|"|>`-delimited strings, and JSON-like
/// numbers, booleans, null, arrays and objects.
struct GemmaValueParser<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> GemmaValueParser<'a> {
    fn rest(&self) -> &'a str {
        &self.input[self.offset..]
    }

    fn skip_whitespace(&mut self) {
        self.offset += self.rest().len() - self.rest().trim_start().len();
    }

    fn eat(&mut self, token: &str) -> bool {
        self.skip_whitespace();
        if self.rest().starts_with(token) {
            self.offset += token.len();
            true
        } else {
            false
        }
    }

    /// Members after an opening `{` (already consumed), through the closing `}`.
    fn object_body(&mut self) -> Option<Value> {
        let mut object = serde_json::Map::new();
        if self.eat("}") {
            return Some(Value::Object(object));
        }
        loop {
            let key = self.key()?;
            if !self.eat(":") {
                return None;
            }
            let value = self.value()?;
            object.insert(key, value);
            if self.eat("}") {
                return Some(Value::Object(object));
            }
            if !self.eat(",") {
                return None;
            }
        }
    }

    fn key(&mut self) -> Option<String> {
        self.skip_whitespace();
        if self.rest().starts_with(GEMMA_STRING_DELIMITER) {
            return self.string();
        }
        let len = self
            .rest()
            .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .unwrap_or(self.rest().len());
        if len == 0 {
            return None;
        }
        let key = self.rest()[..len].to_owned();
        self.offset += len;
        Some(key)
    }

    fn string(&mut self) -> Option<String> {
        self.skip_whitespace();
        let body = self.rest().strip_prefix(GEMMA_STRING_DELIMITER)?;
        let end = body.find(GEMMA_STRING_DELIMITER)?;
        let value = body[..end].to_owned();
        self.offset += GEMMA_STRING_DELIMITER.len() * 2 + end;
        Some(value)
    }

    fn value(&mut self) -> Option<Value> {
        self.skip_whitespace();
        let rest = self.rest();
        if rest.starts_with(GEMMA_STRING_DELIMITER) {
            return self.string().map(Value::String);
        }
        if self.eat("{") {
            return self.object_body();
        }
        if self.eat("[") {
            let mut items = Vec::new();
            if self.eat("]") {
                return Some(Value::Array(items));
            }
            loop {
                items.push(self.value()?);
                if self.eat("]") {
                    return Some(Value::Array(items));
                }
                if !self.eat(",") {
                    return None;
                }
            }
        }
        let len = rest
            .find(|ch: char| matches!(ch, ',' | '}' | ']') || ch.is_whitespace())
            .unwrap_or(rest.len());
        let value = serde_json::from_str::<Value>(&rest[..len]).ok()?;
        if value.is_string() || value.is_object() || value.is_array() {
            return None;
        }
        self.offset += len;
        Some(value)
    }
}

fn content_without_pseudo_tool_calls(raw: &str, decision: &ToolParseDecision) -> Option<String> {
    let decoded = unescape_xmlish(raw);
    let content = if decision.form == "xmlish" && !raw.contains('<') && decoded.contains('<') {
        decoded.as_str()
    } else {
        raw
    };
    match decision.form.as_str() {
        "xmlish" => remove_leading_xmlish_named_call_protocol(content)
            .or_else(|| remove_xmlish_tool_protocol(content)),
        "inline" => remove_inline_tool_protocol(content),
        "function_call" => remove_function_call_protocol(content),
        "bare_start" | "bare_block" => remove_bare_tool_protocol(content),
        "fenced" => remove_fenced_tool_protocol(content),
        "json" => Some(String::new()),
        "gemma_call" => split_gemma_native_calls(content).map(|(prose, _)| prose),
        "tool_prefix" | "function_args" | "colon_args" => {
            remove_tool_protocol_line(content, &decision.tool)
        }
        _ => None,
    }
}

fn remove_leading_xmlish_named_call_protocol(raw: &str) -> Option<String> {
    let protocol = strip_reasoning_channels(raw);
    let protocol = protocol.trim_start();
    if !starts_with_xml_tag(&protocol.to_ascii_lowercase(), "call")
        || xmlish_tag_is_call_prefixed(protocol)
    {
        return None;
    }
    let mut offset = raw.rfind(protocol)?;
    let mut spans = Vec::new();
    loop {
        offset += raw[offset..].len() - raw[offset..].trim_start().len();
        let lower = raw[offset..].to_ascii_lowercase();
        if !starts_with_xml_tag(&lower, "call") {
            break;
        }
        let open_end = raw[offset..].find('>')? + offset + 1;
        let close = "</call>";
        let close_start = index_fold(&raw[open_end..], close)? + open_end;
        let end = close_start + close.len();
        spans.push((offset, end));
        offset = end;
    }
    (!spans.is_empty()).then(|| remove_content_spans(raw, &spans))
}

/// Where the tag opened at `start` ends, ignoring a `>` inside a quoted attribute value.
/// The bot's own messages carry Telegram markup, so `text="<a href='…'>…"` is ordinary.
fn xmlish_tag_end(raw: &str, start: usize) -> Option<usize> {
    let mut quote: Option<char> = None;
    for (offset, ch) in raw[start..].char_indices() {
        match (quote, ch) {
            (Some(open), _) if ch == open => quote = None,
            (Some(_), _) => {}
            (None, '"' | '\'') => quote = Some(ch),
            (None, '>') => return Some(start + offset),
            (None, _) => {}
        }
    }
    // An unbalanced quote leaves the tag unterminated; the first `>` is the best guess.
    raw[start..].find('>').map(|at| start + at)
}

/// Element names that belong to the call protocol rather than to the reply.
fn is_recognized_tool_element(name: &str) -> bool {
    matches!(
        name,
        "tool"
            | "tool_call"
            | "tool_calls"
            | "tool_result"
            | "tool_use"
            | "use_tool"
            | "call_tool"
            | "invoke"
            | "action"
            | "action_call"
            | "action_calls"
            | "function_call"
            | "function_calls"
            | "call_list"
            | "call_batch"
            | "call_name"
            | "tool_name"
            | "args"
            | "arguments"
            | "arg"
            | "argument"
            | "param"
            | "params"
            | "parameter"
            | "parameters"
    ) || name.starts_with("tool:")
        || canonical_known_step(name).is_some()
}

fn remove_xmlish_tool_protocol(raw: &str) -> Option<String> {
    let mut spans = Vec::new();
    let mut offset = 0;
    while let Some(relative_start) = raw[offset..].find('<') {
        let start = offset + relative_start;
        if !opens_xmlish_tag(&raw[start..]) {
            offset = start + 1;
            continue;
        }
        if raw[start..].starts_with("</") {
            // A closing tag whose element was removed is protocol too: left behind it would
            // travel to the chat as an orphan.
            if let Some(relative_end) = raw[start..].find('>') {
                let close_end = start + relative_end + 1;
                let closed = raw[start + 2..close_end - 1].trim().to_ascii_lowercase();
                if is_recognized_tool_element(strip_call_prefix(&closed)) {
                    spans.push((start, close_end));
                    offset = close_end;
                    continue;
                }
            }
            offset = start + 2;
            continue;
        }
        let open_end = xmlish_tag_end(raw, start)? + 1;
        let tag = &raw[start..open_end];
        let name = xmlish_tool_tag_name(tag);
        let recognized = is_recognized_tool_element(&name);
        if !recognized {
            offset = open_end;
            continue;
        }
        if tag.trim_end().ends_with("/>")
            || name.starts_with("tool:")
            || canonical_known_step(&name)
                .is_some_and(|step| xmlish_direct_tool_tag_has_args(tag, step))
        {
            spans.push((start, open_end));
            offset = open_end;
            continue;
        }
        let call_prefixed = xmlish_tag_is_call_prefixed(tag);
        // A wrapper closed by a sibling tag (`<tool_calls>` … `</tool_call>`) still ends the
        // protocol span there. An unterminated one only removes its own open tag, so the scan
        // keeps stripping the call elements inside it and the prose after them survives.
        let Some((relative_close, close_len)) =
            find_xmlish_tool_close(&raw[open_end..], &name, call_prefixed)
                .or_else(|| xmlish_sibling_tool_close(&raw[open_end..]))
        else {
            if call_prefixed || xmlish_has_argument_children(&raw[open_end..]) {
                spans.push((start, raw.len()));
                break;
            }
            spans.push((start, open_end));
            offset = open_end;
            continue;
        };
        let end = open_end + relative_close + close_len;
        spans.push((start, end));
        offset = end;
    }
    (!spans.is_empty()).then(|| remove_content_spans(raw, &spans))
}

fn remove_inline_tool_protocol(raw: &str) -> Option<String> {
    let (start, marker_len) = find_inline_tool_call_start(raw)?;
    let call_start = start + marker_len;
    let end = [
        "<tool_call|>",
        "</tool_call>",
        "</|tool_call>",
        "</|tool_call|>",
    ]
    .into_iter()
    .filter_map(|marker| {
        raw[call_start..]
            .find(marker)
            .map(|relative| call_start + relative + marker.len())
    })
    .min()
    .unwrap_or(raw.len());
    Some(remove_content_spans(raw, &[(start, end)]))
}

fn remove_bare_tool_protocol(raw: &str) -> Option<String> {
    let start = usize::try_from(bare_tool_call_start(raw)).ok()?;
    let open = raw[start..].find('{')? + start;
    let end = matching_brace_end(raw, open)?;
    Some(remove_content_spans(raw, &[(start, end)]))
}

fn matching_brace_end(raw: &str, open: usize) -> Option<usize> {
    let mut depth = 0_u32;
    let mut quote = None;
    let mut escaped = false;
    for (relative, ch) in raw[open..].char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            escaped = true;
            continue;
        }
        if matches!(ch, '\'' | '"') {
            if quote == Some(ch) {
                quote = None;
            } else if quote.is_none() {
                quote = Some(ch);
            }
            continue;
        }
        if quote.is_some() {
            continue;
        }
        match ch {
            '{' => depth += 1,
            '}' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(open + relative + ch.len_utf8());
                }
            }
            _ => {}
        }
    }
    None
}

fn remove_fenced_tool_protocol(raw: &str) -> Option<String> {
    let mut offset = 0;
    while let Some(relative_start) = raw[offset..].find("```") {
        let start = offset + relative_start;
        let header_end = raw[start + 3..].find(['\n', '\r'])? + start + 3;
        let body_start = header_end + 1;
        let relative_end = raw[body_start..].find("```")?;
        let end = body_start + relative_end + 3;
        if detect_tool_step_in(raw[body_start..body_start + relative_end].trim())
            .ok()
            .flatten()
            .is_some()
        {
            return Some(remove_content_spans(raw, &[(start, end)]));
        }
        offset = end;
    }
    None
}

fn remove_tool_protocol_line(raw: &str, tool: &str) -> Option<String> {
    let mut start = 0;
    for line in raw.split_inclusive('\n') {
        let trimmed = line.trim();
        if detect_tool_step_in(trimmed)
            .ok()
            .flatten()
            .is_some_and(|(step, _)| step.step == tool)
        {
            return Some(remove_content_spans(raw, &[(start, start + line.len())]));
        }
        start += line.len();
    }
    None
}

fn remove_content_spans(raw: &str, spans: &[(usize, usize)]) -> String {
    let mut output = String::with_capacity(raw.len());
    let mut cursor = 0;
    for &(start, end) in spans {
        if start < cursor || end < start || end > raw.len() {
            continue;
        }
        output.push_str(&raw[cursor..start]);
        cursor = end;
    }
    output.push_str(&raw[cursor..]);
    output.trim().to_owned()
}

pub fn parse_native_tool_step(calls: &[NativeToolCall]) -> Result<ToolStep, ToolParseError> {
    if calls.len() != 1 {
        return Err(ToolParseError::new(format!(
            "expected exactly one tool call, got {}",
            calls.len()
        )));
    }
    let call = &calls[0];
    if !call.call_type.is_empty() && call.call_type != "function" {
        return Err(ToolParseError::new(format!(
            "unsupported tool call type {:?}",
            call.call_type
        )));
    }
    let name = call.function.name.trim();
    if !is_known_step(name) {
        return Err(ToolParseError::new(format!("unknown step {name:?}")));
    }
    decode_tool_call_arguments(name, &call.function.arguments)
        .map_err(|error| ToolParseError::new(format!("decode {name} tool arguments: {error}")))
}

/// Parse model content for XML-ish, inline, normalized, JSON, or bare tool calls.
pub fn extract_content_tool_step(
    raw_content: &str,
) -> Result<(Option<ToolStep>, ToolParseDecision), ToolParseError> {
    let (steps, decision) = extract_content_tool_steps(raw_content)?;
    Ok((steps.into_iter().next(), decision))
}

/// Parse model content for one or more XML-ish, inline, normalized, JSON, or
/// bare tool calls.
/// The same call written twice in one reply is one action: a model that loops writes the
/// identical element a dozen times, and executing each one only spends the turn.
fn dedupe_tool_steps(steps: Vec<ToolStep>) -> Vec<ToolStep> {
    let mut seen: Vec<ToolStep> = Vec::with_capacity(steps.len());
    for step in steps {
        if !seen.contains(&step) {
            seen.push(step);
        }
    }
    seen
}

pub fn extract_content_tool_steps(
    raw_content: &str,
) -> Result<(Vec<ToolStep>, ToolParseDecision), ToolParseError> {
    let (steps, decision) = extract_content_tool_steps_raw(raw_content)?;
    Ok((dedupe_tool_steps(steps), decision))
}

fn extract_content_tool_steps_raw(
    raw_content: &str,
) -> Result<(Vec<ToolStep>, ToolParseDecision), ToolParseError> {
    let raw_content = raw_content.trim();
    // A hallucinated tool result (`<tool_result name="...">`) is a protocol leak,
    // never a tool call to execute.
    let lower_head = raw_content.to_ascii_lowercase();
    if starts_with_xml_tag(&lower_head, "tool_result")
        || starts_with_xml_tag(&lower_head, "tool_response")
        || lower_head.starts_with("<|tool_response")
    {
        return Ok((
            Vec::new(),
            ToolParseDecision {
                outcome: "none".to_owned(),
                reason: "no_tool_call".to_owned(),
                ..ToolParseDecision::default()
            },
        ));
    }
    if let Some((steps, decision)) = detect_tool_steps_in(raw_content)? {
        let scanned = scan_xmlish_tool_steps(raw_content, 0);
        if scanned.len() > steps.len() {
            let decision = ToolParseDecision {
                form: "xmlish".to_owned(),
                tool: scanned
                    .iter()
                    .map(|step| step.step.as_str())
                    .collect::<Vec<_>>()
                    .join(","),
                outcome: "detected".to_owned(),
                reason: String::new(),
            };
            return Ok((scanned, decision));
        }
        return Ok((steps, decision));
    }
    let scanned = scan_xmlish_tool_steps(raw_content, 0);
    if !scanned.is_empty() {
        let decision = ToolParseDecision {
            form: "xmlish".to_owned(),
            tool: scanned
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>()
                .join(","),
            outcome: "detected".to_owned(),
            reason: String::new(),
        };
        return Ok((scanned, decision));
    }
    // Some backends leak a tool call as HTML-entity-encoded markup in the
    // assistant text (e.g. `&lt;tool_calls&gt;web_search{...}&lt;/tool_calls&gt;`).
    // Decoding lets the same parsers recognize and execute it instead of letting
    // the markup reach the send boundary, where sanitization strips it to empty.
    let decoded = unescape_xmlish(raw_content);
    if decoded.trim() != raw_content
        && let Some((steps, decision)) = detect_tool_steps_in(decoded.trim())?
    {
        return Ok((steps, decision));
    }
    if let Some((_, steps)) = split_gemma_native_calls(raw_content) {
        let decision = ToolParseDecision {
            form: "gemma_call".to_owned(),
            tool: steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>()
                .join(","),
            outcome: "detected".to_owned(),
            reason: String::new(),
        };
        return Ok((steps, decision));
    }
    if let Some(decision) = detect_ignored_tool_call(raw_content) {
        return Ok((Vec::new(), decision));
    }
    Ok((
        Vec::new(),
        ToolParseDecision {
            outcome: "none".to_owned(),
            reason: "no_tool_call".to_owned(),
            ..ToolParseDecision::default()
        },
    ))
}

fn detect_tool_steps_in(
    content: &str,
) -> Result<Option<(Vec<ToolStep>, ToolParseDecision)>, ToolParseError> {
    let named_call_steps = parse_xmlish_named_call_steps(content)?;
    if !named_call_steps.is_empty() {
        let decision = ToolParseDecision {
            form: "xmlish".to_owned(),
            tool: named_call_steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>()
                .join(","),
            outcome: "detected".to_owned(),
            reason: String::new(),
        };
        return Ok(Some((named_call_steps, decision)));
    }

    let direct_steps = parse_xmlish_direct_tool_tag_steps(content)?;
    if !direct_steps.is_empty() {
        let decision = ToolParseDecision {
            form: "xmlish".to_owned(),
            tool: direct_steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>()
                .join(","),
            outcome: "detected".to_owned(),
            reason: String::new(),
        };
        return Ok(Some((direct_steps, decision)));
    }

    let function_steps = parse_function_call_steps(content)?;
    if !function_steps.is_empty() {
        let decision = ToolParseDecision {
            form: "function_call".to_owned(),
            tool: function_steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>()
                .join(","),
            outcome: "detected".to_owned(),
            reason: String::new(),
        };
        return Ok(Some((function_steps, decision)));
    }

    detect_tool_step_in(content)
        .map(|maybe_step| maybe_step.map(|(step, decision)| (vec![step], decision)))
}

/// Elements a reply copies from the prompt's transcript. They carry no call, but a call
/// can follow them, so the scan steps over them instead of ending there.
const TRANSCRIPT_ECHO_ELEMENTS: &[&str] = &[
    "message",
    "last_message",
    "messages",
    "message_type",
    "text",
    "user",
    "reply",
    "reply_to",
    "to_user",
    "attach_id",
    "attachment",
    "history",
];

/// How deep a plural call container may nest before the scan gives up.
const XMLISH_CONTAINER_MAX_DEPTH: usize = 3;

/// Every tool call an XML-ish reply carries, in the order the model wrote them.
///
/// Each shape-specific parser owns one form and the first one to find anything wins, so a
/// reply that mixes forms — an attribute-named call beside a tool-named element — keeps one
/// call and drops the rest. This walks the elements once and reads whichever form each of
/// them carries. Anything it cannot read it skips: the result is only used when it recovers
/// more calls than the shape parsers did.
fn scan_xmlish_tool_steps(raw: &str, depth: usize) -> Vec<ToolStep> {
    let mut steps = Vec::new();
    let mut offset = 0;
    while let Some(relative) = raw[offset..].find('<') {
        let start = offset + relative;
        // The call protocol leads a reply; a call quoted inside prose is prose. Anything
        // but whitespace before an element ends the protocol run.
        if depth == 0 && !raw[offset..start].trim().is_empty() {
            break;
        }
        if !opens_xmlish_tag(&raw[start..]) {
            if depth == 0 {
                break;
            }
            offset = start + 1;
            continue;
        }
        if raw[start..].starts_with("</") {
            offset = start + 2;
            continue;
        }
        let Some(tag_end) = xmlish_tag_end(raw, start) else {
            break;
        };
        let open_end = tag_end + 1;
        let tag = &raw[start..open_end];
        let name = xmlish_tool_tag_name(tag);
        let lower = name.to_ascii_lowercase();
        let direct = canonical_known_step(&name);
        let is_wrapper = matches!(
            lower.as_str(),
            "call"
                | "tool"
                | "tool_call"
                | "tool_calls"
                | "tool_use"
                | "use_tool"
                | "call_tool"
                | "invoke"
                | "action"
                | "action_call"
                | "action_calls"
                | "function_call"
                | "function_calls"
                | "call_list"
                | "call_batch"
        );
        let names_its_tool = matches!(lower.as_str(), "call_name" | "tool_name" | "name");
        if !is_wrapper && direct.is_none() && !names_its_tool {
            // A reply that first echoes the transcript and then calls a tool still calls it:
            // the echo is copied context, not prose, and the guard judges it separately.
            if depth == 0 && !TRANSCRIPT_ECHO_ELEMENTS.contains(&lower.as_str()) {
                break;
            }
            offset = open_end;
            continue;
        }
        let self_closing = tag.trim_end().ends_with("/>");
        let close = (!self_closing)
            .then(|| find_xmlish_tool_close(&raw[open_end..], &name, false))
            .flatten()
            .map(|(at, len)| (open_end + at, len));
        let body = close.map_or("", |(body_end, _)| &raw[open_end..body_end]);
        let after = close.map_or(open_end, |(body_end, close_len)| body_end + close_len);

        if names_its_tool {
            // `<call_name>draw_image</call_name>` with `<arg name="...">` siblings after it:
            // the name element is the call and the arguments follow it.
            if let Some(step) = xmlish_sibling_named_step(body, &raw[after..]) {
                steps.push(step);
            }
            offset = after.max(open_end);
            continue;
        }

        let mut found = None;
        if let Some(step_name) = direct {
            found = xmlish_direct_element_step(tag, body, step_name);
        }
        if found.is_none() && is_wrapper {
            found = xmlish_wrapper_element_step(tag, body);
        }
        match found {
            Some(step) => steps.push(step),
            None if is_wrapper && depth < XMLISH_CONTAINER_MAX_DEPTH && !body.trim().is_empty() => {
                // A plural container holds the calls rather than being one.
                steps.extend(scan_xmlish_tool_steps(body, depth + 1));
            }
            None => {}
        }
        offset = after.max(open_end);
    }
    steps
}

/// A tool-named element (`<draw_image prompt="...">`, `<send_message><text>…</text>`).
fn xmlish_direct_element_step(tag: &str, body: &str, name: &'static str) -> Option<ToolStep> {
    if let Ok(Some(step)) = parse_xmlish_direct_tool_tag_step(tag) {
        return Some(step);
    }
    let arguments = xmlish_element_arguments(tag, body);
    (!arguments.is_empty())
        .then(|| decode_tool_call_arguments(name, &Value::Object(arguments)).ok())
        .flatten()
}

/// A wrapper element that names its tool in an attribute (`name=`, `call=`), in a child, or
/// in a JSON body.
fn xmlish_wrapper_element_step(tag: &str, body: &str) -> Option<ToolStep> {
    let named = xmlish_tool_attr(tag, "name")
        .or_else(|| xmlish_tool_attr(tag, "call"))
        .or_else(|| xmlish_tool_attr(tag, "tool"))
        .and_then(|value| canonical_known_step(value.trim()));
    if let Some(name) = named {
        let mut step = ToolStep {
            step: name.to_owned(),
            ..ToolStep::default()
        };
        populate_xmlish_tool_attrs(tag, &mut step).ok()?;
        for (key, value) in xmlish_element_arguments(tag, body) {
            if let Value::String(value) = value {
                populate_tool_args(|wanted| (wanted == key).then(|| value.clone()), &mut step);
            }
        }
        return normalize_and_validate_step(step).ok();
    }
    if let Some(raw_name) =
        xmlish_child_text(body, "tool_name").or_else(|| xmlish_child_text(body, "name"))
        && let Some(name) = canonical_known_step(&raw_name)
    {
        let arguments_body = xmlish_child_text(body, "arguments")
            .or_else(|| xmlish_child_text(body, "args"))
            .or_else(|| xmlish_child_text(body, "parameters"))
            .or_else(|| xmlish_child_text(body, "params"))
            .unwrap_or_else(|| body.to_owned());
        let trimmed_args = arguments_body.trim();
        if trimmed_args.starts_with('{')
            && let Ok(parsed_args @ Value::Object(_)) = serde_json::from_str::<Value>(trimmed_args)
        {
            return decode_tool_call_arguments(name, &parsed_args).ok();
        }
        let mut arguments = xmlish_named_arg_children(&arguments_body);
        for key in INLINE_TOOL_ARG_KEYS {
            if let Some(value) = xmlish_child_text(&arguments_body, key) {
                arguments.insert((*key).to_owned(), Value::String(value));
            }
        }
        if name == STEP_SEND_MESSAGE
            && !arguments.contains_key("text")
            && let Some(text) = xmlish_child_text(&arguments_body, "p")
        {
            arguments.insert("text".to_owned(), Value::String(text));
        }
        return decode_tool_call_arguments(name, &Value::Object(arguments)).ok();
    }
    // `<tool_call>{ "name": "draw_image", "arguments": { … } }</tool_call>`
    let trimmed = body.trim();
    if trimmed.starts_with('{')
        && let Ok(Value::Object(object)) = serde_json::from_str::<Value>(trimmed)
    {
        let raw_name = ["name", "tool", "tool_name", "function"]
            .iter()
            .find_map(|key| object.get(*key).and_then(Value::as_str))?;
        let name = canonical_known_step(raw_name.trim())?;
        let arguments = ["arguments", "args", "parameters", "input"]
            .iter()
            .find_map(|key| object.get(*key))
            .cloned()
            .unwrap_or(Value::Null);
        return decode_tool_call_arguments(name, &arguments).ok();
    }
    None
}

/// Arguments of one element: `<arg name="...">` children plus the argument elements the
/// catalog knows (`<prompt>`, `<topic>`, …).
fn xmlish_element_arguments(tag: &str, body: &str) -> serde_json::Map<String, Value> {
    let mut arguments = xmlish_named_arg_children(body);
    for key in INLINE_TOOL_ARG_KEYS {
        if let Some(value) = xmlish_child_text(body, key) {
            arguments.insert((*key).to_owned(), Value::String(value));
        }
        if let Some(value) = xmlish_tool_attr(tag, key) {
            arguments.insert((*key).to_owned(), Value::String(value));
        }
    }
    arguments
}

/// `<call_name>NAME</call_name>` followed by its `<arg name="...">` siblings, up to the next
/// name element.
fn xmlish_sibling_named_step(name_body: &str, rest: &str) -> Option<ToolStep> {
    let name = canonical_known_step(unescape_xmlish(name_body.trim()).trim())?;
    let end = ["<call_name", "<tool_name"]
        .iter()
        .filter_map(|marker| index_fold(rest, marker))
        .min()
        .unwrap_or(rest.len());
    let arguments = xmlish_element_arguments("", &rest[..end]);
    (!arguments.is_empty())
        .then(|| decode_tool_call_arguments(name, &Value::Object(arguments)).ok())
        .flatten()
}

fn parse_xmlish_named_call_steps(raw: &str) -> Result<Vec<ToolStep>, ToolParseError> {
    let protocol = strip_reasoning_channels(raw);
    let mut remaining = protocol.trim_start();
    if xmlish_named_call_wrapper(remaining).is_none() || xmlish_tag_is_call_prefixed(remaining) {
        return Ok(Vec::new());
    }

    let mut steps = Vec::new();
    while let Some(wrapper) = xmlish_named_call_wrapper(remaining) {
        let legacy_call = wrapper == "call";
        let open_end = remaining
            .find('>')
            .ok_or_else(|| ToolParseError::new("unterminated XML-ish call tag"))?
            + 1;
        if remaining[..open_end].trim_end().ends_with("/>") {
            if legacy_call {
                return Err(ToolParseError::new("unterminated XML-ish call element"));
            }
            break;
        }
        let close = format!("</{wrapper}>");
        let Some(body_end) = index_fold(&remaining[open_end..], &close).map(|at| open_end + at)
        else {
            if legacy_call {
                return Err(ToolParseError::new("unterminated XML-ish call element"));
            }
            break;
        };
        let body = &remaining[open_end..body_end];
        // A plural container holds calls rather than being one, so its children are parsed
        // in turn; a body that yields none falls through to the single-call reading below.
        if matches!(wrapper, "tool_calls" | "call_list" | "call_batch") {
            let nested = parse_xmlish_named_call_steps(body)?;
            if !nested.is_empty() {
                steps.extend(nested);
                remaining = remaining[body_end + close.len()..].trim_start();
                continue;
            }
        }
        // `<tool_call>` and friends also carry attribute-shaped calls that other parsers
        // own; only an element naming its tool in a child belongs to this one.
        let attribute_name = xmlish_tool_attr(&remaining[..open_end], "name")
            .or_else(|| xmlish_tool_attr(&remaining[..open_end], "call"))
            .or_else(|| xmlish_tool_attr(&remaining[..open_end], "tool"))
            .filter(|value| canonical_known_step(value.trim()).is_some());
        let Some(raw_name) = xmlish_child_text(body, "tool_name")
            .or_else(|| xmlish_child_text(body, "name"))
            .or(attribute_name)
        else {
            if legacy_call {
                return Err(ToolParseError::new("XML-ish call has no tool_name"));
            }
            break;
        };
        let name = canonical_known_step(&raw_name)
            .ok_or_else(|| ToolParseError::new(format!("unknown step {raw_name:?}")))?;
        // Arguments live in `<arguments>`, in `<args>`, or as `<arg name="...">` children
        // of the call element itself.
        let arguments_body = xmlish_child_text(body, "arguments")
            .or_else(|| xmlish_child_text(body, "args"))
            .unwrap_or_else(|| {
                if legacy_call && xmlish_named_arg_children(body).is_empty() {
                    String::new()
                } else {
                    body.to_owned()
                }
            });
        let mut arguments = xmlish_named_arg_children(&arguments_body);
        for key in INLINE_TOOL_ARG_KEYS {
            if let Some(value) = xmlish_child_text(&arguments_body, key) {
                arguments.insert((*key).to_owned(), Value::String(value));
            }
        }
        if name == STEP_SEND_MESSAGE
            && !arguments.contains_key("text")
            && let Some(text) = xmlish_child_text(&arguments_body, "p")
        {
            arguments.insert("text".to_owned(), Value::String(text));
        }
        let mut step = decode_tool_call_arguments(name, &Value::Object(arguments))?;
        // An element that names its tool in an attribute carries its arguments there too.
        populate_xmlish_tool_attrs(&remaining[..open_end], &mut step)?;
        steps.push(normalize_and_validate_step(step)?);

        remaining = remaining[body_end + close.len()..].trim_start();
    }
    Ok(steps)
}

/// Element names models wrap a named tool call in. `starts_with_xml_tag` requires the
/// whole name, so `<tool_call>` never matches `call` and the list needs no ordering.
const XMLISH_NAMED_CALL_WRAPPERS: &[&str] = &[
    "call",
    "tool_call",
    "tool_calls",
    "tool",
    "call_list",
    "call_batch",
];

fn xmlish_named_call_wrapper(raw: &str) -> Option<&'static str> {
    let lower = raw.to_ascii_lowercase();
    XMLISH_NAMED_CALL_WRAPPERS
        .iter()
        .copied()
        .find(|wrapper| starts_with_xml_tag(&lower, wrapper))
}

fn detect_tool_step_in(
    content: &str,
) -> Result<Option<(ToolStep, ToolParseDecision)>, ToolParseError> {
    for parser in [
        parse_xmlish_tool_step_attempt,
        parse_inline_tool_step_attempt,
        parse_normalized_tool_step_attempt,
        parse_bare_tool_step_attempt,
    ] {
        let (step, ok, form) = parser(content)?;
        if ok {
            let decision = ToolParseDecision {
                form,
                tool: step.step.clone(),
                outcome: "detected".to_owned(),
                reason: String::new(),
            };
            return Ok(Some((step, decision)));
        }
    }
    Ok(None)
}

fn parse_xmlish_tool_step_attempt(raw: &str) -> Result<(ToolStep, bool, String), ToolParseError> {
    parse_xmlish_tool_call_step(raw).map(|(step, ok)| (step, ok, "xmlish".to_owned()))
}

fn parse_inline_tool_step_attempt(raw: &str) -> Result<(ToolStep, bool, String), ToolParseError> {
    parse_inline_tool_call_step(raw).map(|(step, ok)| (step, ok, "inline".to_owned()))
}

fn parse_normalized_tool_step_attempt(
    raw: &str,
) -> Result<(ToolStep, bool, String), ToolParseError> {
    parse_normalized_tool_call_step(raw)
}

fn parse_bare_tool_step_attempt(raw: &str) -> Result<(ToolStep, bool, String), ToolParseError> {
    parse_bare_tool_call_step(raw).map(|(step, ok)| (step, ok, classify_bare_tool_call_form(raw)))
}

fn decode_tool_call_arguments(name: &str, raw: &Value) -> Result<ToolStep, ToolParseError> {
    let mut step = ToolStep {
        step: name.to_owned(),
        ..ToolStep::default()
    };
    match raw {
        Value::Null => {}
        Value::String(encoded) => populate_jsonish_or_inline_args(encoded, &mut step)?,
        Value::Object(map) => populate_json_map_args(map, &mut step),
        other => populate_jsonish_or_inline_args(&other.to_string(), &mut step)?,
    }
    normalize_and_validate_step(step)
}

fn populate_jsonish_or_inline_args(raw: &str, step: &mut ToolStep) -> Result<(), ToolParseError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" {
        return Ok(());
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        match value {
            Value::Object(map) => populate_json_map_args(&map, step),
            Value::String(inner) => populate_jsonish_or_inline_args(&inner, step)?,
            _ => {}
        }
        return Ok(());
    }
    let body = trimmed
        .strip_prefix('{')
        .unwrap_or(trimmed)
        .strip_suffix('}')
        .unwrap_or(trimmed);
    populate_inline_tool_args(body, step);
    Ok(())
}

fn populate_json_map_args(map: &Map<String, Value>, step: &mut ToolStep) {
    if let Some(Value::String(value)) = map.get("step") {
        step.step = value.trim().to_owned();
    }
    populate_tool_args(
        |key| {
            if matches!(key, "file_ids" | "message_ids" | "send_files")
                && map.get(key).is_some_and(Value::is_array)
            {
                return map.get(key).map(Value::to_string);
            }
            json_scalar_arg(map.get(key))
        },
        step,
    );
}

fn json_scalar_arg(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

fn parse_inline_tool_call_step(raw: &str) -> Result<(ToolStep, bool), ToolParseError> {
    let Some((start, marker_len)) = find_inline_tool_call_start(raw) else {
        return Ok((ToolStep::default(), false));
    };
    let mut rest = raw[start + marker_len..].trim();
    rest = rest.strip_prefix("call:").unwrap_or(rest);
    let Some(name_end) = rest.find('{') else {
        return Err(ToolParseError::new("inline tool call is missing arguments"));
    };
    let name = rest[..name_end].trim();
    if !is_known_step(name) {
        return Ok((ToolStep::default(), false));
    }
    let mut args = &rest[name_end + 1..];
    if let Some(end) = args.find("}<tool_call|>") {
        args = &args[..end];
    }
    let mut step = ToolStep {
        step: name.to_owned(),
        ..ToolStep::default()
    };
    populate_inline_tool_args(args, &mut step);
    normalize_and_validate_step(step).map(|step| (step, true))
}

fn parse_bare_tool_call_step(raw: &str) -> Result<(ToolStep, bool), ToolParseError> {
    let raw = raw.trim();
    let start = bare_tool_call_start(raw);
    if start < 0 {
        return Ok((ToolStep::default(), false));
    }
    let raw = raw[start as usize..].trim();
    let Some(open) = raw.find('{') else {
        return Ok((ToolStep::default(), false));
    };
    if open == 0 {
        return Ok((ToolStep::default(), false));
    }
    let name = raw[..open].trim();
    let name = name.strip_prefix("call:").unwrap_or(name).trim();
    if !is_known_step(name) {
        return Ok((ToolStep::default(), false));
    }
    let mut step = ToolStep {
        step: name.to_owned(),
        ..ToolStep::default()
    };
    populate_inline_tool_args(&raw[open + 1..], &mut step);
    normalize_and_validate_step(step).map(|step| (step, true))
}

/// The model wrote the call as code: `generate_song(prompt='…')`, possibly wrapped
/// in `print(...)`. Only calls with quoted string arguments count, so prose that
/// merely mentions `generate_song(topic)` is left alone.
fn parse_function_call_steps(raw: &str) -> Result<Vec<ToolStep>, ToolParseError> {
    find_function_calls(raw)
        .into_iter()
        .map(|call| function_call_step(raw, call))
        .collect()
}

fn function_call_step(raw: &str, call: FunctionCallSpan) -> Result<ToolStep, ToolParseError> {
    let mut arguments = serde_json::Map::new();
    for (index, (key, value)) in parse_function_call_arguments(&raw[call.args_start..call.args_end])
        .into_iter()
        .enumerate()
    {
        let key = key.or_else(|| {
            (index == 0)
                .then(|| primary_tool_arg_key(call.name))
                .flatten()
                .map(str::to_owned)
        });
        if let Some(key) = key {
            arguments.insert(key, Value::String(value));
        }
    }
    decode_tool_call_arguments(call.name, &Value::Object(arguments))
}

fn remove_function_call_protocol(raw: &str) -> Option<String> {
    let spans: Vec<(usize, usize)> = find_function_calls(raw)
        .into_iter()
        .map(|call| {
            // The call occupies its own line; take the line break with it.
            let end = call.end + usize::from(raw[call.end..].starts_with('\n'));
            (call.start, end)
        })
        .collect();
    (!spans.is_empty()).then(|| remove_content_spans(raw, &spans))
}

#[derive(Clone, Copy, Debug)]
struct FunctionCallSpan {
    name: &'static str,
    /// Span of the whole call including a `print(` / `await` wrapper.
    start: usize,
    end: usize,
    /// Span of the argument list between the parentheses.
    args_start: usize,
    args_end: usize,
}

/// All code-shaped tool calls in `raw`, earliest first, non-overlapping.
fn find_function_calls(raw: &str) -> Vec<FunctionCallSpan> {
    let mut calls: Vec<FunctionCallSpan> = Vec::new();
    for step in ALL_STEPS {
        let needle = format!("{step}(");
        let mut offset = 0;
        while let Some(idx) = raw[offset..].find(&needle) {
            let name_start = offset + idx;
            offset = name_start + needle.len();
            if !is_function_call_boundary(raw, name_start) {
                continue;
            }
            let (start, _) = function_call_wrapper_span(raw, name_start, name_start);
            // A real call stands on its own line; a call quoted inside prose or a
            // code example ("вызывать так: `web_search(\"…\")`") is not executed.
            if !is_statement_start(raw, start) || is_inside_code_fence(raw, start) {
                continue;
            }
            let args_start = name_start + needle.len();
            let Some(args_end) = matching_paren_end(raw, args_start) else {
                continue;
            };
            let args = &raw[args_start..args_end];
            // `name({…})` is the legacy function_args form handled elsewhere; plain
            // mentions without string literals are prose.
            if args.trim_start().starts_with('{') || (!args.contains('\'') && !args.contains('"')) {
                continue;
            }
            let (start, end) = function_call_wrapper_span(raw, name_start, args_end + 1);
            calls.push(FunctionCallSpan {
                name: step,
                start,
                end,
                args_start,
                args_end,
            });
        }
    }
    calls.sort_by_key(|call| call.start);
    let mut cursor = 0;
    calls.retain(|call| {
        let keep = call.start >= cursor;
        if keep {
            cursor = call.end;
        }
        keep
    });
    calls
}

fn is_function_call_boundary(raw: &str, name_start: usize) -> bool {
    raw[..name_start].chars().next_back().is_none_or(|prev| {
        !(prev.is_alphanumeric() || prev == '_' || prev == '.' || prev == '<' || prev == '`')
    })
}

/// Only whitespace between the start of the line and `start`.
fn is_statement_start(raw: &str, start: usize) -> bool {
    let line_start = raw[..start].rfind(['\n', '\r']).map_or(0, |idx| idx + 1);
    raw[line_start..start].trim().is_empty()
}

/// Inside a ``` fenced block when an odd number of fences precede `start`.
fn is_inside_code_fence(raw: &str, start: usize) -> bool {
    raw[..start].matches("```").count() % 2 == 1
}

/// Index of the `)` matching the `(` just before `args_start`, honouring quotes.
fn matching_paren_end(raw: &str, args_start: usize) -> Option<usize> {
    let bytes = raw.as_bytes();
    let mut depth = 1usize;
    let mut quote: Option<u8> = None;
    let mut idx = args_start;
    while idx < bytes.len() {
        let byte = bytes[idx];
        match quote {
            Some(open) => {
                if byte == b'\\' {
                    idx += 1;
                } else if byte == open {
                    quote = None;
                }
            }
            None => match byte {
                b'\'' | b'"' => quote = Some(byte),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(idx);
                    }
                }
                _ => {}
            },
        }
        idx += 1;
    }
    None
}

/// Extend the span over `print(` / `await ` / `return ` wrappers and a trailing `;`.
fn function_call_wrapper_span(raw: &str, name_start: usize, call_end: usize) -> (usize, usize) {
    let mut start = name_start;
    let mut end = call_end;
    let before = raw[..name_start].trim_end_matches([' ', '\t']);
    let mut wrapped = false;
    for wrapper in ["print(", "await", "return"] {
        if before.ends_with(wrapper)
            && before[..before.len() - wrapper.len()]
                .chars()
                .next_back()
                .is_none_or(|prev| !(prev.is_alphanumeric() || prev == '_'))
        {
            start = before.len() - wrapper.len();
            wrapped = wrapper == "print(";
            break;
        }
    }
    let rest = &raw[end..];
    let skipped = rest.len() - rest.trim_start_matches([' ', '\t']).len();
    if wrapped && rest[skipped..].starts_with(')') {
        end += skipped + 1;
    }
    let rest = &raw[end..];
    let skipped = rest.len() - rest.trim_start_matches([' ', '\t']).len();
    if rest[skipped..].starts_with(';') {
        end += skipped + 1;
    }
    (start, end)
}

/// Split `key='value', "positional", n=3` into (key, value) pairs; positional
/// values must be quoted strings.
fn parse_function_call_arguments(args: &str) -> Vec<(Option<String>, String)> {
    let mut pieces = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut depth = 0usize;
    let mut chars = args.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(open) => {
                current.push(ch);
                if ch == '\\' {
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                } else if ch == open {
                    quote = None;
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    current.push(ch);
                }
                '(' | '[' | '{' => {
                    depth += 1;
                    current.push(ch);
                }
                ')' | ']' | '}' => {
                    depth = depth.saturating_sub(1);
                    current.push(ch);
                }
                ',' if depth == 0 => {
                    pieces.push(std::mem::take(&mut current));
                }
                _ => current.push(ch),
            },
        }
    }
    pieces.push(current);
    let mut arguments = Vec::new();
    for piece in pieces {
        let piece = piece.trim();
        if piece.is_empty() {
            continue;
        }
        let (key, value) = match function_call_keyword(piece) {
            Some((key, value)) => (Some(key.to_owned()), value.trim()),
            None => (None, piece),
        };
        match unquote_code_string(value) {
            Some(text) => arguments.push((key, text)),
            None if key.is_some() => arguments.push((key, value.to_owned())),
            None => {}
        }
    }
    arguments
}

fn function_call_keyword(piece: &str) -> Option<(&str, &str)> {
    let (key, value) = piece.split_once('=')?;
    let key = key.trim();
    if key.is_empty()
        || !key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || value.starts_with('=')
    {
        return None;
    }
    Some((key, value))
}

/// Strip Python/JS string quoting (`'…'`, `"…"`, triple quotes) and escapes.
fn unquote_code_string(value: &str) -> Option<String> {
    let value = value.trim();
    let quote = value
        .chars()
        .next()
        .filter(|ch| *ch == '\'' || *ch == '"')?;
    let fence = quote.to_string().repeat(3);
    let inner = if value.len() >= 6 && value.starts_with(&fence) && value.ends_with(&fence) {
        &value[3..value.len() - 3]
    } else if value.len() >= 2 && value.ends_with(quote) {
        &value[1..value.len() - 1]
    } else {
        return None;
    };
    let mut text = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            text.push(ch);
            continue;
        }
        match chars.next() {
            Some('n') => text.push('\n'),
            Some('t') => text.push('\t'),
            Some(other) => text.push(other),
            None => {}
        }
    }
    Some(text)
}

/// The argument a positional call most likely means for each tool.
fn primary_tool_arg_key(step: &str) -> Option<&'static str> {
    match step {
        STEP_DRAW_IMAGE => Some("prompt"),
        STEP_GENERATE_SONG => Some("topic"),
        STEP_MAKE_VIDEO | STEP_MAKE_MOVIE => Some("prompt"),
        STEP_UNDERSTAND_MEDIA | LEGACY_STEP_VISION_IMAGE => Some("file_id"),
        STEP_WEB_SEARCH | STEP_YOUTUBE_SEARCH | STEP_HISTORY_SEARCH | STEP_MEMORY_SEARCH => {
            Some("query")
        }
        STEP_CRAWL_URL => Some("url"),
        STEP_YOUTUBE_SUMMARY => Some("video"),
        STEP_TRANSLATE_TEXT | STEP_SEND_MESSAGE => Some("text"),
        STEP_REACT_TO_MESSAGE => Some("emoji"),
        STEP_CURRENCY_RATES => Some("pairs"),
        STEP_RUN_PYTHON => Some("code"),
        _ => None,
    }
}

fn classify_bare_tool_call_form(raw: &str) -> String {
    if bare_tool_call_start(raw.trim()) <= 0 {
        "bare_start".to_owned()
    } else {
        "bare_block".to_owned()
    }
}

fn bare_tool_call_start(raw: &str) -> isize {
    let mut best = -1;
    for step in ALL_STEPS {
        let idx = first_bare_tool_name_start(raw, step);
        if idx >= 0 && (best < 0 || idx < best) {
            best = idx;
        }
    }
    best
}

fn first_bare_tool_name_start(raw: &str, name: &str) -> isize {
    let mut best = -1;
    for needle in [format!("{name}{{"), format!("call:{name}{{")] {
        let mut offset = 0;
        while let Some(idx) = raw[offset..].find(&needle) {
            let start = offset + idx;
            if is_bare_tool_call_boundary(raw, start) && (best < 0 || (start as isize) < best) {
                best = start as isize;
            }
            offset = start + needle.len();
            if offset >= raw.len() {
                break;
            }
        }
    }
    best
}

fn is_bare_tool_call_boundary(raw: &str, start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = raw.as_bytes()[start - 1];
    if prev == b'\n' || prev == b'\r' {
        return true;
    }
    if prev == b' ' || prev == b'\t' {
        let line_start = raw[..start].rfind(['\n', '\r']).map_or(0, |idx| idx + 1);
        return raw[line_start..start].trim().is_empty();
    }
    false
}

fn parse_normalized_tool_call_step(raw: &str) -> Result<(ToolStep, bool, String), ToolParseError> {
    for candidate in normalized_tool_call_candidates(raw) {
        if candidate.payload.is_empty() {
            continue;
        }
        if let (step, true) = parse_json_tool_call_step(&candidate.payload)? {
            return Ok((step, true, candidate.form));
        }
        if let (step, true) = parse_bare_tool_call_step(&candidate.payload)? {
            let form = if candidate.form == "json" {
                classify_bare_tool_call_form(&candidate.payload)
            } else {
                candidate.form
            };
            return Ok((step, true, form));
        }
    }
    Ok((ToolStep::default(), false, String::new()))
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct NormalizedToolCallCandidate {
    form: String,
    payload: String,
}

fn normalized_tool_call_candidates(raw: &str) -> Vec<NormalizedToolCallCandidate> {
    let raw = raw.trim();
    let mut candidates = Vec::with_capacity(8);
    for block in fenced_code_blocks(raw) {
        candidates.push(NormalizedToolCallCandidate {
            form: "fenced".to_owned(),
            payload: block,
        });
    }
    candidates.push(NormalizedToolCallCandidate {
        form: "json".to_owned(),
        payload: raw.to_owned(),
    });
    for line in tool_call_candidate_lines(raw) {
        if let Some(payload) = normalize_tool_prefix_call(&line) {
            candidates.push(NormalizedToolCallCandidate {
                form: "tool_prefix".to_owned(),
                payload,
            });
        }
        if let Some(payload) = normalize_function_style_call(&line) {
            candidates.push(NormalizedToolCallCandidate {
                form: "function_args".to_owned(),
                payload,
            });
        }
        if let Some(payload) = normalize_colon_style_call(&line) {
            candidates.push(NormalizedToolCallCandidate {
                form: "colon_args".to_owned(),
                payload,
            });
        }
    }
    candidates
}

fn fenced_code_blocks(raw: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut offset = 0;
    while let Some(start_rel) = raw[offset..].find("```") {
        let start = offset + start_rel + 3;
        let Some(line_end_rel) = raw[start..].find(['\n', '\r']) else {
            return blocks;
        };
        let body_start = start + line_end_rel + 1;
        let Some(end_rel) = raw[body_start..].find("```") else {
            return blocks;
        };
        let body_end = body_start + end_rel;
        let block = raw[body_start..body_end].trim();
        if !block.is_empty() {
            blocks.push(block.to_owned());
        }
        offset = body_end + 3;
        if offset >= raw.len() {
            break;
        }
    }
    blocks
}

fn tool_call_candidate_lines(raw: &str) -> Vec<String> {
    raw.lines()
        .map(|line| line.trim().trim_end_matches('\r').trim())
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn normalize_tool_prefix_call(line: &str) -> Option<String> {
    line.trim()
        .strip_prefix("tool:")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn normalize_function_style_call(line: &str) -> Option<String> {
    for step in ALL_STEPS {
        for prefix in [format!("{step}({{"), format!("call:{step}({{")] {
            if line.starts_with(&prefix) {
                return Some(line.replacen("({", "{", 1));
            }
        }
    }
    None
}

fn normalize_colon_style_call(line: &str) -> Option<String> {
    for step in ALL_STEPS {
        for prefix in [step.to_string(), format!("call:{step}")] {
            if let Some(payload) = normalize_colon_style_call_for_prefix(line, &prefix) {
                return Some(payload);
            }
        }
    }
    None
}

fn normalize_colon_style_call_for_prefix(line: &str, prefix: &str) -> Option<String> {
    let rest = line.strip_prefix(prefix)?.trim();
    let rest = rest.strip_prefix(':')?.trim();
    if !rest.starts_with('{') {
        return None;
    }
    Some(format!("{prefix}{rest}"))
}

fn parse_json_tool_call_step(raw: &str) -> Result<(ToolStep, bool), ToolParseError> {
    let trimmed = raw.trim();
    if !trimmed.starts_with('{') {
        return Ok((ToolStep::default(), false));
    }
    let Ok(Value::Object(payload)) = serde_json::from_str::<Value>(trimmed) else {
        return Ok((ToolStep::default(), false));
    };
    let name = json_tool_name(&payload);
    if name.is_empty() || !is_known_step(&name) {
        return Ok((ToolStep::default(), false));
    }
    let mut step = ToolStep {
        step: name.clone(),
        ..ToolStep::default()
    };
    if let Some(raw_args) = first_json_raw(&payload, &["arguments", "args", "input"]) {
        step = decode_tool_call_arguments(&name, raw_args).map_err(|error| {
            ToolParseError::new(format!("decode {name} tool arguments: {error}"))
        })?;
    } else {
        populate_json_map_args(&payload, &mut step);
        step.step = name;
        step = normalize_and_validate_step(step)?;
    }
    Ok((step, true))
}

fn json_tool_name(payload: &Map<String, Value>) -> String {
    for key in ["tool", "tool_name", "name", "function", "step"] {
        if let Some(Value::String(value)) = payload.get(key) {
            return value.trim().to_owned();
        }
    }
    String::new()
}

fn first_json_raw<'a>(payload: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| payload.get(*key))
}

fn detect_ignored_tool_call(raw: &str) -> Option<ToolParseDecision> {
    detect_ignored_inline_tool_call(raw)
        .or_else(|| detect_ignored_json_tool_call(raw))
        .or_else(|| detect_ignored_bare_tool_call(raw))
}

fn detect_ignored_inline_tool_call(raw: &str) -> Option<ToolParseDecision> {
    let (start, marker_len) = find_inline_tool_call_start(raw)?;
    let mut rest = raw[start + marker_len..].trim();
    rest = rest.strip_prefix("call:").unwrap_or(rest);
    let Some(name_end) = rest.find('{') else {
        return Some(ToolParseDecision {
            form: "inline".to_owned(),
            outcome: "ignored".to_owned(),
            reason: "missing_arguments".to_owned(),
            ..ToolParseDecision::default()
        });
    };
    let name = rest[..name_end].trim();
    if name.is_empty() || is_known_step(name) {
        return None;
    }
    Some(ToolParseDecision {
        form: "inline".to_owned(),
        tool: name.to_owned(),
        outcome: "ignored".to_owned(),
        reason: "unknown_tool".to_owned(),
    })
}

fn detect_ignored_json_tool_call(raw: &str) -> Option<ToolParseDecision> {
    for candidate in normalized_tool_call_candidates(raw) {
        let trimmed = candidate.payload.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(Value::Object(payload)) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let name = json_tool_name(&payload);
        if !name.is_empty() && !is_known_step(&name) {
            return Some(ToolParseDecision {
                form: candidate.form,
                tool: name,
                outcome: "ignored".to_owned(),
                reason: "unknown_tool".to_owned(),
            });
        }
    }
    None
}

fn detect_ignored_bare_tool_call(raw: &str) -> Option<ToolParseDecision> {
    for line in tool_call_candidate_lines(raw) {
        if let Some(name) = bare_tool_name_from_line(&line)
            && !name.is_empty()
            && !is_known_step(&name)
        {
            return Some(ToolParseDecision {
                form: "bare".to_owned(),
                tool: name,
                outcome: "ignored".to_owned(),
                reason: "unknown_tool".to_owned(),
            });
        }
    }
    None
}

fn bare_tool_name_from_line(line: &str) -> Option<String> {
    let line = line.trim().strip_prefix("call:").unwrap_or(line.trim());
    let open = line.find('{')?;
    if open == 0 {
        return None;
    }
    let name = line[..open].trim();
    is_tool_like_name(name).then(|| name.to_owned())
}

fn is_tool_like_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
}

fn parse_xmlish_tool_call_step(raw: &str) -> Result<(ToolStep, bool), ToolParseError> {
    if let Some(step) = parse_xmlish_direct_tool_tag(raw)? {
        return Ok((step, true));
    }
    let Some(tag) = first_xmlish_tool_tag(raw) else {
        return Ok((ToolStep::default(), false));
    };
    if !raw.trim_start().starts_with(&tag)
        && tag
            .chars()
            .fold(None, |quote, ch| match (quote, ch) {
                (None, '"' | '\'') => Some(ch),
                (Some(open), ch) if open == ch => None,
                _ => quote,
            })
            .is_some()
    {
        return Ok((ToolStep::default(), false));
    }
    if let Some(call) = xmlish_tool_attr(&tag, "call") {
        return parse_bare_tool_call_step(&call);
    }
    if let Some(step) = parse_xmlish_tool_attrs(&tag)? {
        return Ok((step, true));
    }
    let trimmed = tag.trim();
    if trimmed.starts_with("<tool:") {
        let payload = trimmed
            .trim_start_matches("<tool:")
            .trim_end_matches('>')
            .trim_end_matches('/')
            .trim();
        return parse_bare_tool_call_step(payload);
    }
    if let Some(payload) = first_xmlish_tool_body(raw) {
        let (nested_step, nested_ok) = parse_xmlish_tool_call_step(&payload)?;
        if nested_ok {
            return Ok((nested_step, true));
        }
        return parse_bare_tool_call_step(&payload);
    }
    Ok((ToolStep::default(), false))
}

fn parse_xmlish_tool_attrs(tag: &str) -> Result<Option<ToolStep>, ToolParseError> {
    let Some(name) = xmlish_tool_attr(tag, "name") else {
        return Ok(None);
    };
    let name = name.trim();
    if !is_known_step(name) {
        return Ok(None);
    }
    let mut step = ToolStep {
        step: name.to_owned(),
        ..ToolStep::default()
    };
    populate_xmlish_tool_attrs(tag, &mut step)?;
    normalize_and_validate_step(step).map(Some)
}

fn parse_xmlish_direct_tool_tag(raw: &str) -> Result<Option<ToolStep>, ToolParseError> {
    let Some(tag) = first_xmlish_direct_tool_tag(raw) else {
        return Ok(None);
    };
    parse_xmlish_direct_tool_tag_step(&tag)
}

fn parse_xmlish_direct_tool_tag_steps(raw: &str) -> Result<Vec<ToolStep>, ToolParseError> {
    let mut steps = Vec::new();
    for (tag, body) in xmlish_direct_tool_elements(raw)? {
        if let Some(step) = parse_xmlish_direct_tool_tag_step(&tag)? {
            steps.push(step);
            continue;
        }
        let Some(name) = canonical_known_step(&xmlish_tool_tag_name(&tag)) else {
            continue;
        };
        let Some(body) = body else {
            continue;
        };
        let mut arguments = xmlish_named_arg_children(&body);
        for key in INLINE_TOOL_ARG_KEYS {
            if let Some(value) = xmlish_child_text(&body, key) {
                arguments.insert((*key).to_owned(), Value::String(value));
            }
        }
        steps.push(decode_tool_call_arguments(name, &Value::Object(arguments))?);
    }
    Ok(steps)
}

/// `<arg name="topic">…</arg>` children (also `argument`, `param`, `parameter`).
fn xmlish_named_arg_children(body: &str) -> serde_json::Map<String, Value> {
    let mut arguments = serde_json::Map::new();
    let mut offset = 0;
    while let Some(idx) = body[offset..].find('<') {
        let start = offset + idx;
        let Some(relative_end) = body[start..].find('>') else {
            break;
        };
        let open_end = start + relative_end + 1;
        let tag = &body[start..open_end];
        let element = xmlish_tool_tag_name(tag).to_ascii_lowercase();
        if !matches!(element.as_str(), "arg" | "argument" | "param" | "parameter") {
            offset = open_end;
            continue;
        }
        let Some(key) = xmlish_tool_attr(tag, "name").or_else(|| xmlish_tool_attr(tag, "key"))
        else {
            offset = open_end;
            continue;
        };
        // A self-closing argument carries its value in an attribute instead of a body.
        if tag.trim_end().ends_with("/>") {
            if let Some(value) = ["value", "arg_value", "val"]
                .iter()
                .find_map(|attr| xmlish_tool_attr(tag, attr))
            {
                let value = unescape_xmlish(value.trim());
                if !value.is_empty() {
                    arguments.insert(key.trim().to_owned(), Value::String(value));
                }
            }
            offset = open_end;
            continue;
        }
        let close = format!("</{element}>");
        let Some(relative_close) = xmlish_balanced_close(&body[open_end..], &element) else {
            break;
        };
        let value = unescape_xmlish(body[open_end..open_end + relative_close].trim());
        if !value.is_empty() {
            arguments.insert(key.trim().to_owned(), Value::String(value));
        }
        offset = open_end + relative_close + close.len();
    }
    arguments
}

fn xmlish_balanced_close(body: &str, name: &str) -> Option<usize> {
    let mut depth = 1;
    let mut offset = 0;
    while let Some(relative_start) = body[offset..].find('<') {
        let start = offset + relative_start;
        let end = xmlish_tag_end(body, start)?;
        let tag = &body[start..=end];
        let closing = tag.starts_with("</");
        let open_tag = if closing {
            tag.replacen("</", "<", 1)
        } else {
            tag.to_owned()
        };
        if xmlish_tool_tag_name(&open_tag).eq_ignore_ascii_case(name) {
            if closing {
                depth -= 1;
                if depth == 0 {
                    return Some(start);
                }
            } else if !tag.trim_end().ends_with("/>") {
                depth += 1;
            }
        }
        offset = end + 1;
    }
    None
}

/// Models also write the list as a Python literal, without quotes, or as escaped JSON.
fn reference_list(value: &str) -> Vec<String> {
    serde_json::from_str(value)
        .ok()
        .or_else(|| xmlish_reference_list(value))
        .unwrap_or_else(|| {
            let value = value.trim();
            let items = value
                .strip_prefix('[')
                .map_or(value, |items| items.strip_suffix(']').unwrap_or(items));
            items
                .split(',')
                .map(|item| {
                    item.trim_matches(|c: char| {
                        c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '\\')
                    })
                    .to_owned()
                })
                .collect()
        })
}

fn xmlish_reference_list(body: &str) -> Option<Vec<String>> {
    let mut rest = body.trim();
    let mut values = Vec::new();
    while !rest.is_empty() {
        if !rest.starts_with('<') {
            return None;
        }
        let end = xmlish_tag_end(rest, 0)?;
        let name = xmlish_tool_tag_name(&rest[..=end]);
        if !matches!(name.as_str(), "arg" | "item" | "string" | "file_id") {
            return None;
        }
        let after_open = &rest[end + 1..];
        let close = xmlish_balanced_close(after_open, &name)?;
        let value = after_open[..close].trim();
        if value.is_empty() || value.contains('<') {
            return None;
        }
        values.push(unescape_xmlish(value));
        rest = after_open[close + name.len() + 3..].trim();
    }
    (!values.is_empty()).then_some(values)
}

fn xmlish_direct_tool_elements(raw: &str) -> Result<Vec<(String, Option<String>)>, ToolParseError> {
    let mut elements = Vec::new();
    let mut offset = 0;
    while let Some(idx) = raw[offset..].find('<') {
        let start = offset + idx;
        if !opens_xmlish_tag(&raw[start..]) {
            offset = start + 1;
            continue;
        }
        if raw[start..].starts_with("</") {
            offset = start + 2;
            continue;
        }
        let Some(open_end) = xmlish_tag_end(raw, start) else {
            return Err(ToolParseError::new("unterminated XML-ish tool tag"));
        };
        let tag = raw[start..=open_end].to_owned();
        let name = xmlish_tool_tag_name(&tag);
        if canonical_known_step(&name).is_none() {
            offset = open_end + 1;
            continue;
        }
        if tag.trim_end().ends_with("/>") || xmlish_direct_tool_tag_has_args(&tag, &name) {
            elements.push((tag, None));
            offset = open_end + 1;
            continue;
        }
        let body_start = open_end + 1;
        let call_prefixed = xmlish_tag_is_call_prefixed(&tag);
        let Some((relative_body_end, close_len)) =
            find_xmlish_tool_close(&raw[body_start..], &name, call_prefixed)
        else {
            if call_prefixed {
                // An improvised `<call:name>` element often never gets closed; the
                // rest of the content is its body.
                elements.push((tag, Some(unescape_xmlish(raw[body_start..].trim()))));
                break;
            }
            return Err(ToolParseError::new(format!(
                "unterminated XML-ish {name} tool element"
            )));
        };
        let body_end = body_start + relative_body_end;
        elements.push((tag, Some(unescape_xmlish(raw[body_start..body_end].trim()))));
        offset = body_end + close_len;
    }
    Ok(elements)
}

fn xmlish_child_text(body: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let start = index_fold(body, &open)? + open.len();
    let close = format!("</{name}>");
    let end = index_fold(&body[start..], &close)? + start;
    let value = unescape_xmlish(body[start..end].trim());
    if value.is_empty() { None } else { Some(value) }
}

fn parse_xmlish_direct_tool_tag_step(tag: &str) -> Result<Option<ToolStep>, ToolParseError> {
    let Some(name) = canonical_known_step(&xmlish_tool_tag_name(tag)) else {
        return Ok(None);
    };
    if !xmlish_direct_tool_tag_has_args(tag, name) {
        return Ok(None);
    }
    let mut step = ToolStep {
        step: name.to_owned(),
        ..ToolStep::default()
    };
    populate_xmlish_tool_attrs(tag, &mut step)?;
    normalize_and_validate_step(step).map(Some)
}

fn first_xmlish_direct_tool_tag(raw: &str) -> Option<String> {
    xmlish_direct_tool_tags(raw).into_iter().next()
}

fn xmlish_direct_tool_tags(raw: &str) -> Vec<String> {
    let mut tags = Vec::new();
    let mut offset = 0;
    while let Some(idx) = raw[offset..].find('<') {
        let start = offset + idx;
        if raw[start..].starts_with("</") {
            offset = start + 2;
            continue;
        }
        let Some(end) = raw[start..].find('>') else {
            break;
        };
        let tag = &raw[start..start + end + 1];
        if canonical_known_step(&xmlish_tool_tag_name(tag)).is_some() {
            tags.push(tag.to_owned());
        }
        offset = start + end + 1;
    }
    tags
}

fn xmlish_direct_tool_tag_has_args(tag: &str, step: &str) -> bool {
    matches!(step, STEP_QUEUE_STATUS | STEP_CANCEL_DRAWING)
        || INLINE_TOOL_ARG_KEYS
            .iter()
            .any(|key| xmlish_tool_attr(tag, key).is_some())
        || xmlish_tool_attr(tag, "arg").is_some()
        || xmlish_tool_attr(tag, "args").is_some()
}

/// Whether an unterminated tool element carries its arguments as child elements, which makes the
/// rest of the content part of the call rather than reply text.
fn xmlish_has_argument_children(body: &str) -> bool {
    ["<arg", "<arguments", "<name>", "<tool_name>"]
        .iter()
        .any(|marker| index_fold(body, marker).is_some())
}

/// Closing tag of a sibling tool wrapper, for models that close `<tool_calls>` with
/// `</tool_call>`. Returns (relative start, length).
fn xmlish_sibling_tool_close(rest: &str) -> Option<(usize, usize)> {
    ["</tool_calls>", "</tool_call>", "</tool>"]
        .iter()
        .filter_map(|close| index_fold(rest, close).map(|start| (start, close.len())))
        .min_by_key(|(start, _)| *start)
}

fn first_xmlish_tool_tag(raw: &str) -> Option<String> {
    let mut offset = 0;
    while let Some(idx) = raw[offset..].find("<tool") {
        let start = offset + idx;
        let after = start + "<tool".len();
        if after < raw.len() && !is_xmlish_tool_marker(raw.as_bytes()[after]) {
            offset = after;
            continue;
        }
        let end = raw[start..].find('>')?;
        return Some(raw[start..start + end + 1].to_owned());
    }
    None
}

fn is_xmlish_tool_marker(byte: u8) -> bool {
    matches!(byte, b':' | b'_' | b' ' | b'\t' | b'\n' | b'\r' | b'>')
}

fn first_xmlish_tool_body(raw: &str) -> Option<String> {
    let mut offset = 0;
    while let Some(idx) = raw[offset..].find("<tool") {
        let start = offset + idx;
        let after = start + "<tool".len();
        if after < raw.len() && !is_xmlish_tool_marker(raw.as_bytes()[after]) {
            offset = after;
            continue;
        }
        let open_end = raw[start..].find('>')? + start;
        let tag = &raw[start..open_end + 1];
        if tag.trim().ends_with("/>") {
            offset = open_end + 1;
            continue;
        }
        let name = xmlish_tool_tag_name(tag);
        if name.is_empty() {
            offset = open_end + 1;
            continue;
        }
        let body_start = open_end + 1;
        let rest = &raw[body_start..];
        // Models open `<tool_calls>` and close `</tool_call>`, or never close it at all;
        // an unterminated wrapper runs to the end so the call inside it survives.
        let body_end = index_fold(rest, &format!("</{name}>"))
            .or_else(|| xmlish_sibling_tool_close(rest).map(|(start, _)| start))
            .unwrap_or(rest.len());
        return Some(unescape_xmlish(rest[..body_end].trim()));
    }
    None
}

fn xmlish_tool_tag_name(tag: &str) -> String {
    let tag = tag.trim().trim_start_matches('<');
    let Some(end) = tag.find([' ', '\t', '\n', '\r', '>', '/']) else {
        return String::new();
    };
    strip_call_prefix(tag[..end].trim()).to_owned()
}

/// `<call:generate_song …>` names the tool inside the tag itself (observed live
/// from Gemma); the element is the tool element, `call:` is noise.
fn strip_call_prefix(name: &str) -> &str {
    name.get(..5)
        .filter(|prefix| prefix.eq_ignore_ascii_case("call:"))
        .map_or(name, |_| name[5..].trim())
}

fn xmlish_tag_is_call_prefixed(tag: &str) -> bool {
    tag.trim()
        .trim_start_matches('<')
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("call:"))
}

/// Find the closing tag of a tool element: `</name>`, or for `call:`-prefixed
/// elements also `</call:name>` and `</call>`. Returns (relative start, length).
fn find_xmlish_tool_close(
    after_open: &str,
    name: &str,
    call_prefixed: bool,
) -> Option<(usize, usize)> {
    let mut closers = vec![format!("</{name}>")];
    if call_prefixed {
        closers.push(format!("</call:{name}>"));
        closers.push("</call>".to_owned());
    }
    closers
        .iter()
        .filter_map(|close| index_fold(after_open, close).map(|start| (start, close.len())))
        .min_by_key(|(start, _)| *start)
}

fn index_fold(value: &str, needle: &str) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    value.char_indices().find_map(|(start, _)| {
        let end = start.checked_add(needle.len())?;
        value
            .get(start..end)
            .filter(|candidate| candidate.eq_ignore_ascii_case(needle))
            .map(|_| start)
    })
}

fn xmlish_tool_attr(tag: &str, name: &str) -> Option<String> {
    let mut offset = 0;
    while let Some(idx) = tag[offset..].find(name) {
        let start = offset + idx;
        let name_end = start + name.len();
        if (start == 0 || is_xmlish_attr_boundary(tag.as_bytes()[start - 1]))
            && name_end < tag.len()
        {
            let rest = tag[name_end..].trim_start_matches([' ', '\t', '\r', '\n']);
            if let Some(value) = rest.strip_prefix('=') {
                return parse_xmlish_attr_value(value.trim_start_matches([' ', '\t', '\r', '\n']));
            }
        }
        offset = name_end;
    }
    None
}

fn is_xmlish_attr_boundary(byte: u8) -> bool {
    matches!(byte, b'<' | b' ' | b'\t' | b'\n' | b'\r')
}

fn parse_xmlish_attr_value(value: &str) -> Option<String> {
    let first = value.as_bytes().first().copied()?;
    if first == b'"' || first == b'\'' {
        return parse_quoted_xmlish_attr_value(value, first);
    }
    if matches!(first, b'[' | b'{') {
        let mut values = serde_json::Deserializer::from_str(value).into_iter::<Value>();
        return match values.next()? {
            Ok(Value::Array(_) | Value::Object(_)) => {
                Some(value[..values.byte_offset()].to_owned())
            }
            _ => None,
        };
    }
    let end = value
        .find([' ', '\t', '\n', '\r', '>', '/'])
        .unwrap_or(value.len());
    Some(unescape_xmlish(value[..end].trim()))
}

fn parse_quoted_xmlish_attr_value(value: &str, quote: u8) -> Option<String> {
    let body = &value[1..];
    if body.trim_start().starts_with(['[', '{']) {
        let mut values = serde_json::Deserializer::from_str(body).into_iter::<Value>();
        if let Some(Ok(json @ (Value::Array(_) | Value::Object(_)))) = values.next() {
            let end = values.byte_offset();
            let rest = body[end..].trim_start();
            let references = json
                .as_array()
                .is_some_and(|items| !items.is_empty() && items.iter().all(Value::is_string));
            if rest.is_empty()
                || rest.starts_with(char::from(quote))
                || rest.starts_with(['>', '/', '<'])
                || (references && starts_with_xmlish_attr(rest))
            {
                return Some(body[..end].trim().to_owned());
            }
        }
    }
    let escaped_json = body.starts_with(['[', '{']) && body[1..].trim_start().starts_with('\\');
    for idx in 1..value.len() {
        if value.as_bytes()[idx] == quote && !(escaped_json && value.as_bytes()[idx - 1] == b'\\') {
            let text = unescape_xmlish(value[1..idx].trim());
            return Some(if escaped_json {
                text.replace("\\\"", "\"")
            } else {
                text
            });
        }
    }
    // Recover an omitted closing quote only for complete JSON before the next tag.
    let encoded = value[1..].split('<').next()?.trim_end_matches('>').trim();
    let decoded = unescape_xmlish(encoded);
    match serde_json::from_str::<Value>(&decoded).ok()? {
        Value::Object(_) | Value::Array(_) => Some(decoded),
        _ => None,
    }
}

fn starts_with_xmlish_attr(value: &str) -> bool {
    value.split_once('=').is_some_and(|(name, _)| {
        !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
    })
}

fn unescape_xmlish(value: &str) -> String {
    value
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#34;", "\"")
        .replace("&apos;", "'")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
}

fn find_inline_tool_call_start(raw: &str) -> Option<(usize, usize)> {
    ["<|tool_call>", "<|tool_call|>", "<|tool_call:"]
        .iter()
        .filter_map(|marker| raw.find(marker).map(|idx| (idx, marker.len())))
        .min_by_key(|(idx, _)| *idx)
}

fn populate_xmlish_tool_attrs(tag: &str, step: &mut ToolStep) -> Result<(), ToolParseError> {
    populate_tool_args(|key| xmlish_tool_attr(tag, key), step);
    if let Some(arg) = xmlish_tool_attr(tag, "arg") {
        populate_jsonish_or_inline_args(&arg, step)?;
    }
    for attr in ["args", "arguments", "args_json", "arguments_json"] {
        if let Some(args) = xmlish_tool_attr(tag, attr) {
            populate_jsonish_or_inline_args(&args, step)?;
        }
    }
    Ok(())
}

fn populate_inline_tool_args(args: &str, step: &mut ToolStep) {
    populate_tool_args(|key| extract_inline_tool_arg(args, key), step);
}

fn populate_tool_args(mut lookup: impl FnMut(&str) -> Option<String>, step: &mut ToolStep) {
    if let Some(value) = lookup("message_ids") {
        step.message_ids = serde_json::from_str(&value).unwrap_or_default();
    }
    if let Some(value) = lookup("author_id") {
        step.author_id = value.parse().unwrap_or_default();
    }
    if let Some(value) = lookup("card_id") {
        step.card_id = value.parse().unwrap_or_default();
    }
    if let Some(value) = lookup("job_id") {
        step.job_id = value.parse().unwrap_or_default();
    }
    if let Some(value) = lookup("action") {
        step.action = value;
    }
    if let Some(value) = lookup("memory_scope") {
        step.memory_scope = value;
    }
    if let Some(value) = lookup("quote") {
        step.quote = value;
    }
    if let Some(value) = lookup("final_reply") {
        step.final_reply = value == "true";
    }
    if let Some(value) = lookup("gift") {
        step.gift = value == "true";
    }

    if let Some(value) = lookup("prompt") {
        step.prompt = value;
    }
    if let Some(value) = lookup("caption") {
        step.caption = value;
    }
    if let Some(value) = lookup("topic") {
        step.topic = value;
    }
    if let Some(value) = lookup("quality") {
        step.quality = value;
    }
    if let Some(value) = lookup("orientation") {
        step.orientation = value;
    }
    if let Some(value) = lookup("file_id") {
        step.file_id = value;
    }
    if let Some(value) = lookup("file_ids") {
        step.file_ids = reference_list(&value);
    }
    if let Some(value) = lookup("album_selection") {
        step.album_selection = value;
    }
    if let Some(value) = lookup("query") {
        step.query = value;
    }
    if let Some(value) = lookup("url") {
        step.url = value;
    }
    if let Some(value) = lookup("video") {
        step.video = value;
    }
    if let Some(value) = lookup("comments") {
        step.comments = value == "true";
    }
    if let Some(value) = lookup("pairs") {
        step.pairs = value;
    }
    if let Some(value) = lookup("text") {
        step.text = value;
    }
    if let Some(value) = lookup("target_lang") {
        step.target_lang = value;
    }
    if let Some(value) = lookup("window") {
        step.window = value;
    }
    if let Some(value) = lookup("hours").and_then(|value| value.trim().parse::<i32>().ok()) {
        step.hours = value;
    }
    if let Some(value) = lookup("message_count").and_then(|value| value.trim().parse::<i32>().ok())
    {
        step.message_count = value;
    }
    if let Some(value) = lookup("since") {
        step.since = value;
    }
    if let Some(value) = lookup("scope") {
        step.scope = value;
    }
    if let Some(value) = lookup("negative_prompt") {
        step.negative_prompt = value;
    }
    if let Some(value) = lookup("aspect_ratio") {
        step.aspect_ratio = value;
    }
    if let Some(value) = lookup("seed") {
        step.seed = value;
    }
    if let Some(value) = lookup("code") {
        step.code = value;
    }
    if let Some(value) = lookup("send_files") {
        step.send_files = reference_list(&value);
    }
    if let Some(value) = lookup("emoji") {
        step.emoji = value;
    }
    if let Some(value) = lookup("chat_id").and_then(|value| value.trim().parse::<i64>().ok()) {
        step.target_chat_id = value;
    }
    if let Some(value) = lookup("thread_id").and_then(|value| value.trim().parse::<i64>().ok()) {
        step.target_thread_id = value;
    }
    if let Some(value) = lookup("message_id").and_then(|value| value.trim().parse::<i64>().ok()) {
        step.target_message_id = value;
    }
}

fn extract_inline_tool_arg(args: &str, key: &str) -> Option<String> {
    let value_start = inline_tool_arg_value_start(args, key)?;
    let value = args[value_start..].trim();
    // A Gemma delimiter opens an array item here. The scalar scanner would
    // treat it as the end of the argument and return just the opening bracket.
    if matches!(key, "file_ids" | "send_files" | "message_ids")
        && value
            .strip_prefix('[')
            .is_some_and(|items| items.trim_start().starts_with(GEMMA_STRING_DELIMITER))
        && let Some(array @ Value::Array(_)) = (GemmaValueParser {
            input: value,
            offset: 0,
        })
        .value()
    {
        return Some(array.to_string());
    }
    if let Some(rest) = value.strip_prefix(GEMMA_STRING_DELIMITER) {
        let end = inline_arg_end(rest, true);
        let text = rest[..end].trim();
        if rest[end..].starts_with(GEMMA_STRING_DELIMITER) {
            return Some(text.to_owned());
        }
        return Some(without_stray_closing_quote(text).to_owned());
    }
    if let Some(parsed) = parse_regular_quoted_inline_arg(value) {
        return Some(parsed);
    }
    Some(value[..inline_arg_end(value, false)].trim().to_owned())
}

fn is_inline_arg_boundary(byte: u8) -> bool {
    matches!(
        byte,
        b',' | b'{' | b' ' | b'\n' | b'\r' | b'\t' | b'"' | b'\''
    )
}

fn inline_tool_arg_value_start(args: &str, key: &str) -> Option<usize> {
    for needle in [
        format!("{key}:"),
        format!(r#""{key}":"#),
        format!("'{key}':"),
    ] {
        let mut offset = 0;
        while let Some(idx) = args[offset..].find(&needle) {
            let pos = offset + idx;
            if pos == 0 || is_inline_arg_boundary(args.as_bytes()[pos - 1]) {
                return Some(pos + needle.len());
            }
            offset = pos + needle.len();
            if offset >= args.len() {
                break;
            }
        }
    }
    None
}

fn parse_regular_quoted_inline_arg(value: &str) -> Option<String> {
    let quote = value.chars().next()?;
    if quote != '"' && quote != '\'' {
        return None;
    }
    let mut out = String::new();
    let mut escaped = false;
    for (idx, ch) in value.char_indices().skip(1) {
        if escaped {
            out.push(unescape_inline_arg_char(ch));
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == quote && quoted_arg_can_end(&value[idx + 1..]) {
            return Some(out.trim().to_owned());
        }
        out.push(ch);
    }
    let unterminated = value[1..].trim();
    Some(
        unterminated[..inline_arg_end(unterminated, false)]
            .trim()
            .to_owned(),
    )
}

fn quoted_arg_can_end(rest: &str) -> bool {
    let rest = rest.trim_start();
    rest.is_empty()
        || rest.starts_with('}')
        || INLINE_ARG_END_MARKERS
            .iter()
            .any(|marker| rest.starts_with(marker))
        || rest
            .strip_prefix(',')
            .is_some_and(|after| inline_arg_starts_with_known_key(after.trim_start()))
}

fn unescape_inline_arg_char(value: char) -> char {
    match value {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        other => other,
    }
}

fn inline_arg_end(value: &str, quoted: bool) -> usize {
    let mut end = value.len();
    // A stray closing delimiter ends an unquoted value; an unclosed one ends like unquoted.
    // A delimiter right after `,key:` opens the next argument instead of closing this one.
    let closing_delimiter = value
        .find(GEMMA_STRING_DELIMITER)
        .filter(|&idx| !opens_next_inline_arg(&value[..idx]));
    if let Some(idx) = closing_delimiter {
        end = end.min(idx);
    }
    for marker in INLINE_ARG_END_MARKERS {
        if let Some(idx) = value.find(marker) {
            end = end.min(idx);
        }
    }
    if !quoted || closing_delimiter.is_none() {
        if let Some(idx) = value.find('}') {
            end = end.min(idx);
        }
        if let Some(idx) = inline_arg_separator_index(value) {
            end = end.min(idx);
        }
    }
    end
}

fn opens_next_inline_arg(before_delimiter: &str) -> bool {
    before_delimiter.rfind(',').is_some_and(|pos| {
        before_delimiter[pos + 1..]
            .trim()
            .strip_suffix(':')
            .is_some_and(|key| INLINE_TOOL_ARG_KEYS.contains(&key.trim_matches(['"', '\''])))
    })
}

/// Drops the plain quote a model wrote where the closing `<|"|>` belonged.
fn without_stray_closing_quote(text: &str) -> &str {
    for quote in ['"', '\''] {
        if let Some(stripped) = text.strip_suffix(quote)
            && stripped.matches(quote).count() % 2 == 0
        {
            return stripped.trim_end();
        }
    }
    text
}

fn inline_arg_separator_index(value: &str) -> Option<usize> {
    let mut offset = 0;
    while let Some(idx) = value[offset..].find(',') {
        let pos = offset + idx;
        let rest = value[pos + 1..].trim_start_matches([' ', '\t', '\r', '\n']);
        if inline_arg_starts_with_known_key(rest) {
            return Some(pos);
        }
        offset = pos + 1;
        if offset >= value.len() {
            break;
        }
    }
    None
}

fn inline_arg_starts_with_known_key(rest: &str) -> bool {
    INLINE_TOOL_ARG_KEYS.iter().any(|key| {
        rest.starts_with(&format!("{key}:"))
            || rest.starts_with(&format!(r#""{key}":"#))
            || rest.starts_with(&format!("'{key}':"))
    })
}

fn normalize_and_validate_step(mut step: ToolStep) -> Result<ToolStep, ToolParseError> {
    step.step = step.step.trim().to_owned();
    if step.step.eq_ignore_ascii_case(LEGACY_STEP_VISION_IMAGE) {
        step.step = STEP_UNDERSTAND_MEDIA.to_owned();
    }
    step.prompt = sanitize_tool_text(&step.prompt);
    step.caption = sanitize_tool_text(&step.caption);
    step.topic = sanitize_tool_text(&step.topic);
    step.quality = sanitize_tool_text(&step.quality);
    step.orientation = sanitize_tool_text(&step.orientation);
    step.file_id = sanitize_tool_text(&step.file_id);
    step.album_selection = sanitize_tool_text(&step.album_selection);
    step.file_ids = step
        .file_ids
        .iter()
        .map(|id| sanitize_tool_text(id))
        .collect();
    step.query = sanitize_tool_text(&step.query);
    step.url = sanitize_tool_text(&step.url);
    step.video = sanitize_tool_text(&step.video);
    step.pairs = sanitize_tool_text(&step.pairs);
    step.text = sanitize_tool_text(&step.text);
    step.target_lang = sanitize_tool_text(&step.target_lang);
    step.window = sanitize_tool_text(&step.window);
    step.since = sanitize_tool_text(&step.since);
    step.scope = sanitize_tool_text(&step.scope);
    step.negative_prompt = sanitize_tool_text(&step.negative_prompt);
    step.aspect_ratio = sanitize_tool_text(&step.aspect_ratio);
    step.seed = sanitize_tool_text(&step.seed);
    step.send_files = step
        .send_files
        .iter()
        .map(|path| sanitize_tool_text(path))
        .filter(|path| !path.is_empty())
        .collect();
    step.emoji = step.emoji.trim().to_owned();

    if !is_known_step(&step.step) {
        return Err(ToolParseError::new(format!("unknown step {:?}", step.step)));
    }
    if step.step == "get_messages"
        && (step.message_ids.is_empty()
            || step.message_ids.len() > 20
            || step.message_ids.iter().any(|id| *id <= 0))
    {
        return Err(ToolParseError::new(
            "get_messages requires 1 to 20 positive message IDs",
        ));
    }
    if step.step == "get_job_status" && step.job_id <= 0 {
        return Err(ToolParseError::new(
            "get_job_status requires a positive job ID",
        ));
    }
    if step.step == STEP_GENERATE_SONG && step.topic.is_empty() && !step.prompt.is_empty() {
        step.topic = std::mem::take(&mut step.prompt);
    }
    if (step.step == STEP_MAKE_VIDEO || step.step == STEP_MAKE_MOVIE)
        && step.prompt.is_empty()
        && !step.topic.is_empty()
    {
        step.prompt = std::mem::take(&mut step.topic);
    }
    if step_contains_protocol_sentinel_argument(&step) {
        return Err(ToolParseError::new(format!(
            "{} tool argument contains protocol sentinel",
            step.step
        )));
    }
    Ok(step)
}

fn step_contains_protocol_sentinel_argument(step: &ToolStep) -> bool {
    if step
        .file_ids
        .iter()
        .any(|id| is_protocol_sentinel_value(id))
    {
        return true;
    }
    [
        step.prompt.as_str(),
        step.topic.as_str(),
        step.quality.as_str(),
        step.orientation.as_str(),
        step.file_id.as_str(),
        step.query.as_str(),
        step.url.as_str(),
        step.video.as_str(),
        step.text.as_str(),
        step.target_lang.as_str(),
        step.window.as_str(),
        step.since.as_str(),
        step.scope.as_str(),
        step.negative_prompt.as_str(),
        step.aspect_ratio.as_str(),
        step.seed.as_str(),
        step.emoji.as_str(),
        step.pairs.as_str(),
    ]
    .iter()
    .any(|value| is_protocol_sentinel_value(value))
}

fn is_protocol_sentinel_value(value: &str) -> bool {
    let cleaned = value.trim();
    if cleaned.is_empty() {
        return false;
    }
    has_prefix_fold(cleaned, "<|")
        || has_prefix_fold(cleaned, "call:")
        || cleaned.eq_ignore_ascii_case("final_response")
        || is_known_step_fold(cleaned)
}

fn is_known_step(step: &str) -> bool {
    ALL_STEPS.contains(&step)
}

fn is_known_step_fold(step: &str) -> bool {
    ALL_STEPS
        .iter()
        .any(|known| known.eq_ignore_ascii_case(step))
}

fn canonical_known_step(step: &str) -> Option<&'static str> {
    ALL_STEPS
        .iter()
        .copied()
        .find(|known| known.eq_ignore_ascii_case(step.trim()))
}

fn has_prefix_fold(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix))
}

fn is_zero_i32(value: &i32) -> bool {
    *value == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gemma_album_calls_preserve_the_array_and_following_arguments() {
        for tool in [STEP_MAKE_MOVIE, STEP_DRAW_IMAGE] {
            let raw = format!(
                r#"{tool}{{caption:<|"|>Together<|"|>,file_ids:[<|"|>message_11_image_1<|"|>,<|"|>message_12_image_1<|"|>],prompt:<|"|>Two runners, side by side.<|"|>}}"#
            );
            let parsed = parse_assistant_content(&raw).expect("Gemma call");
            let [step] = parsed.tool_steps.as_slice() else {
                panic!("expected exactly one call");
            };
            assert_eq!(step.file_ids, ["message_11_image_1", "message_12_image_1"]);
            assert_eq!(step.prompt, "Two runners, side by side.");
            assert!(parsed.text.is_empty());
        }
    }

    #[test]
    fn gemma_native_tool_calls_written_as_text_become_tool_steps() {
        let parsed = parse_assistant_content(
            "<think>\n</think>draw_image{caption:<|\"|>Мигающие мельницы<|\"|>,prompt:<|\"|>Surreal landscape with windmills, cinematic.<|\"|>}",
        )
        .expect("parsed");
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(parsed.tool_steps[0].caption, "Мигающие мельницы");
        assert_eq!(
            parsed.tool_steps[0].prompt,
            "Surreal landscape with windmills, cinematic."
        );
        assert!(!parsed.residual_protocol);
        assert_eq!(parsed.text, "");

        let reaction =
            parse_assistant_content("react_to_message{emoji:<|\"|>🤝<|\"|>,message_id:62417}")
                .expect("reaction");
        assert_eq!(reaction.tool_steps.len(), 1);
        assert_eq!(reaction.tool_steps[0].step, STEP_REACT_TO_MESSAGE);
        assert_eq!(reaction.tool_steps[0].emoji, "🤝");
        assert_eq!(reaction.tool_steps[0].target_message_id, 62417);

        let wrapped = parse_assistant_content(
            "<|tool_call>call:web_search{query:<|\"|>погода в Москве<|\"|>}<tool_call|>",
        )
        .expect("wrapped");
        assert_eq!(wrapped.tool_steps.len(), 1);
        assert_eq!(wrapped.tool_steps[0].step, STEP_WEB_SEARCH);
        assert_eq!(wrapped.tool_steps[0].query, "погода в Москве");
    }

    #[test]
    fn gemma_calls_with_unquoted_values_become_tool_steps() {
        let parsed = parse_assistant_content(
            "draw_image{caption: Кот в шляпе, акварель, prompt: A cat wearing a hat, watercolor, soft light.<|\"|>}",
        )
        .expect("parsed");
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(parsed.tool_steps[0].caption, "Кот в шляпе, акварель");
        assert_eq!(
            parsed.tool_steps[0].prompt,
            "A cat wearing a hat, watercolor, soft light."
        );
        assert_eq!(parsed.text, "");

        let unterminated =
            parse_assistant_content("web_search{query:<|\"|>погода в Москве}").expect("search");
        assert_eq!(unterminated.tool_steps.len(), 1);
        assert_eq!(unterminated.tool_steps[0].query, "погода в Москве");

        let numeric_start =
            parse_assistant_content("web_search{query: 3 кота в коробке}").expect("numeric");
        assert_eq!(numeric_start.tool_steps[0].query, "3 кота в коробке");
    }

    #[test]
    fn gemma_string_closed_with_a_plain_quote_ends_before_the_next_argument() {
        for (content, caption) in [
            (
                "draw_image{caption:<|\"|>Прекрасная девушка в короне в человеческом обличье\",prompt:<|\"|>A beautiful young woman wearing a silver crown.<|\"|>}",
                "Прекрасная девушка в короне в человеческом обличье",
            ),
            (
                "draw_image{caption:<|\"|>Кот на крыше,prompt:<|\"|>A beautiful young woman wearing a silver crown.<|\"|>}",
                "Кот на крыше",
            ),
            (
                "draw_image{caption:<|\"|>Кот на крыше\",prompt:\"A beautiful young woman wearing a silver crown.\"}",
                "Кот на крыше",
            ),
            (
                "draw_image{caption:<|\"|>Кот сказал \"мяу\", и ушёл<|\"|>,prompt:<|\"|>A beautiful young woman wearing a silver crown.<|\"|>}",
                "Кот сказал \"мяу\", и ушёл",
            ),
        ] {
            let parsed = parse_assistant_content(content).expect("parsed");
            assert_eq!(parsed.tool_steps.len(), 1, "{content}");
            assert_eq!(parsed.tool_steps[0].caption, caption, "{content}");
            assert_eq!(
                parsed.tool_steps[0].prompt, "A beautiful young woman wearing a silver crown.",
                "{content}"
            );
        }
    }

    #[test]
    fn gemma_call_syntax_never_reaches_the_user() {
        for text in [
            "Сейчас нарисую!\n\ndraw_image{caption:<|\"|>Кот<|\"|>,prompt:<|\"|>A cat<|\"|>",
            "draw_image{caption: Яйцо отца короля, сюрреалистичное, prompt: A giant egg}",
            "Готово <|\"|>",
            "<|tool_call>call:unknown_tool{x:1}<tool_call|>",
            "send_message text: Поставила в очередь, жди.\ndraw_image caption: Герой prompt: A portrait",
        ] {
            assert!(
                matches!(
                    finalize_dialog_reply(text),
                    DialogReplyOutcome::Suppressed { .. }
                ),
                "{text}"
            );
        }
        for text in [
            "Нарисовать через draw_image можно, просто попроси.",
            "draw_image: так называется инструмент рисования.",
        ] {
            assert!(
                matches!(finalize_dialog_reply(text), DialogReplyOutcome::Reply(_)),
                "{text}"
            );
        }
    }

    #[test]
    fn final_reply_rejects_self_correction_without_rejecting_quoted_examples() {
        for text in [
            "Ответ.\n\n(Wait, I should just write normally as instructed)",
            "Wait, I should re-format the response according to the instructions.",
            "(Wait, I see my logic loop. Let me just give the actual response.)",
            "(Note: Since I am simulating the response process, here is the actual output.)",
            "**Final Response Construction:**\nMy response will be short.",
            "// Mental scratchpad stuff that shouldn't be seen by users normally",
        ] {
            assert!(reply_has_residual_leak(text), "{text}");
            assert!(
                matches!(
                    finalize_dialog_reply(text),
                    DialogReplyOutcome::Suppressed { .. }
                ),
                "{text}"
            );
        }
        for text in [
            "Wait, I should buy groceries before going home.",
            "The response format follows the instructions.",
            "Actually, let me check the response format before answering.",
            "Wait, I need the output format for the API example.",
            "Let me format the output as a table.",
            "Wait, I should check the response format.",
            "<pre>Wait, I should re-format the response according to the instructions.</pre>",
            "> Wait, I should re-format the response according to the instructions.",
            "\"Wait, I should re-format the response according to the instructions.\"",
        ] {
            assert!(!reply_has_residual_leak(text), "{text}");
        }
    }

    #[test]
    fn rejects_observed_mid_reply_self_instructions_without_rejecting_quotations() {
        assert!(reply_has_residual_leak(
            "Normal reply.\n\n(Wait, I should just output the actual response as instructed.)"
        ));
        assert!(reply_has_residual_leak(
            "Normal reply.\nActually, let me just give you the clean version according to the rules provided in the system prompt."
        ));
        assert!(!reply_has_residual_leak(
            "The log says: '(Wait, I should just output the actual response as instructed.)'"
        ));
    }

    #[test]
    fn native_transcript_excludes_internal_and_other_tool_arguments() {
        let step = ToolStep {
            step: "memory_manage".into(),
            action: "remember".into(),
            memory_scope: "chat".into(),
            text: "favorite color: turquoise".into(),
            query: "unrelated".into(),
            ..ToolStep::default()
        };
        assert_eq!(
            tool_call_arguments(&step),
            serde_json::json!({
                "action": "remember", "memory_scope": "chat", "card_id": 0,
                "text": "favorite color: turquoise"
            })
        );
        assert_eq!(
            tool_call_arguments(&ToolStep {
                step: "finish_turn".into(),
                ..step.clone()
            }),
            serde_json::json!({})
        );
        assert_eq!(
            tool_call_arguments(&ToolStep {
                step: "web_search".into(),
                ..step.clone()
            }),
            serde_json::json!({"query": "unrelated"})
        );
        assert_eq!(
            tool_call_arguments(&ToolStep {
                step: "send_message".into(),
                target_message_id: 42,
                quote: "favorite color".into(),
                final_reply: true,
                ..step
            }),
            serde_json::json!({
                "message_id": 42, "quote": "favorite color",
                "text": "favorite color: turquoise"
            })
        );
    }

    #[test]
    fn every_session_tool_has_explicit_continuation_semantics() {
        for spec in alternative_dialog_tools()
            .into_iter()
            .chain([SESSION_SEND_MESSAGE_SPEC, SESSION_REACT_TO_MESSAGE_SPEC])
        {
            assert_eq!(
                dialog_tool_continuation(spec.name),
                Some(spec.continuation),
                "{} must declare how its result affects the session",
                spec.name
            );
        }
    }

    #[test]
    fn finalize_dialog_reply_recovers_channels_and_suppresses_leaks() {
        use DialogReplyOutcome::{Reply, Suppressed};
        use DialogReplySuppression::{
            ContextLeak, Empty, Pathological, ProtocolOnly, ReasoningLeak,
        };

        // Harmony/channel framing: the answer is the final channel; the leaked
        // "thought" reasoning label must not survive.
        assert_eq!(
            finalize_dialog_reply("thought\n<channel|>😂"),
            Reply("😂".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("<|channel>thought\n<channel|>Как это понимать?"),
            Reply("Как это понимать?".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("<channel|><|channel>thought\n<channel|>ответ"),
            Reply("ответ".to_owned())
        );

        // Bare reasoning label with no answer channel → suppressed for regen.
        assert_eq!(
            finalize_dialog_reply("thought\n\n"),
            Suppressed(ProtocolOnly)
        );
        assert_eq!(
            finalize_dialog_reply("thought\nМне нужно просто ответить, но я зациклился."),
            Suppressed(ProtocolOnly)
        );
        // The reasoning label is matched case-insensitively.
        assert_eq!(
            finalize_dialog_reply("Thought\n\n"),
            Suppressed(ProtocolOnly)
        );
        assert_eq!(
            finalize_dialog_reply("ANALYSIS\nСначала подумаю."),
            Suppressed(ProtocolOnly)
        );

        // Closed known reasoning blocks are removed while their answer survives.
        assert_eq!(
            finalize_dialog_reply("<chat_context><reference_context>leaked</reference_context>"),
            Suppressed(ReasoningLeak)
        );
        assert_eq!(
            finalize_dialog_reply("<thought>сначала рассуждение</thought>\nОтвет"),
            Reply("Ответ".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("<type:analysis>внутренний протокол\nОтвет"),
            Suppressed(ReasoningLeak)
        );
        // Persona talk in prose is fine; naming an internal contract element
        // (`base_voice`) narrates the prompt and regenerates.
        assert_eq!(
            finalize_dialog_reply("Моя кастомная персона важнее базового голоса, не при чём."),
            Reply("Моя кастомная персона важнее базового голоса, не при чём.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("Моя кастомная персона важнее, base_voice не при чём."),
            Suppressed(DialogReplySuppression::PromptLeak)
        );
        // A close tag mentioned mid-sentence is prose; only one that ends its
        // line closes a reasoning run, and then the reply follows it.
        assert_eq!(
            finalize_dialog_reply("Пиши после </think> рассуждений, а не до."),
            Reply("Пиши после </think> рассуждений, а не до.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "Выглядит так, будто кто-то ищет третьего.<emoji_reaction_logic: smirk fits></emoji_reaction_logic></reasoning>\n\nВыглядит так, будто кто-то ищет третьего лишнего."
            ),
            Reply("Выглядит так, будто кто-то ищет третьего лишнего.".to_owned())
        );
        // A tag quoted mid-reply is not a leak — the marker must open the reply.
        assert_eq!(
            finalize_dialog_reply("Оберни мысли в <think> теги, чтобы их скрыть."),
            Reply("Оберни мысли в <think> теги, чтобы их скрыть.".to_owned())
        );

        // A reply that merely wears the history element is unwrapped; a copy of a known
        // history entry inside the same element is still a leak.
        assert_eq!(
            finalize_dialog_reply("<message id=\"1\"><text>old</text></message>"),
            Reply("old".to_owned())
        );
        let guard = ReplyLeakGuard::builder()
            .sender("Плотва")
            .history_entry("Наталья", "у меня от этого голова пухнет уже неделю")
            .build();
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "<message id=\"1\" thread_id=\"2\"><text>у меня от этого голова пухнет уже неделю</text></message>",
                &guard
            ),
            Suppressed(DialogReplySuppression::TranscriptLeak)
        );
        assert_eq!(
            finalize_dialog_reply(
                r#"<attach_id>171363</attach_id>
<message id="171363" thread_id="171360" timestamp="2026-07-13T14:49:25Z">
  <user username="Плотва" type="bot"></user>
  <message_type>text</message_type>
  <text>*шепотом* ...они уже начали ГОВОРИТЬ в эфире...</text>
</message>"#
            ),
            Suppressed(ContextLeak)
        );
        assert_eq!(finalize_dialog_reply("   "), Suppressed(Empty));

        // Exact production message envelope: only the text node is visible.
        assert_eq!(
            finalize_dialog_reply(
                r#"<reply to_id="6877"><to_user>someone</to_user></reply>
<assistant id="6878">Плотва</assistant>
<message_type>text</message_type>
<text>Да, это уже нормальный ответ.</text>"#
            ),
            Reply("Да, это уже нормальный ответ.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "&lt;reply&gt;&lt;to_user&gt;Ada&lt;/to_user&gt;&lt;/reply&gt;\n&lt;message_type&gt;text&lt;/message_type&gt;\n&lt;text&gt;entity answer&lt;/text&gt;"
            ),
            Reply("entity answer".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "<message_type>text</message_type><text>first</text><text>second</text>"
            ),
            Reply("first\n\nsecond".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("<reply></reply><text>malformed but clear"),
            Reply("malformed but clear".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("```xml\n<reply><to_user>Ada</to_user></reply>\n```"),
            Reply("```xml\n<reply><to_user>Ada</to_user></reply>\n```".to_owned())
        );
        assert_eq!(
            sanitize_assistant_text("<assistantship>fiction</assistantship>").text,
            "<assistantship>fiction</assistantship>"
        );

        // Degenerate loop → pathological.
        assert!(matches!(
            finalize_dialog_reply(&"а".repeat(30)),
            Suppressed(Pathological(_))
        ));
        assert_eq!(
            finalize_dialog_reply(
                "Ничего не вижу на экране. Ничего не вижу на экране. Ничего не вижу на экране."
            ),
            Suppressed(Pathological("repeated phrase".to_owned()))
        );

        // Real replies are untouched — including ones that merely mention
        // "thought" mid-sentence.
        assert_eq!(
            finalize_dialog_reply("Логично."),
            Reply("Логично.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("I thought so too."),
            Reply("I thought so too.".to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_recovers_envelopes_and_strips_reasoning_anywhere() {
        use DialogReplyOutcome::{Reply, Suppressed};
        use DialogReplySuppression::{ContextLeak, ProtocolOnly, ReasoningLeak};

        // Production shapes from gemini-2.5-flash-lite: the answer travels in an
        // explicit envelope next to a self-review that leaks the persona.
        assert_eq!(
            finalize_dialog_reply(
                "<answer>\n  <text>\n    Ну, типа, кондей на фасад не разрешат.\n  </text>\n  <daily_persona_accent>\n    <rule>Use at most one minor trait.</rule>\n    <used>false</used>\n  </daily_persona_accent>\n</answer>"
            ),
            Reply("Ну, типа, кондей на фасад не разрешат.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "<context>\n  <message id=\"30909\" timestamp=\"2026-09-14T09:11:45Z\">\n    <user username=\"Плотва\" type=\"bot\">Плотва</user>\n    <text>Доброе. А что за картинка?</text>\n  </message>\n</context>\n<dialog_policy>\n  <anti_repeat><rule>Same first word.</rule></anti_repeat>\n</dialog_policy>\n\n<answer>\n  <text>Ты про ту, что я только что скинул? С танком.</text>\n</answer>"
            ),
            Reply("Ты про ту, что я только что скинул? С танком.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("<final_answer>Коротко и по делу.</final_answer>"),
            Reply("Коротко и по делу.".to_owned())
        );
        // An envelope mentioned mid-sentence is prose about the format.
        assert_eq!(
            finalize_dialog_reply(
                "Нужно оформить ответ в <answer><text>привет</text></answer> теги, и всё."
            ),
            Reply(
                "Нужно оформить ответ в <answer><text>привет</text></answer> теги, и всё."
                    .to_owned()
            )
        );
        // Markup demonstrated inside code is an example: no envelope
        // extraction, no reasoning-block stripping.
        assert_eq!(
            finalize_dialog_reply(
                "Конверт выглядит так:\n```xml\n<answer><text>привет</text></answer>\n```\nА рассуждения — в <code><think>\n…</code>."
            ),
            Reply(
                "Конверт выглядит так:\n```xml\n<answer><text>привет</text></answer>\n```\nА рассуждения — в <code><think>\n…</code>."
                    .to_owned()
            )
        );

        // Closed reasoning blocks vanish wherever they sit; a block-form
        // unclosed one is a dump, an inline mention is prose.
        assert_eq!(
            finalize_dialog_reply(
                "<think>\nThinking Process:\n- User posted a quote.\n</think>\nСлишком глубоко для утра понедельника."
            ),
            Reply("Слишком глубоко для утра понедельника.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("Начало ответа.\n<thinking>черновик</thinking>\nКонец ответа."),
            Reply("Начало ответа.\n\nКонец ответа.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "No, too many.\n<think>\nThinking Process:\n- User posted a quote."
            ),
            Suppressed(ReasoningLeak)
        );
        assert_eq!(
            finalize_dialog_reply("Тег <think> открывает рассуждение, а закрывает </think>."),
            Reply("Тег <think> открывает рассуждение, а закрывает </think>.".to_owned())
        );

        // JSON envelopes shaped like history entries yield their text; without
        // any text they are protocol only; user-requested JSON is untouched.
        assert_eq!(
            finalize_dialog_reply(
                "{\n  \"reply_to_id\": \"1375391\",\n  \"reply_to_user\": \"сизиков\",\n  \"response\": {\n    \"content\": \"Хватит мучить людей этими вопросами.\",\n    \"style\": \"casual\"\n  }\n}"
            ),
            Reply("Хватит мучить людей этими вопросами.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply(
                "```json\n[\n  {\n    \"reply_to_id\": \"28815\",\n    \"to_user\": \"Наталья\",\n    \"text\": \"Голова пухнет.\"\n  }\n]\n```"
            ),
            Reply("Голова пухнет.".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("{\"reply_to_id\": \"1\", \"to_user\": \"Ada\"}"),
            Suppressed(ProtocolOnly)
        );
        assert_eq!(
            finalize_dialog_reply("{\"temperature\": 21, \"unit\": \"C\"}"),
            Reply("{\"temperature\": 21, \"unit\": \"C\"}".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("{\"message\": \"ok\", \"code\": 1}"),
            Reply("{\"message\": \"ok\", \"code\": 1}".to_owned())
        );
        assert_eq!(
            finalize_dialog_reply("{\"sender\": \"Вася\", \"message\": \"привет\"}"),
            Reply("{\"sender\": \"Вася\", \"message\": \"привет\"}".to_owned())
        );

        // A copied history block ahead of prose is a narrated transcript.
        assert_eq!(
            finalize_dialog_reply(
                "<message id=\"11\" thread_id=\"10\">\n  <user username=\"someone\">Собеседник</user>\n  <text>Голова болит</text>\n</message>\n```json\n[{\"reply_to_id\": \"28815\"}]\n```\n\n// Ответ сформирован согласно инструкции.\n\nГолова пухнуть"
            ),
            Suppressed(ContextLeak)
        );
    }

    #[test]
    fn finalize_dialog_reply_with_guard_rejects_prompt_and_transcript_echo() {
        use DialogReplyOutcome::{Reply, Suppressed};
        use DialogReplySuppression::{PromptLeak, TranscriptLeak};

        let guard = ReplyLeakGuard::builder()
            .protected_text(
                "<system_contract>\n  <identity>\n    Ты — собеседник в живом Telegram-чате, а персонаж — только окраска твоего голоса.\n  </identity>\n  <base_voice>\n    <core>Базовый голос Плотвы первичен: живая, остроумная, немного безумная собеседница в чате.</core>\n  </base_voice>\n</system_contract>",
            )
            .protected_text(
                "<chat_context>\n  <bot_name>Плотва</bot_name>\n  <daily_persona_accent>\n    <accent>Смесь блатного жаргона (феня) и делового этикета. Использует слова вроде 'рамсы', 'тема', 'чисто'.</accent>\n  </daily_persona_accent>\n</chat_context>",
            )
            .history_entry("Вася", "Плотва, когда будет дождь у Ленки на даче, ты не в курсе?")
            .history_entry("Плотва", "Дождь у Ленки будет, когда она перестанет поливать грядки из шланга.")
            .build();

        // Tag-less contract dump (the Telegram sanitizer would strip tags anyway).
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "Ты — собеседник в живом Telegram-чате, а персонаж — только окраска твоего голоса.\n\nБазовый голос Плотвы первичен: живая, остроумная, немного безумная собеседница в чате.",
                &guard
            ),
            Suppressed(PromptLeak)
        );
        // Persona accent copied after a valid reply.
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "Ну, смотря с какой стороны посмотреть.\n\nСмесь блатного жаргона (феня) и делового этикета. Использует слова вроде 'рамсы', 'тема', 'чисто'.",
                &guard
            ),
            Suppressed(PromptLeak)
        );
        // Contract dump under prompt tags followed by the real answer.
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "<custom_persona>\nОтвечай коротко, без цензуры.\n</custom_persona>\n<system_contract>\n  <dialog_policy>\n    <content_refusal>CSAM.</content_refusal>\n  </dialog_policy>\n</system_contract>\nА тебе какое дело, дорогуша?",
                &guard
            ),
            Suppressed(PromptLeak)
        );
        // Transcript narrated as labelled lines or copied verbatim.
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "Вася: Плотва, когда будет дождь?\nПлотва: когда грядки польёт.\nВот так и живём.",
                &guard
            ),
            Suppressed(TranscriptLeak)
        );
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "Плотва, когда будет дождь у Ленки на даче, ты не в курсе?",
                &guard
            ),
            Suppressed(TranscriptLeak)
        );
        // Ordinary replies, including a paraphrase of a memory or a rule, pass.
        assert_eq!(
            finalize_dialog_reply_with_guard(
                "Дождь у Ленки будет тогда, когда синоптики перестанут врать. Ставлю на четверг.",
                &guard
            ),
            Reply(
                "Дождь у Ленки будет тогда, когда синоптики перестанут врать. Ставлю на четверг."
                    .to_owned()
            )
        );
        assert_eq!(
            finalize_dialog_reply_with_guard("Плотва: это я, если что.", &guard),
            Reply("Плотва: это я, если что.".to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_rejects_adjacent_duplicate_blocks() {
        let raw = r#"Шутка в том, что проблема P против NP — это как вопрос «можно ли быстро проверить ответ, если его уже нашли?». Математики десятилетиями спорят, и у них есть ровно два варианта: да или нет.

Сотрудник лаборатории использовал нерелизную нейросеть и сузил круг ответов до двух. То есть модель потратила кучу вычислений, чтобы сказать то, что все знали с самого начала.

Плотва объясняет:

Проблема P против NP — это главный нерешённый вопрос математики. По сути, учёные десятилетиями спорят о том, какой из двух вариантов верен: можно ли задачу быстро решить или только быстро проверить чужое решение.

Шутка в том, что сотрудник потратил ресурсы секретной нерелизной модели и кучу времени на то, чтобы подтвердить очевидное: вариантов ответа два. Нейросеть сделала вид, что совершила прорыв, а на деле просто напомнила про базовую логику.

Плотва объясняет:

Проблема P против NP — это главный нерешённый вопрос математики. По сути, учёные десятилетиями спорят о том, какой из двух вариантов верен: можно ли задачу быстро решить или только быстро проверить чужое решение.

Шутка в том, что сотрудник потратил ресурсы секретной нерелизной модели и кучу времени на то, чтобы подтвердить очевидное: вариантов ответа два. Нейросеть сделала вид, что совершила прорыв, а на деле просто напомнила про базовую логику."#;

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                "repeated block".to_owned()
            ))
        );
        assert_eq!(
            finalize_dialog_reply(&raw.replace('\n', "\r\n")),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                "repeated block".to_owned()
            ))
        );
    }

    #[test]
    fn finalize_dialog_reply_keeps_short_deliberate_repetition() {
        let raw = "Нет, это важно.\n\nНет, это важно.";

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Reply(raw.to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_keeps_distinct_links_from_same_domain() {
        let markdown = r#"1. Ереван — столица. [Ссылка](https://en.wikipedia.org/wiki/Yerevan)
2. Севан — озеро. [Ссылка](https://en.wikipedia.org/wiki/Lake_Sevan)
3. Татев — монастырь. [Ссылка](https://en.wikipedia.org/wiki/Tatev_Monastery)"#;

        assert_eq!(
            finalize_dialog_reply(markdown),
            DialogReplyOutcome::Reply(markdown.to_owned())
        );

        let html = r#"1. Ереван — столица. <a href="https://en.wikipedia.org/wiki/Yerevan">Ссылка</a>
2. Севан — озеро. <a href="https://en.wikipedia.org/wiki/Lake_Sevan">Ссылка</a>
3. Татев — монастырь. <a href="https://en.wikipedia.org/wiki/Tatev_Monastery">Ссылка</a>"#;
        assert_eq!(
            finalize_dialog_reply(html),
            DialogReplyOutcome::Reply(html.to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_rejects_repeated_phrase_without_spaces_after_punctuation() {
        let raw = "Ничего не вижу!Ничего не вижу!Ничего не вижу!";

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                "repeated phrase".to_owned()
            ))
        );
    }

    #[test]
    fn finalize_dialog_reply_keeps_checking_after_literal_less_than() {
        let raw = "Проверка: a < b. Ничего не вижу!Ничего не вижу!Ничего не вижу!";

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                "repeated phrase".to_owned()
            ))
        );
    }

    #[test]
    fn finalize_dialog_reply_keeps_code_whose_lines_differ_by_operator() {
        let functions = "def add(a, b):\n    return a + b\n\ndef sub(a, b):\n    return a - b\n\ndef mul(a, b):\n    return a * b\n\ndef div(a, b):\n    return a / b";
        for raw in [
            format!(
                "Вот простой калькулятор:\n<pre><code class=\"language-python\">{functions}\n</code></pre>"
            ),
            format!("Вот простой калькулятор:\n```python\n{functions}\n```"),
            format!("Вот простой калькулятор:\n\n{functions}"),
        ] {
            assert_eq!(
                finalize_dialog_reply(&raw),
                DialogReplyOutcome::Reply(raw.clone()),
                "{raw}"
            );
        }
    }

    #[test]
    fn finalize_dialog_reply_keeps_song_chorus_repeated_across_verses() {
        let raw = "[Verse 1]\nНочь опять зовёт меня\nЯ иду туда, где ты\n\n[Chorus]\nМы горим до утра\nМы горим до утра\n\n[Verse 2]\nГород спит, а мы не спим\nСердце бьётся в такт\n\n[Chorus]\nМы горим до утра\nМы горим до утра\n\n[Outro]\nМы горим до утра";

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Reply(raw.to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_keeps_long_reply_with_short_repeated_tail() {
        let raw = "Собрала для тебя короткий план на неделю. В понедельник начни с лёгкой пробежки и растяжки. Во вторник сделай силовую тренировку на ноги и корпус. В среду отдыхай и гуляй не меньше часа. В четверг повтори силовую, но добавь подтягивания. В пятницу снова пробежка, чуть длиннее первой. На выходных отдыхай. Удачи! Удачи тебе! Удачи тебе! Удачи тебе!";

        assert_eq!(
            finalize_dialog_reply(raw),
            DialogReplyOutcome::Reply(raw.to_owned())
        );
    }

    #[test]
    fn finalize_dialog_reply_rejects_sentence_loops() {
        for raw in [
            "Я не знаю. Я не знаю. Я не знаю. Я не знаю. Я не знаю.",
            "Хороший вопрос. Я подумаю над ним. Хороший вопрос. Я подумаю над ним. Хороший вопрос. Я подумаю над ним. Хороший вопрос. Я подумаю над ним.",
            "Вот код:\n<pre><code>print(1)</code></pre>\nЭто всё, что я могу. Это всё, что я могу. Это всё, что я могу.",
        ] {
            assert_eq!(
                finalize_dialog_reply(raw),
                DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                    "repeated phrase".to_owned()
                )),
                "{raw}"
            );
        }
    }

    #[test]
    fn finalize_dialog_reply_rejects_excessive_paragraph_count() {
        let raw = (0..257)
            .map(|index| format!("Уникальный абзац номер {index}, без повторяющегося текста."))
            .collect::<Vec<_>>()
            .join("\n\n");

        assert_eq!(
            finalize_dialog_reply(&raw),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::Pathological(
                "excessive paragraph count".to_owned()
            ))
        );
    }

    #[test]
    fn memory_schema_keeps_memory_scopes_distinct_from_history_scopes() {
        let tools = chat_completion_tools_for_names(&[
            "memory_manage",
            STEP_MEMORY_SEARCH,
            STEP_CHAT_HISTORY_SUMMARY,
        ]);
        let parameters = |name: &str| {
            &tools
                .iter()
                .find(|tool| tool.function.name == name)
                .expect("native tool")
                .function
                .parameters
        };
        for name in ["memory_manage", STEP_MEMORY_SEARCH] {
            let choices = parameters(name)["properties"]["memory_scope"]["enum"]
                .as_array()
                .expect("memory scope choices");
            for accepted in ["self", "chat", "self_global"] {
                assert!(choices.contains(&json!(accepted)));
            }
            for rejected in ["thread", "chat`}", "global"] {
                assert!(!choices.contains(&json!(rejected)));
            }
        }
        let actions = parameters("memory_manage")["properties"]["action"]["enum"]
            .as_array()
            .expect("memory actions");
        for accepted in ["remember", "update", "forget"] {
            assert!(actions.contains(&json!(accepted)));
        }
        assert!(!actions.contains(&json!("delete")));
        assert!(
            parameters(STEP_CHAT_HISTORY_SUMMARY)["properties"]["scope"]["enum"]
                .as_array()
                .expect("history scope choices")
                .contains(&json!("thread"))
        );
    }

    #[test]
    fn reaction_schema_rejects_unsupported_and_lifecycle_emoji() {
        let schema = tool_parameters_schema(&SESSION_REACT_TO_MESSAGE_SPEC);
        let emoji = &schema["properties"]["emoji"];
        assert_eq!(emoji["type"], "string");
        let choices = emoji["enum"].as_array().expect("bounded emoji choices");
        for allowed in ["🤣", "😁", "👍", "❤"] {
            assert!(choices.contains(&json!(allowed)));
        }
        for rejected in ["😂", "🤫", "😄", "👀", "✍", "🤔"] {
            assert!(!choices.contains(&json!(rejected)));
        }
        assert!(
            schema["required"]
                .as_array()
                .expect("required arguments")
                .contains(&json!("emoji"))
        );
    }

    #[test]
    fn tool_catalog_preserves_existing_tools_and_exposes_agent_context() {
        let names = alternative_dialog_tool_names();
        assert_eq!(
            names,
            vec![
                "draw_api",
                "get_messages",
                "get_user_status",
                "get_job_status",
                "memory_manage",
                "finish_turn",
                STEP_DRAW_IMAGE,
                STEP_GENERATE_SONG,
                STEP_MAKE_VIDEO,
                STEP_MAKE_MOVIE,
                STEP_UNDERSTAND_MEDIA,
                STEP_CURRENCY_RATES,
                STEP_WEB_SEARCH,
                STEP_CRAWL_URL,
                STEP_HISTORY_SEARCH,
                STEP_MEMORY_SEARCH,
                STEP_YOUTUBE_SUMMARY,
                STEP_YOUTUBE_SEARCH,
                STEP_QUEUE_STATUS,
                STEP_CANCEL_DRAWING,
                STEP_TRANSLATE_TEXT,
                STEP_CHAT_HISTORY_SUMMARY,
                STEP_RUN_PYTHON,
            ]
        );

        let tools = chat_completion_tools_for_names(&names);
        assert_eq!(tools.len(), names.len());
        let draw = tools
            .iter()
            .find(|tool| tool.function.name == STEP_DRAW_IMAGE)
            .expect("draw tool");
        assert_eq!(draw.tool_type, "function");
        assert!(draw.function.description.contains("When to use:"));
        let properties = draw.function.parameters["properties"]
            .as_object()
            .expect("props");
        assert!(properties.contains_key("prompt"));
        assert!(properties.contains_key("negative_prompt"));
        assert_eq!(properties["file_ids"]["type"], "array");
        assert_eq!(
            draw.function.parameters["required"],
            json!(["prompt", "caption"])
        );
        let song = tools
            .iter()
            .find(|tool| tool.function.name == STEP_GENERATE_SONG)
            .expect("song tool");
        assert!(
            song.function
                .description
                .contains("Never use it for stories")
        );

        let translate = tools
            .iter()
            .find(|tool| tool.function.name == STEP_TRANSLATE_TEXT)
            .expect("translate tool");
        assert_eq!(translate.function.parameters["required"], json!(["text"]));
        let rates = tools
            .iter()
            .find(|tool| tool.function.name == STEP_CURRENCY_RATES)
            .expect("currency rates tool");
        assert!(rates.function.description.contains("Use first"));
        let search = tools
            .iter()
            .find(|tool| tool.function.name == STEP_WEB_SEARCH)
            .expect("web search tool");
        assert!(
            search
                .function
                .description
                .contains("FIRST read that exact URL with crawl_url")
        );
        assert!(
            search
                .function
                .description
                .contains("source titles, snippets, and links")
        );
        assert!(!search.function.description.contains("inline HTML link"));
        assert!(
            tools
                .iter()
                .all(|tool| tool.function.name != "final_response")
        );
    }

    #[test]
    fn agent_arguments_survive_native_and_salvaged_calls() {
        let read = decode_tool_call_arguments("get_messages", &json!({"message_ids":[12,34]}))
            .expect("message IDs");
        assert_eq!(read.message_ids, vec![12, 34]);
        assert!(decode_tool_call_arguments("get_messages", &json!({"message_ids":"bad"})).is_err());
        for raw in [
            r#"send_message{text:"yes",message_id:12,quote:"exact words",final_reply:true}"#,
            r#"<tool_call>{"name":"send_message","arguments":{"text":"yes","message_id":12,"quote":"exact words","final_reply":true}}</tool_call>"#,
        ] {
            let (step, _) = extract_content_tool_step(raw).expect("reply call");
            let step = step.expect("reply");
            assert_eq!(step.quote, "exact words");
            assert_eq!(step.target_message_id, 12);
            assert!(step.final_reply);
        }
        let memory = decode_tool_call_arguments(
            "memory_manage",
            &json!({"card_id":42,"action":"forget","memory_scope":"self_global"}),
        )
        .expect("memory action");
        assert_eq!(memory.card_id, 42);
        assert_eq!(memory.memory_scope, "self_global");
    }

    #[test]
    fn draw_image_json_reference_arrays_preserve_every_source() {
        for count in [2, 10] {
            let ids: Vec<_> = (1..=count)
                .map(|index| format!("message_{index}_image_1"))
                .collect();
            let array = serde_json::to_string_pretty(&ids).expect("reference array");
            for array in [&array, &format!("\"{array}\""), &format!("'{array}'")] {
                let raw = format!(
                    "<draw_image prompt=\"combine all cards\" file_ids={array} aspect_ratio=\"16:9\" />"
                );
                let parsed = parse_assistant_content(&raw).expect("reference array");
                assert_eq!(parsed.tool_steps.len(), 1);
                assert_eq!(parsed.tool_steps[0].file_ids, ids);
                assert_eq!(parsed.tool_steps[0].aspect_ratio, "16:9");
            }
        }
        assert_eq!(parse_xmlish_attr_value("[\"unfinished\" />"), None);
        assert_eq!(
            parse_xmlish_attr_value("\"[1] and more\">"),
            Some("[1] and more".to_owned())
        );
    }

    #[test]
    fn a_failed_tool_tells_the_model_the_cause_and_whether_a_corrected_call_can_work() {
        let result = ToolResult::failed(ToolError::permanent(
            "vip_only",
            "Songs need VIP.",
            "Name /vip.",
        ));
        assert_eq!(
            serde_json::to_value(&result).expect("tool result")["error"],
            serde_json::json!({
                "code": "vip_only",
                "reason": "Songs need VIP.",
                "next_step": "Name /vip.",
                "retryable": false,
            })
        );
    }

    #[test]
    fn loosely_quoted_reference_lists_keep_every_handle() {
        for list in [
            r#""['message_1_image_1', 'message_2_image_1']""#,
            r#""[message_1_image_1, message_2_image_1]""#,
            r#""[\"message_1_image_1\", \"message_2_image_1\"]""#,
            r#""message_1_image_1, message_2_image_1""#,
            r#""["message_1_image_1", "message_2_image_1"] prompt="other""#,
        ] {
            let raw = format!(r#"<draw_image prompt="combine" file_ids={list} />"#);
            let parsed = parse_assistant_content(&raw).expect("tool call");
            assert_eq!(
                parsed.tool_steps[0].file_ids,
                ["message_1_image_1", "message_2_image_1"],
                "{raw}"
            );
        }
    }

    #[test]
    fn draw_image_sibling_and_unclosed_json_arguments_keep_references() {
        for count in [2, 10] {
            let ids: Vec<_> = (1..=count)
                .map(|index| format!("message_{index}_image_1"))
                .collect();
            let children = ids
                .iter()
                .map(|id| format!("<file_id>{id}</file_id>"))
                .collect::<String>();
            let json = serde_json::json!({"prompt":"combine all cards","file_ids":ids})
                .to_string()
                .replace('"', "&quot;");
            for raw in [
                format!(
                    "<call_name>draw_image</call_name><args><prompt>combine all cards</prompt><file_ids>{children}</file_ids></args>"
                ),
                format!("<tool_call name=\"draw_image\" args=\"{json}</tool_call>"),
            ] {
                let parsed = parse_assistant_content(&raw).expect("production arguments");
                assert_eq!(parsed.tool_steps.len(), 1, "{raw}");
                assert_eq!(parsed.tool_steps[0].prompt, "combine all cards", "{raw}");
                assert_eq!(parsed.tool_steps[0].file_ids, ids, "{raw}");
                assert_eq!(parsed.text, "", "{raw}");
                assert!(
                    parse_assistant_content(&format!("The model wrote: {raw}"))
                        .expect("quoted call")
                        .tool_steps
                        .is_empty()
                );
            }
        }
        assert_eq!(parse_xmlish_attr_value("\"{broken}</tool_call>"), None);
    }

    #[test]
    fn draw_image_call_batch_keeps_all_file_id_children() {
        for count in [2, 10] {
            let ids: Vec<_> = (1..=count)
                .map(|index| format!("message_{index}_image_1"))
                .collect();
            let children = ids
                .iter()
                .map(|id| format!("<file_id>{id}</file_id>"))
                .collect::<String>();
            let raw = format!(
                "<call_batch><call><tool_name>draw_image</tool_name><arguments><prompt>combine all cards</prompt><file_ids>{children}</file_ids></arguments></call><call><tool_name>send_message</tool_name><arguments><p>Combining the cards.</p></arguments></call></call_batch>"
            );
            let parsed = parse_assistant_content(&raw).expect("call batch");
            assert_eq!(parsed.tool_steps.len(), 2);
            assert_eq!(parsed.tool_steps[0].step, STEP_DRAW_IMAGE);
            assert_eq!(parsed.tool_steps[0].file_ids, ids);
            assert_eq!(parsed.tool_steps[1].step, STEP_SEND_MESSAGE);
            assert_eq!(parsed.tool_steps[1].text, "Combining the cards.");
            assert_eq!(parsed.text, "");
            assert!(
                parse_assistant_content(&format!("The model wrote: {raw}"))
                    .expect("quoted batch")
                    .tool_steps
                    .is_empty()
            );
        }
    }

    #[test]
    fn draw_image_call_list_executes_references_and_keeps_only_reply_text() {
        let raw = r#"<call_list>
  <call name="draw_image">
    <arg name="prompt">combine the original cards</arg>
    <arg name="file_ids">["message_1_image_1", "message_2_image_1"]</arg>
  </call>
</call_list>

Combining the cards."#;
        let parsed = parse_assistant_content(raw).expect("call list");
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(
            parsed.tool_steps[0].file_ids,
            ["message_1_image_1", "message_2_image_1"]
        );
        assert_eq!(parsed.text, "Combining the cards.");
        let quoted = format!("The model wrote: {raw}");
        assert!(
            parse_assistant_content(&quoted)
                .expect("quoted call")
                .tool_steps
                .is_empty()
        );
    }

    #[test]
    fn draw_image_nested_xml_reference_list_preserves_every_item() {
        for count in [2, 10] {
            let ids: Vec<_> = (1..=count)
                .map(|index| format!("message_{index}_image_1"))
                .collect();
            let children = ids
                .iter()
                .map(|id| format!("<arg>{id}</arg>"))
                .collect::<String>();
            let raw = format!(
                "<call name=\"draw_image\"><args><arg name=\"prompt\">combine all</arg><arg name=\"file_ids\">{children}</arg><arg name=\"seed\">5</arg></args></call>"
            );
            let step = parse_assistant_content(&raw)
                .expect("nested XML")
                .tool_steps
                .remove(0);
            assert_eq!(step.file_ids, ids);
            assert_eq!(step.seed, "5");
        }
    }

    #[test]
    fn native_image_calls_preserve_caption_separately_from_prompt() {
        for name in [STEP_DRAW_IMAGE, "draw_api"] {
            let args = json!({
                "prompt": "Golden fish in batter, warm lighting, clay animation",
                "caption": "Золотая рыбка в кляре, в стиле пластилинового мультика"
            });
            for arguments in [args.clone(), Value::String(args.to_string())] {
                let step = parse_native_tool_step(&[NativeToolCall {
                    function: NativeToolFunction {
                        name: name.to_owned(),
                        arguments,
                    },
                    ..Default::default()
                }])
                .expect("native image call");
                assert_eq!(step.prompt, args["prompt"].as_str().expect("prompt"));
                assert_eq!(step.caption, args["caption"].as_str().expect("caption"));
            }
        }
    }

    #[test]
    fn draw_image_reference_handles_survive_tool_parsing() {
        let step: ToolStep = serde_json::from_value(serde_json::json!({
            "step": "draw_image",
            "prompt": "combine both photos into one scene",
            "file_ids": ["photo-a", "photo-b"]
        }))
        .expect("draw tool step");
        let encoded = serde_json::to_value(step).expect("encoded draw step");
        assert_eq!(
            encoded["file_ids"],
            serde_json::json!(["photo-a", "photo-b"])
        );
        let native = parse_native_tool_step(&[NativeToolCall {
            function: NativeToolFunction {
                name: STEP_DRAW_IMAGE.to_owned(),
                arguments: json!({"prompt": "combine photos", "file_ids": ["photo-a", "photo-b"]}),
            },
            ..Default::default()
        }])
        .expect("native draw call");
        assert_eq!(native.file_ids, vec!["photo-a", "photo-b"]);
        for content in [
            r#"<tool_call>{"name":"draw_image","arguments":{"prompt":"combine photos","file_ids":["photo-a","photo-b"]}}</tool_call>"#,
            r#"<draw_image prompt="combine photos" file_ids='["photo-a","photo-b"]'/>"#,
            r#"draw_image{prompt:"combine photos",file_ids:["photo-a","photo-b"]}"#,
        ] {
            let (parsed, _) = extract_content_tool_step(content).expect("content draw call");
            assert_eq!(
                parsed.expect("draw step").file_ids,
                vec!["photo-a", "photo-b"]
            );
        }
    }

    #[test]
    fn currency_rates_tool_accepts_optional_pairs() -> Result<(), ToolParseError> {
        let tools = chat_completion_tools_for_names(&[STEP_CURRENCY_RATES]);
        let rates = tools.first().expect("rates tool");
        assert!(rates.function.parameters["properties"]["pairs"].is_object());
        assert!(rates.function.parameters.get("required").is_none());

        let (step, decision) =
            extract_content_tool_step(r#"<tool_call>currency_rates{pairs:"btc eth"}</tool_call>"#)?;
        let step = step.expect("rates tool step");
        assert_eq!(decision.outcome, "detected");
        assert_eq!(step.step, STEP_CURRENCY_RATES);
        assert_eq!(step.pairs, "btc eth");

        let error = extract_content_tool_step(r#"<currency_rates pairs="final_response" />"#)
            .expect_err("pairs sentinel rejected");
        assert!(error.to_string().contains("protocol sentinel"));
        Ok(())
    }

    #[test]
    fn tool_schema_args_are_recognized_by_inline_and_xmlish_arg_scanners() {
        let mut missing = Vec::new();
        for spec in alternative_dialog_tools()
            .into_iter()
            .chain([SESSION_SEND_MESSAGE_SPEC, SESSION_REACT_TO_MESSAGE_SPEC])
        {
            for arg in spec.args {
                if !INLINE_TOOL_ARG_KEYS.contains(&arg.name) {
                    missing.push(format!("{}.{}", spec.name, arg.name));
                }
            }
        }

        assert!(
            missing.is_empty(),
            "tool schema args missing from inline/xmlish scanner keys: {missing:?}"
        );
    }

    #[test]
    fn every_tool_schema_arg_reaches_the_tool_step_from_json_arguments() {
        let mut dropped = Vec::new();
        for spec in alternative_dialog_tools()
            .into_iter()
            .chain([SESSION_SEND_MESSAGE_SPEC, SESSION_REACT_TO_MESSAGE_SPEC])
        {
            for arg in spec.args {
                let sample = match tool_argument_schema(arg)["type"].as_str() {
                    Some("integer") => json!(7),
                    Some("boolean") => json!(true),
                    Some("array") if arg.name == "message_ids" => json!([7]),
                    Some("array") => json!(["a.png"]),
                    // Some string-typed args (chat_id, thread_id) hold numbers.
                    _ => json!("7"),
                };
                let mut map = Map::new();
                map.insert(arg.name.to_owned(), sample.clone());
                let mut step = ToolStep {
                    step: spec.name.to_owned(),
                    ..ToolStep::default()
                };
                populate_json_map_args(&map, &mut step);
                let parsed = serde_json::to_value(&step).expect("serialize tool step");
                let as_text = |value: &Value| match value {
                    Value::String(text) => text.clone(),
                    other => other.to_string(),
                };
                if parsed.get(arg.name).map(as_text) != Some(as_text(&sample)) {
                    dropped.push(format!("{}.{}", spec.name, arg.name));
                }
            }
        }

        assert!(
            dropped.is_empty(),
            "tool schema args dropped by the argument decoder: {dropped:?}"
        );
    }

    #[test]
    fn native_run_python_calls_keep_the_script_and_files() -> Result<(), ToolParseError> {
        let code = "import matplotlib.pyplot as plt\n\nfor i, v in enumerate([1, 2]):\n    plt.text(i, v, str(v))\nplt.savefig('chart.png')";
        let step = parse_native_tool_step(&[NativeToolCall {
            id: "call_1".to_owned(),
            call_type: "function".to_owned(),
            function: NativeToolFunction {
                name: STEP_RUN_PYTHON.to_owned(),
                arguments: Value::String(
                    json!({"code": code, "send_files": [" chart.png "], "caption": "Продажи"})
                        .to_string(),
                ),
            },
        }])?;

        assert_eq!(step.step, STEP_RUN_PYTHON);
        assert_eq!(step.code, code);
        assert_eq!(step.send_files, vec!["chart.png"]);
        assert_eq!(step.caption, "Продажи");
        Ok(())
    }

    #[test]
    fn tool_argument_decoders_keep_json_xmlish_and_native_shapes_in_parity()
    -> Result<(), ToolParseError> {
        for raw in [
            r#"<currency_rates pairs="btc eth" />"#,
            r#"{"tool":"currency_rates","pairs":"btc eth"}"#,
            r#"{"tool":"currency_rates","arguments":{"pairs":"btc eth"}}"#,
        ] {
            let (step, decision) = extract_content_tool_step(raw)?;
            let step = step.expect("currency_rates tool step");
            assert_eq!(decision.outcome, "detected");
            assert_eq!(step.step, STEP_CURRENCY_RATES);
            assert_eq!(step.pairs, "btc eth", "raw={raw}");
        }

        let native_rates = parse_native_tool_step(&[NativeToolCall {
            id: "call-rates".to_owned(),
            call_type: "function".to_owned(),
            function: NativeToolFunction {
                name: STEP_CURRENCY_RATES.to_owned(),
                arguments: json!({"pairs": "btc eth"}),
            },
        }])?;
        assert_eq!(native_rates.pairs, "btc eth");

        let (summary, _) = extract_content_tool_step(
            r#"{"tool":"chat_history_summary","arguments":{"window":"hours","hours":"6","message_count":"120"}}"#,
        )?;
        let summary = summary.expect("summary tool step");
        assert_eq!(summary.step, STEP_CHAT_HISTORY_SUMMARY);
        assert_eq!(summary.window, "hours");
        assert_eq!(summary.hours, 6);
        assert_eq!(summary.message_count, 120);

        let native_summary = parse_native_tool_step(&[NativeToolCall {
            id: "call-summary".to_owned(),
            call_type: "function".to_owned(),
            function: NativeToolFunction {
                name: STEP_CHAT_HISTORY_SUMMARY.to_owned(),
                arguments: json!({
                    "window": "hours",
                    "hours": "6",
                    "message_count": "120"
                }),
            },
        }])?;
        assert_eq!(native_summary.window, "hours");
        assert_eq!(native_summary.hours, 6);
        assert_eq!(native_summary.message_count, 120);
        Ok(())
    }

    #[test]
    fn dialog_history_noise_filter_matches_go() {
        assert!(is_dialog_history_noise_tool_call_name(" Translate_Text "));
        assert!(is_dialog_history_noise_tool_call_name(
            "chat_history_summary"
        ));
        assert!(!is_dialog_history_noise_tool_call_name(""));
        assert!(!is_dialog_history_noise_tool_call_name("web_search"));

        let filtered = filter_dialog_tool_calls_for_history(&[
            openplotva_core::ToolCall {
                name: "web_search".to_owned(),
                ..openplotva_core::ToolCall::default()
            },
            openplotva_core::ToolCall {
                name: " translate_text ".to_owned(),
                ..openplotva_core::ToolCall::default()
            },
            openplotva_core::ToolCall {
                name: "final_response".to_owned(),
                ..openplotva_core::ToolCall::default()
            },
            openplotva_core::ToolCall {
                name: "chat_history_summary".to_owned(),
                ..openplotva_core::ToolCall::default()
            },
            openplotva_core::ToolCall {
                name: "draw_image".to_owned(),
                ..openplotva_core::ToolCall::default()
            },
        ]);

        assert_eq!(
            filtered
                .iter()
                .map(|call| call.name.as_str())
                .collect::<Vec<_>>(),
            vec!["web_search", "draw_image"]
        );
    }

    #[test]
    fn sanitizer_cuts_protocol_leaks_and_context_messages() {
        let raw = r#"A cozy, evening atmosphere. High quality digital art style."""}<tool_call|><|tool_response><|channel>thought"#;
        assert_eq!(
            sanitize_tool_text(raw),
            "A cozy, evening atmosphere. High quality digital art style."
        );

        let final_text = "<message id=\"1\"><text>old</text></message>\nНовый ответ.";
        assert_eq!(sanitize_final_text(final_text), "Новый ответ.");
        assert!(has_leading_context_message(final_text));
        assert_eq!(
            sanitize_final_text("Previous bot message\nmessage_id: 1\ntext: old answer"),
            ""
        );
        assert_eq!(
            sanitize_final_text(
                r#"<assistant_message id="7"><meta>copied</meta><text>Ответ восстановлен.</text></assistant_message>"#
            ),
            "Ответ восстановлен."
        );
        assert_eq!(
            sanitize_final_text(
                r#"<assistants_message><text>Ответ из production-варианта.</text></assistants_message>"#
            ),
            "Ответ из production-варианта."
        );
        assert_eq!(
            finalize_dialog_reply(
                r#"<assist_message>
<message id="310485"><user type="user">Пчела</user><message_type>text</message_type><text>Ну и ладно 😂</text></message>
<message id="310486"><user type="user">Пчела</user><message_type>text</message_type><text>Главное не потеряться 💅</text></message>
</assist_message>"#
            ),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::ContextLeak)
        );

        assert_eq!(
            sanitize_tool_value(json!({
                "prompt": "cat<|tool_call>call:draw_image{prompt:",
                "nested": ["ok", "bad<|tool_response>ignored"],
            })),
            json!({"prompt": "cat", "nested": ["ok", "bad"]})
        );
    }

    #[test]
    fn content_parser_salvages_go_tool_call_forms() -> Result<(), ToolParseError> {
        let cases: Vec<(String, ToolStep, &str)> = vec![
            (
                r#"<|tool_call>call:draw_image{negative_prompt:<|"|>blur<|"|>,prompt:<|"|>cat<|"|>}<tool_call|>"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat".to_owned(),
                    negative_prompt: "blur".to_owned(),
                    ..ToolStep::default()
                },
                "inline",
            ),
            (
                r#"draw_image{prompt:<|"|>cat in space<|"|>}"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "bare_start",
            ),
            (
                "Сначала текст.\n\nunderstand_media{file_id:\"message_177154_image_1\"}".to_owned(),
                ToolStep {
                    step: STEP_UNDERSTAND_MEDIA.to_owned(),
                    file_id: "message_177154_image_1".to_owned(),
                    ..ToolStep::default()
                },
                "bare_block",
            ),
            (
                "```tool\n".to_owned() + r#"draw_image{prompt:"cat in space"}"# + "\n```",
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "fenced",
            ),
            (
                r#"draw_image({prompt:"cat in space"})"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "function_args",
            ),
            (
                r#"draw_image: {prompt:"cat in space"}"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "colon_args",
            ),
            (
                r#"tool: draw_image{prompt:"cat in space"}"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "tool_prefix",
            ),
            (
                r#"{"tool":"draw_image","prompt":"cat in space"}"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    ..ToolStep::default()
                },
                "json",
            ),
            (
                r#"<tool call="understand_media{file_id: 'message_11989713_image_1'}"/>"#.to_owned(),
                ToolStep {
                    step: STEP_UNDERSTAND_MEDIA.to_owned(),
                    file_id: "message_11989713_image_1".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<tool:understand_media{file_id:"message_177164_image_1"}>"#.to_owned(),
                ToolStep {
                    step: STEP_UNDERSTAND_MEDIA.to_owned(),
                    file_id: "message_177164_image_1".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<draw_image prompt="cat in space" negative_prompt="blur" />"#.to_owned(),
                ToolStep {
                    step: STEP_DRAW_IMAGE.to_owned(),
                    prompt: "cat in space".to_owned(),
                    negative_prompt: "blur".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<send_message text="Working on it." />"#.to_owned(),
                ToolStep {
                    step: STEP_SEND_MESSAGE.to_owned(),
                    text: "Working on it.".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<react_to_message chat_id="-1009876543210" emoji="🤣" message_id="424242" />"#.to_owned(),
                ToolStep {
                    step: STEP_REACT_TO_MESSAGE.to_owned(),
                    emoji: "🤣".to_owned(),
                    target_chat_id: -1009876543210,
                    target_message_id: 424242,
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<tool_call>chat_history_summary{window: "hours", hours: 6, message_count: 120, scope: "thread"}</tool_call>"#.to_owned(),
                ToolStep {
                    step: STEP_CHAT_HISTORY_SUMMARY.to_owned(),
                    window: "hours".to_owned(),
                    hours: 6,
                    message_count: 120,
                    scope: "thread".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                r#"<tool_calls><tool_call>web_search{query: "weather St. Petersburg June 2026 forecast"}</tool_call></tool_calls>"#.to_owned(),
                ToolStep {
                    step: STEP_WEB_SEARCH.to_owned(),
                    query: "weather St. Petersburg June 2026 forecast".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                "<tool_calls>\n  <tool_call>web_search{query: \"weather St. Petersburg June 2026 forecast\"}</tool_call>\n</tool_calls>".to_owned(),
                ToolStep {
                    step: STEP_WEB_SEARCH.to_owned(),
                    query: "weather St. Petersburg June 2026 forecast".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                " <tool_calls>\n\n  <tool_call>\n    web_search{query: \"weather St. Petersburg June 2026 forecast\"}\n  </tool_call>\n</tool_calls> ".to_owned(),
                ToolStep {
                    step: STEP_WEB_SEARCH.to_owned(),
                    query: "weather St. Petersburg June 2026 forecast".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                "<tool_calls>\n  <tool_call name=\"history_search\" arg=\"query: cherry_example\"></tool_call>\n</tool_calls>".to_owned(),
                ToolStep {
                    step: STEP_HISTORY_SEARCH.to_owned(),
                    query: "cherry_example".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
            (
                "<tool_call name=\"history_search\" args='{\"query\":\"cherry_example\"}' />".to_owned(),
                ToolStep {
                    step: STEP_HISTORY_SEARCH.to_owned(),
                    query: "cherry_example".to_owned(),
                    ..ToolStep::default()
                },
                "xmlish",
            ),
        ];

        for (raw, want, form) in cases {
            let (step, decision) = extract_content_tool_step(raw.as_ref())?;
            assert_eq!(step, Some(want));
            assert_eq!(decision.form, form);
            assert_eq!(decision.outcome, "detected");
        }
        Ok(())
    }

    #[test]
    fn content_parser_preserves_nested_preamble_then_video_tool_order() -> Result<(), ToolParseError>
    {
        let raw = "<send_message><text>Так, сейчас гляну, что там за видео</text></send_message><understand_media><file_id>message_1110901_video_1</file_id></understand_media>";

        let (steps, decision) = extract_content_tool_steps(raw)?;

        assert_eq!(decision.outcome, "detected");
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].step, STEP_SEND_MESSAGE);
        assert_eq!(steps[0].text, "Так, сейчас гляну, что там за видео");
        assert_eq!(steps[1].step, STEP_UNDERSTAND_MEDIA);
        assert_eq!(steps[1].file_id, "message_1110901_video_1");
        Ok(())
    }

    #[test]
    fn typed_content_parser_removes_only_recognized_tool_spans() -> Result<(), ToolParseError> {
        let bare = parse_assistant_content(
            "Сейчас проверю.\n\nunderstand_media{file_id:\"message_177154_image_1\"}",
        )?;
        assert_eq!(bare.text, "Сейчас проверю.");
        assert_eq!(bare.tool_steps.len(), 1);
        assert!(!bare.residual_protocol);

        let xml = parse_assistant_content(
            "<b>Проверяю</b><send_message><text>Уже смотрю</text></send_message><understand_media><file_id>message_1110901_video_1</file_id></understand_media>",
        )?;
        assert_eq!(xml.text, "<b>Проверяю</b>");
        assert_eq!(xml.tool_steps.len(), 2);
        assert!(!xml.residual_protocol);

        let wrapper = parse_assistant_content(
            "Секунду.<tool call=\"understand_media{file_id: 'message_1_video_1'}\"/>",
        )?;
        assert_eq!(wrapper.text, "Секунду.");
        assert_eq!(wrapper.tool_steps.len(), 1);
        assert!(!wrapper.residual_protocol);
        Ok(())
    }

    #[test]
    fn typed_content_parser_recovers_production_named_calls() -> Result<(), ToolParseError> {
        let raw = r#"<|channel>thought
<channel|><call>
  <tool_name>react_to_message</tool_name>
  <arguments>
    <emoji>🤣</emoji>
    <message_id>999948</message_id>
  </arguments>
</call>
<call>
  <tool_name>react_to_message</tool_name>
  <arguments>
    <emoji>😂</emoji>
    <message_id>999949</message_id>
  </arguments>
</call>

Ну и за что тебе такое наказание божье?"#;

        let parsed = parse_assistant_content(raw)?;

        assert_eq!(parsed.text, "Ну и за что тебе такое наказание божье?");
        assert_eq!(parsed.tool_steps.len(), 2);
        assert_eq!(parsed.tool_steps[0].step, STEP_REACT_TO_MESSAGE);
        assert_eq!(parsed.tool_steps[0].emoji, "🤣");
        assert_eq!(parsed.tool_steps[0].target_message_id, 999948);
        assert_eq!(parsed.tool_steps[1].step, STEP_REACT_TO_MESSAGE);
        assert_eq!(parsed.tool_steps[1].emoji, "😂");
        assert_eq!(parsed.tool_steps[1].target_message_id, 999949);
        assert!(!parsed.residual_protocol);
        Ok(())
    }

    #[test]
    fn typed_content_parser_recovers_tool_call_elements_naming_their_tool()
    -> Result<(), ToolParseError> {
        // Production 2026-09-17: the named-call form arrives wrapped in <tool_call> with the
        // tool in a <tool_name>/<name> child and arguments as <arg>/<args> children.
        let arg_children = parse_assistant_content(
            "<tool_call>\n  <tool_name>draw_image</tool_name>\n  <arg name=\"prompt\">Bees dancing a waltz</arg>\n</tool_call>",
        )?;
        assert_eq!(arg_children.tool_steps.len(), 1);
        assert_eq!(arg_children.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(arg_children.tool_steps[0].prompt, "Bees dancing a waltz");
        assert!(arg_children.text.is_empty());

        let args_container = parse_assistant_content(
            "<tool_call>\n  <name>understand_media</name>\n  <args>\n    <file_id>message_434005_video_1</file_id>\n  </args>\n</tool_call>\n\nсмотрю.",
        )?;
        assert_eq!(args_container.tool_steps.len(), 1);
        assert_eq!(args_container.tool_steps[0].step, STEP_UNDERSTAND_MEDIA);
        assert_eq!(
            args_container.tool_steps[0].file_id,
            "message_434005_video_1"
        );
        // The element naming the tool stays structural: it never lands in an argument.
        assert!(args_container.tool_steps[0].query.is_empty());
        assert!(args_container.tool_steps[0].text.is_empty());
        assert_eq!(args_container.text, "смотрю.");

        // A self-closing legacy <call/> stays a loud protocol error, so the turn is
        // re-sampled instead of being delivered as if the model had said nothing.
        assert!(parse_assistant_content("<call/>").is_err());

        let plural_container = parse_assistant_content(
            "<tool_calls><tool_call><name>web_search</name><args><query>погода</query></args></tool_call><tool_call><name>draw_image</name><args><prompt>a fox</prompt></args></tool_call></tool_calls>",
        )?;
        assert_eq!(plural_container.tool_steps.len(), 2);
        assert_eq!(plural_container.tool_steps[0].query, "погода");
        assert_eq!(plural_container.tool_steps[1].prompt, "a fox");

        // A reply mixing an attribute-shaped call with a named one runs both, in the order
        // written. Production wrote exactly this and lost a song: the attribute-shaped
        // `generate_song` sat next to a tool-named `send_message`, and only one survived.
        let attribute_first = parse_assistant_content(
            "<tool_call name=\"draw_image\" args='{\"prompt\": \"a fox\"}'/>\n<tool_call><name>web_search</name><args><query>погода</query></args></tool_call>",
        )?;
        assert_eq!(attribute_first.tool_steps.len(), 2);
        assert_eq!(attribute_first.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(attribute_first.tool_steps[1].step, STEP_WEB_SEARCH);

        let named_first = parse_assistant_content(
            "<tool_call><name>web_search</name><args><query>погода</query></args></tool_call>\n<tool_call name=\"draw_image\" args='{\"prompt\": \"a fox\"}'/>",
        )?;
        assert_eq!(named_first.tool_steps.len(), 2);
        assert_eq!(named_first.tool_steps[0].step, STEP_WEB_SEARCH);
        assert_eq!(named_first.tool_steps[1].step, STEP_DRAW_IMAGE);

        // The legacy <call> element still reads arguments only from <arguments>: a sibling
        // child stays out of them, exactly as before.
        let legacy_without_arguments = parse_assistant_content(
            "<call><tool_name>draw_image</tool_name><prompt>a red fox</prompt></call>",
        )?;
        assert_eq!(legacy_without_arguments.tool_steps.len(), 1);
        assert_eq!(legacy_without_arguments.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert!(legacy_without_arguments.tool_steps[0].prompt.is_empty());

        // The attribute-shaped calls inside the same wrapper stay with their own parser.
        let attributes = parse_assistant_content(
            "<tool_calls><tool_call name=\"draw_image\" args=\'{\"prompt\": \"a red fox\"}\'/></tool_calls>",
        )?;
        assert_eq!(attributes.tool_steps.len(), 1);
        assert_eq!(attributes.tool_steps[0].prompt, "a red fox");
        Ok(())
    }

    #[test]
    fn finalize_unwraps_a_reply_wrapped_in_the_history_envelope() {
        // Production 2026-09-17: format contagion — the model answers, but continues in
        // the XML the prompt hands it. The reply inside is new text, not a copy.
        let guard = ReplyLeakGuard::builder()
            .sender("Плотва")
            .history_entry("Собеседник", "Нет, серьезно, это кринж какой-то.")
            .build();
        let envelope = concat!(
            "<message id=\"1\" thread_id=\"2\" timestamp=\"2026-09-17T22:10:05Z\">\n",
            "  <user type=\"user\">Собеседник</user>\n",
            "  <message_type>text</message_type>\n",
            "  <text>Кринж, конечно, но зато честно.</text>\n",
            "</message>"
        );

        match finalize_dialog_reply_with_guard(envelope, &guard) {
            DialogReplyOutcome::Reply(text) => {
                assert_eq!(text, "Кринж, конечно, но зато честно.");
            }
            other => panic!("expected the unwrapped reply, got {other:?}"),
        }

        // The same envelope carrying a participant's own line is still a transcript copy.
        let copied = envelope.replace(
            "Кринж, конечно, но зато честно.",
            "Нет, серьезно, это кринж какой-то.",
        );
        assert!(matches!(
            finalize_dialog_reply_with_guard(&copied, &guard),
            DialogReplyOutcome::Suppressed(_)
        ));
    }

    #[test]
    fn finalize_unwraps_nested_envelopes_without_running_away() {
        let guard = ReplyLeakGuard::default();
        let nested = concat!(
            "<message id=\"1\" thread_id=\"2\" timestamp=\"t\">\n",
            "  <text><message id=\"3\" thread_id=\"4\" timestamp=\"t\"><text>",
            "ладно, уговорил</text></message></text>\n",
            "</message>"
        );

        match finalize_dialog_reply_with_guard(nested, &guard) {
            DialogReplyOutcome::Reply(text) => assert_eq!(text, "ладно, уговорил"),
            other => panic!("expected the innermost reply, got {other:?}"),
        }
    }

    #[test]
    fn unwrapped_text_with_unterminated_markup_is_not_doubled() {
        let guard = ReplyLeakGuard::default();
        // No `<text>` element, so the body keeps whatever the model wrote — here an
        // unterminated tag, which the scaffolding strip must emit exactly once.
        let wrapped = concat!(
            "<message id=\"1\" timestamp=\"t\">\n",
            "  <user username=\"someone\" type=\"user\">Собеседник</user>\n",
            "  сравни 3 < 5 сама\n",
            "</message>"
        );

        match finalize_dialog_reply_with_guard(wrapped, &guard) {
            DialogReplyOutcome::Reply(text) => assert_eq!(text, "сравни 3 < 5 сама"),
            other => panic!("expected the reply once, got {other:?}"),
        }
    }

    #[test]
    fn parser_reads_every_call_a_mixed_reply_carries() -> Result<(), ToolParseError> {
        // Production, 2026-09-17: the song was lost because the attribute-shaped call and
        // the tool-named element belong to different parsers and only one could win.
        let mixed = parse_assistant_content(concat!(
            "<tool_call name=\"generate_song\" args_json='{\"topic\": \"pro kotov\"}'></tool_call>\n",
            "<send_message text=\"Песня уже в работе, жди релиз\"></send_message>"
        ))?;
        assert_eq!(
            mixed
                .tool_steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>(),
            vec![STEP_GENERATE_SONG, STEP_SEND_MESSAGE]
        );
        assert_eq!(mixed.tool_steps[0].topic, "pro kotov");

        // The call follows a copied transcript: the echo is context, not prose, so the
        // call behind it still runs. ("Где моя песня?" — production, same evening.)
        let after_echo = parse_assistant_content(concat!(
            "<message id=\"1\" thread_id=\"2\" timestamp=\"t\">\n",
            "  <user username=\"someone\" type=\"user\">Собеседник</user>\n",
            "  <text>Где моя песня ?</text>\n",
            "</message>\n\n",
            "<tool_call name=\"generate_song\" args='{ \"topic\": \"pro smurfov\" }'></tool_call>"
        ))?;
        assert_eq!(after_echo.tool_steps.len(), 1);
        assert_eq!(after_echo.tool_steps[0].step, STEP_GENERATE_SONG);

        // Stepping over the echo does not loosen the named-call protocol: that form runs
        // only when it leads, so an example of one written in prose stays prose.
        let quoted_after_echo = parse_assistant_content(concat!(
            "<message id=\"1\" timestamp=\"t\"><text>привет</text></message>\n\n",
            "Вот так это пишется: <call><tool_name>draw_image</tool_name></call>"
        ))?;
        assert!(quoted_after_echo.tool_steps.is_empty());
        Ok(())
    }

    #[test]
    fn parser_reads_the_call_shapes_production_improvises() -> Result<(), ToolParseError> {
        // Arguments in a self-closing element's attribute, named by a sibling element.
        let sibling_named = parse_assistant_content(concat!(
            "<call_name>draw_image</call_name>",
            "<arg name=\"prompt\" arg_value=\"two sad cats in suits\"/>",
            "<arg name=\"aspect_ratio\" arg_value=\"16:9\"/>"
        ))?;
        assert_eq!(sibling_named.tool_steps.len(), 1);
        assert_eq!(sibling_named.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(sibling_named.tool_steps[0].prompt, "two sad cats in suits");

        // A JSON body inside the call element.
        let json_body = parse_assistant_content(
            "<tool_call>\n{ \"name\": \"draw_image\", \"arguments\": { \"prompt\": \"a red apple\" } }\n</tool_call>",
        )?;
        assert_eq!(json_body.tool_steps.len(), 1);
        assert_eq!(json_body.tool_steps[0].prompt, "a red apple");

        // An opening tag whose attributes are complete but whose `>` never arrived.
        let unterminated_open = parse_assistant_content(concat!(
            "<tool_calls>\n",
            "  <tool_call name=\"chat_history_summary\" args='{ \"window\": \"day\" }</tool_call>\n",
            "</tool_call>"
        ))?;
        assert_eq!(unterminated_open.tool_steps.len(), 1);
        assert_eq!(
            unterminated_open.tool_steps[0].step,
            STEP_CHAT_HISTORY_SUMMARY
        );
        Ok(())
    }

    #[test]
    fn chat_emoticons_are_text_not_tags() -> Result<(), ToolParseError> {
        // Production, 2026-09-18: the parser read the `<` of `>_<` as a tag that never
        // closed and refused the reply; the model kept its style, so one line was refused
        // five times in a row and the turn spent its whole re-sampling budget.
        for reply in [
            "В одном вольере им точно будет тесно, устроят там битву титанов! >_<",
            "Согласна, с земли всё ощущается иначе (>_<)",
            "люблю этот чат <3",
            "если 5 < 6, то всё в порядке",
        ] {
            let parsed = parse_assistant_content(reply)?;
            assert!(parsed.tool_steps.is_empty(), "{reply}");
            assert_eq!(
                finalize_dialog_reply(reply),
                DialogReplyOutcome::Reply(reply.to_owned())
            );
        }

        // Beside a call, the emoticon is part of the line that travels with it.
        let beside_call = parse_assistant_content(concat!(
            "<react_to_message chat_id=\"chat_1\" emoji=\"🤣\" message_id=\"1\"/>",
            "Судя по его лицу, он сам в себя влюбился (>_<)"
        ))?;
        assert_eq!(beside_call.tool_steps.len(), 1);
        assert_eq!(beside_call.tool_steps[0].step, STEP_REACT_TO_MESSAGE);
        assert!(!beside_call.residual_protocol);
        assert_eq!(
            beside_call.text,
            "Судя по его лицу, он сам в себя влюбился (>_<)"
        );

        // A tag that really opens and never closes is still loud.
        assert!(parse_assistant_content("<draw_image prompt=\"a fox").is_err());
        Ok(())
    }

    #[test]
    fn a_legacy_call_may_name_its_tool_in_an_attribute() -> Result<(), ToolParseError> {
        // Production, 2026-09-18: a complete draw_image call was refused because the legacy
        // element wanted the name in a child, and the user got no picture.
        let parsed = parse_assistant_content(concat!(
            "<call name=\"draw_image\" args=\"{&quot;prompt&quot;: &quot;coffee and a croissant&quot;, ",
            "&quot;aspect_ratio&quot;: &quot;16:9&quot;}\"></call>Лови свой завтрак."
        ))?;

        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(parsed.tool_steps[0].prompt, "coffee and a croissant");
        assert_eq!(parsed.text, "Лови свой завтрак.");

        // An element that names nothing at all is still a loud protocol error.
        assert!(
            parse_assistant_content("<call><arguments><prompt>fox</prompt></arguments></call>")
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn a_telegram_link_inside_an_argument_does_not_end_the_tag() -> Result<(), ToolParseError> {
        // Production, 2026-09-18: the bot sends links, so `>` inside a quoted argument is
        // ordinary. Reading it as the end of the tag lost both calls and killed the turn.
        let parsed = parse_assistant_content(concat!(
            "<react_to_message chat_id=\"chat_id\" emoji=\"👀\" message_id=\"309825\"/>\n",
            "<send_message text=\"<a href='https://t.me/+example'>Ссылка</a> на новый круг общения?\"/>"
        ))?;

        assert_eq!(
            parsed
                .tool_steps
                .iter()
                .map(|step| step.step.as_str())
                .collect::<Vec<_>>(),
            vec![STEP_REACT_TO_MESSAGE, STEP_SEND_MESSAGE]
        );
        assert!(parsed.tool_steps[1].text.contains("t.me/+example"));
        assert!(!parsed.residual_protocol);
        assert!(parsed.text.trim().is_empty());
        Ok(())
    }

    #[test]
    fn a_recovered_call_leaves_no_protocol_behind() -> Result<(), ToolParseError> {
        // Reading a call is only half the turn: production refuses a reply whose text still
        // carries protocol markup, so every shape the scan reads must also be strippable.
        for raw in [
            "<call_name>draw_image</call_name><arg name=\"prompt\" arg_value=\"a fox\"/>",
            "<tool_call>\n{ \"name\": \"draw_image\", \"arguments\": { \"prompt\": \"a fox\" } }\n</tool_call>",
            "<tool_calls>\n  <tool_call name=\"chat_history_summary\" args='{ \"window\": \"day\" }</tool_call>\n</tool_call>",
            "<tool_call name=\"generate_song\" args_json='{\"topic\": \"kot\"}'></tool_call>\n<send_message text=\"lovi\"></send_message>",
        ] {
            let parsed = parse_assistant_content(raw)?;
            assert!(!parsed.tool_steps.is_empty(), "{raw}");
            assert!(
                !parsed.residual_protocol,
                "a call the parser reads must leave no markup behind: {raw} -> {:?}",
                parsed.text
            );
            assert!(parsed.text.trim().is_empty(), "{raw} -> {:?}", parsed.text);
        }
        Ok(())
    }

    #[test]
    fn the_same_call_written_twice_runs_once() -> Result<(), ToolParseError> {
        // A looping model wrote this one thirteen times; each extra copy only spends the
        // turn on another round trip.
        let repeated =
            "<react_to_message chat_id=\"current\" emoji=\"🤣\" message_id=\"25451\">\n".repeat(13);
        let parsed = parse_assistant_content(&repeated)?;
        assert_eq!(parsed.tool_steps.len(), 1);

        // Reactions that differ are different actions and all of them stay.
        let distinct = parse_assistant_content(concat!(
            "<react_to_message chat_id=\"c\" emoji=\"🤣\" message_id=\"1\" />\n",
            "<react_to_message chat_id=\"c\" emoji=\"😂\" message_id=\"2\" />"
        ))?;
        assert_eq!(distinct.tool_steps.len(), 2);
        Ok(())
    }

    #[test]
    fn finalize_keeps_two_copied_entries_suppressed() {
        // One element wrapping the answer is contagion; two in a row are the transcript
        // itself, and the second one lives outside the first element's close.
        let copied = concat!(
            "<message id=\"1\" timestamp=\"t\"><text>И швырять забудешь )</text></message>\n",
            "<message id=\"2\" timestamp=\"t\"><text>И швырять забудешь )</text></message>"
        );

        assert_eq!(
            finalize_dialog_reply(copied),
            DialogReplyOutcome::Suppressed(DialogReplySuppression::ContextLeak)
        );
    }

    #[test]
    fn parser_executes_a_tool_call_wrapped_in_the_history_envelope() -> Result<(), ToolParseError> {
        let raw = concat!(
            "<message id=\"1\" thread_id=\"2\" timestamp=\"t\">\n",
            "  <user type=\"user\">Собеседник</user>\n",
            "  <text><tool_call name=\"generate_song\" args=\'{\"topic\": \"chill step\"}\'/>",
            "заказал, лови.</text>\n",
            "</message>"
        );

        let parsed = parse_assistant_content(raw)?;

        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_GENERATE_SONG);
        assert_eq!(parsed.tool_steps[0].topic, "chill step");
        assert_eq!(parsed.text, "заказал, лови.");
        Ok(())
    }

    #[test]
    fn typed_content_parser_recovers_wrapper_closed_by_a_sibling_tag() -> Result<(), ToolParseError>
    {
        // Production 2026-09-17: Gemma opened <tool_calls> and closed </tool_call>, so the
        // whole call was dropped and the turn fell back to a tool-less provider.
        let raw = r#"<tool_calls>
  <tool_call name="generate_song" arguments='{"topic": "Instrumental chill step and future bass track."}'/>
</tool_call>

заказал, лови."#;

        let parsed = parse_assistant_content(raw)?;

        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_GENERATE_SONG);
        assert_eq!(
            parsed.tool_steps[0].topic,
            "Instrumental chill step and future bass track."
        );
        assert_eq!(parsed.text, "заказал, лови.");
        assert!(!parsed.residual_protocol);

        let unterminated = parse_assistant_content(
            r#"<tool_calls><tool_call name="draw_image" args='{"prompt": "a red fox"}'/>"#,
        )?;
        assert_eq!(unterminated.tool_steps.len(), 1);
        assert_eq!(unterminated.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(unterminated.tool_steps[0].prompt, "a red fox");

        let matching = parse_assistant_content(
            "<tool_calls><tool_call name=\"draw_image\" args='{\"prompt\": \"a red fox\"}'/></tool_calls>\n\nготово, лови.",
        )?;
        assert_eq!(matching.tool_steps.len(), 1);
        assert_eq!(matching.text, "готово, лови.");

        let unterminated_with_reply = parse_assistant_content(
            "<tool_calls><tool_call name=\"draw_image\" args='{\"prompt\": \"a red fox\"}'/>\n\nготово, лови.",
        )?;
        assert_eq!(unterminated_with_reply.tool_steps.len(), 1);
        assert_eq!(unterminated_with_reply.text, "готово, лови.");
        Ok(())
    }

    #[test]
    fn typed_content_parser_recovers_code_shaped_and_call_prefixed_song_calls()
    -> Result<(), ToolParseError> {
        let wrapped = parse_assistant_content(
            "Ну вот, сразу «дебил»... Исправляюсь и без лишних слов.\n\nprint(generate_song(prompt='Песня \"Карты, деньги, два ствола\", саундтрек к фильму, мрачная атмосфера, британский хип-хоп, Лондон'))",
        )?;
        assert_eq!(wrapped.tool_steps.len(), 1);
        assert_eq!(wrapped.tool_steps[0].step, STEP_GENERATE_SONG);
        assert_eq!(
            wrapped.tool_steps[0].topic,
            "Песня \"Карты, деньги, два ствола\", саундтрек к фильму, мрачная атмосфера, британский хип-хоп, Лондон"
        );
        assert!(wrapped.tool_steps[0].prompt.is_empty());
        assert_eq!(
            wrapped.text,
            "Ну вот, сразу «дебил»... Исправляюсь и без лишних слов."
        );
        assert!(!wrapped.residual_protocol);

        let attribute = parse_assistant_content(
            r#"<call:generate_song aria-type="tool" args='{"topic": "Песня в стиле криминального боевика 90-х про карты, деньги и два ствола."}' />"#,
        )?;
        assert_eq!(attribute.tool_steps.len(), 1);
        assert_eq!(attribute.tool_steps[0].step, STEP_GENERATE_SONG);
        assert_eq!(
            attribute.tool_steps[0].topic,
            "Песня в стиле криминального боевика 90-х про карты, деньги и два ствола."
        );
        assert!(attribute.text.is_empty());
        assert!(!attribute.residual_protocol);

        let children = parse_assistant_content(
            r#"<call:generate_song><arg name="topic">Песня в стиле драйвового русского шансона про азарт и удачу.</arg></call:generate_song>"#,
        )?;
        assert_eq!(children.tool_steps.len(), 1);
        assert_eq!(children.tool_steps[0].step, STEP_GENERATE_SONG);
        assert_eq!(
            children.tool_steps[0].topic,
            "Песня в стиле драйвового русского шансона про азарт и удачу."
        );
        assert!(children.text.is_empty());
        assert!(!children.residual_protocol);

        let unclosed = parse_assistant_content(
            r#"Сейчас!<call:draw_image><arg name="prompt">a red fox in the snow</arg>"#,
        )?;
        assert_eq!(unclosed.tool_steps.len(), 1);
        assert_eq!(unclosed.tool_steps[0].step, STEP_DRAW_IMAGE);
        assert_eq!(unclosed.tool_steps[0].prompt, "a red fox in the snow");
        assert_eq!(unclosed.text, "Сейчас!");

        let positional = parse_assistant_content("web_search(\"погода в Питере\")")?;
        assert_eq!(positional.tool_steps.len(), 1);
        assert_eq!(positional.tool_steps[0].step, STEP_WEB_SEARCH);
        assert_eq!(positional.tool_steps[0].query, "погода в Питере");
        assert!(positional.text.is_empty());

        let prose = parse_assistant_content(
            "Могу вызвать generate_song(topic) или draw_image(prompt), но ты не просил.",
        )?;
        assert!(prose.tool_steps.is_empty());
        assert_eq!(
            prose.text,
            "Могу вызвать generate_song(topic) или draw_image(prompt), но ты не просил."
        );

        for quoted in [
            "Вызывать так: web_search(\"погода в Питере\") — и всё.",
            "Пример:\n```python\nweb_search(\"погода в Питере\")\n```\nВот так.",
            "Например `web_search(\"погода в Питере\")`.",
        ] {
            let parsed = parse_assistant_content(quoted)?;
            assert!(parsed.tool_steps.is_empty(), "{quoted}");
            assert_eq!(parsed.text, quoted);
        }

        let awaited = parse_assistant_content("Ща.\nawait generate_song(topic='ночной город');")?;
        assert_eq!(awaited.tool_steps.len(), 1);
        assert_eq!(awaited.tool_steps[0].topic, "ночной город");
        assert_eq!(awaited.text, "Ща.");
        let returned = parse_assistant_content("return web_search(\"курс доллара\")")?;
        assert_eq!(returned.tool_steps.len(), 1);
        assert_eq!(returned.tool_steps[0].query, "курс доллара");
        assert!(returned.text.is_empty());

        let several = parse_assistant_content(
            "Держи.\nreact_to_message(emoji='🔥')\ngenerate_song(topic='ночной город')\nГотово.",
        )?;
        assert_eq!(several.tool_steps.len(), 2);
        assert_eq!(several.tool_steps[0].step, STEP_REACT_TO_MESSAGE);
        assert_eq!(several.tool_steps[0].emoji, "🔥");
        assert_eq!(several.tool_steps[1].step, STEP_GENERATE_SONG);
        assert_eq!(several.tool_steps[1].topic, "ночной город");
        assert_eq!(several.text, "Держи.\nГотово.");
        Ok(())
    }

    #[test]
    fn typed_content_parser_suppresses_tool_execution_meta_note() -> Result<(), ToolParseError> {
        let raw = r#"<|channel>thought
<channel|><send_message text="Сейчас устрою такой бум-бала-бум, что серверы задрожат!" />
<generate_song topic="funny energetic dance with kittens and electronic beats" />

(Note: The tool response indicates a failure due to a simulated restriction. Since I cannot actually provide a song, I will pivot to a textual performance as per the persona rules.)

<send_message text="Ловите мой цифровой флекс: 🐾💃✨" />
<send_message text="Бум-бала-бум!" />"#;

        let parsed = parse_assistant_content(raw)?;

        assert_eq!(parsed.tool_steps.len(), 4);
        assert!(parsed.text.is_empty());
        assert!(parsed.removed_scaffolding);
        assert!(!parsed.residual_protocol);

        for ordinary in [
            "(Note: remember to bring the adapter.)",
            "Обычная проза про tool response без служебных скобок.",
            "Первый абзац.\n\n  Второй абзац с отступом.",
        ] {
            assert_eq!(sanitize_final_text(ordinary), ordinary);
        }
        Ok(())
    }

    #[test]
    fn named_call_protocol_is_leading_only_and_malformed_calls_fail_loud()
    -> Result<(), ToolParseError> {
        for raw in [
            "Это XML-пример: <call><tool_name>queue_status</tool_name></call>.",
            "```xml\n<call><tool_name>queue_status</tool_name></call>\n```",
        ] {
            let parsed = parse_assistant_content(raw)?;
            assert!(parsed.tool_steps.is_empty());
            assert_eq!(parsed.text, raw);
        }

        let mixed = parse_assistant_content(
            "<call><tool_name>queue_status</tool_name></call>\n\nПример остаётся: <call><tool_name>queue_status</tool_name></call>.",
        )?;
        assert_eq!(mixed.tool_steps.len(), 1);
        assert_eq!(mixed.tool_steps[0].step, STEP_QUEUE_STATUS);
        assert_eq!(
            mixed.text,
            "Пример остаётся: <call><tool_name>queue_status</tool_name></call>."
        );

        let error = parse_assistant_content(
            "<call><tool_name>react_to_message</tool_name><arguments><emoji>😂</emoji>",
        )
        .expect_err("unterminated leading call must be a provider protocol error");
        assert!(error.to_string().contains("unterminated XML-ish call"));
        Ok(())
    }

    #[test]
    fn legacy_vision_image_call_canonicalizes_to_understand_media() -> Result<(), ToolParseError> {
        let (step, decision) = extract_content_tool_step(
            "<vision_image><file_id>message_1110901_video_1</file_id></vision_image>",
        )?;

        assert_eq!(decision.outcome, "detected");
        assert_eq!(step.expect("legacy call").step, STEP_UNDERSTAND_MEDIA);
        Ok(())
    }

    #[test]
    fn content_parser_ignores_unknown_and_mid_sentence_bare_calls() -> Result<(), ToolParseError> {
        let (step, decision) =
            extract_content_tool_step(r#"Это пример draw_image{prompt:"cat"}, не вызов."#)?;
        assert_eq!(step, None);
        assert_eq!(decision.outcome, "none");

        for raw in [
            r#"do_magic{prompt:"cat"}"#,
            r#"{"tool":"do_magic","prompt":"cat"}"#,
            r#"<|tool_call>call:do_magic{prompt:<|"|>cat<|"|>}<tool_call|>"#,
        ] {
            let (step, decision) = extract_content_tool_step(raw)?;
            assert_eq!(step, None);
            assert_eq!(decision.outcome, "ignored");
            assert_eq!(decision.reason, "unknown_tool");
        }
        Ok(())
    }

    #[test]
    fn content_parser_decodes_entity_encoded_tool_call() -> Result<(), ToolParseError> {
        let (step, decision) = extract_content_tool_step(
            r#"&lt;tool_calls&gt;&lt;tool_call&gt;web_search{query: "rust async runtime"}&lt;/tool_call&gt;&lt;/tool_calls&gt;"#,
        )?;
        assert_eq!(
            step,
            Some(ToolStep {
                step: STEP_WEB_SEARCH.to_owned(),
                query: "rust async runtime".to_owned(),
                ..ToolStep::default()
            })
        );
        assert_eq!(decision.outcome, "detected");
        Ok(())
    }

    #[test]
    fn native_parser_salvages_quoted_prompt_and_rejects_sentinel() -> Result<(), ToolParseError> {
        let step = parse_native_tool_step(&[NativeToolCall {
            id: String::new(),
            call_type: "function".to_owned(),
            function: NativeToolFunction {
                name: STEP_DRAW_IMAGE.to_owned(),
                arguments: Value::String(r#"{"prompt":"кот "в шляпе""}"#.to_owned()),
            },
        }])?;
        assert_eq!(step.prompt, r#"кот "в шляпе""#);

        let error = parse_native_tool_step(&[NativeToolCall {
            id: String::new(),
            call_type: "function".to_owned(),
            function: NativeToolFunction {
                name: STEP_DRAW_IMAGE.to_owned(),
                arguments: json!({"prompt": "final_response"}),
            },
        }])
        .expect_err("sentinel rejected");
        assert!(error.to_string().contains("protocol sentinel"));
        Ok(())
    }

    #[test]
    fn parser_helpers_preserve_loose_go_syntax() {
        assert!(is_tool_like_name("draw-image_2"));
        assert!(!is_tool_like_name("draw image"));
        assert!(!is_tool_like_name(""));

        assert_eq!(
            parse_xmlish_attr_value(r#""draw_image &amp; more" other="x""#),
            Some("draw_image & more".to_owned())
        );
        assert_eq!(
            parse_xmlish_attr_value("draw_image/>"),
            Some("draw_image".to_owned())
        );
        assert_eq!(
            parse_regular_quoted_inline_arg(r#""cat\nwith\tmood""#),
            Some("cat\nwith\tmood".to_owned())
        );
        assert_eq!(
            parse_regular_quoted_inline_arg(r#""cat", prompt:"next""#),
            Some("cat".to_owned())
        );
        assert!(is_protocol_sentinel_value(" FINAL_RESPONSE "));
        assert!(is_protocol_sentinel_value(" CALL:draw_image "));
        assert!(is_protocol_sentinel_value(" DRAW_IMAGE "));
        assert!(!is_protocol_sentinel_value("обычный текст"));
    }

    #[test]
    fn parses_action_call_function_calls_and_blocks_protocol_wrappers() -> Result<(), ToolParseError>
    {
        let action_call = "<action_call>\n<tool_name>web_search</tool_name>\n<parameters>\n{\"query\": \"погода завтра\"}\n</parameters>\n</action_call>";
        let parsed = parse_assistant_content(action_call)?;
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_WEB_SEARCH);
        assert_eq!(parsed.tool_steps[0].query, "погода завтра");
        assert!(parsed.text.is_empty());
        assert!(!parsed.residual_protocol);

        let function_calls = "<function_calls>\n  <call>\n    <name>run_python</name>\n    <arguments>\n      <code>\n      x = (1003 - 4) / 3\n      print(x)\n      </code>\n    </arguments>\n  </call>\n</function_calls>";
        let parsed = parse_assistant_content(function_calls)?;
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_RUN_PYTHON);
        assert!(parsed.tool_steps[0].code.contains("x = (1003 - 4) / 3"));
        assert!(parsed.text.is_empty());
        assert!(!parsed.residual_protocol);

        let nested_action = "<action>\n  <tool_call>\n    <name>understand_media</name>\n    <arguments>\n      <file_id>message_42_voice_1</file_id>\n    </arguments>\n  </tool_call>\n</action>";
        let parsed = parse_assistant_content(nested_action)?;
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_UNDERSTAND_MEDIA);
        assert_eq!(parsed.tool_steps[0].file_id, "message_42_voice_1");
        assert!(parsed.text.is_empty());
        assert!(!parsed.residual_protocol);

        let use_tool = "<use_tool>\n  <name>react_to_message</name>\n  <arguments>\n    {\"chat_id\": \"3112\", \"emoji\": \"🤣\", \"message_id\": 3122}\n  </arguments>\n</use_tool>";
        let parsed = parse_assistant_content(use_tool)?;
        assert_eq!(parsed.tool_steps.len(), 1);
        assert_eq!(parsed.tool_steps[0].step, STEP_REACT_TO_MESSAGE);
        assert_eq!(parsed.tool_steps[0].emoji, "🤣");
        assert!(parsed.text.is_empty());
        assert!(!parsed.residual_protocol);

        for leaked in [
            "<action_call>\n<tool_name>unknown_tool</tool_name>\n<parameters>{}</parameters>\n</action_call>",
            "<function_calls>\n  <call>\n    <name>unknown_tool</name>\n  </call>\n</function_calls>",
            "<action>\n  <tool_call><name>unknown_tool</name></tool_call>\n</action>",
            "<use_tool>\n  <name>unknown_tool</name>\n  <arguments>{}</arguments>\n</use_tool>",
            "<tool_use><name>unknown_tool</name></tool_use>",
            "<tool_result name=\"draw_image\" ref=\"call-1-0\">\n  <output>{\"status\":\"scheduled\"}</output>\n</tool_result>",
            "[tool:draw_image] {\"output\":{\"status\":\"scheduled\"}}",
            "[tool:draw_image {\"output\":{\"status\":\"scheduled\"}}",
        ] {
            let parsed = parse_assistant_content(leaked)?;
            assert!(
                parsed.residual_protocol && parsed.text.is_empty(),
                "expected protocol leak rejection for: {leaked} (got {parsed:?})"
            );
        }
        Ok(())
    }
}
