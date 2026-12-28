//! AIFarm/OpenAI-compatible dialog message formatting.

use std::error::Error;
use std::fmt::Write as _;
use std::sync::Arc;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    time::{Duration as StdDuration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::Url;

use openplotva_core::ChatAttachment;
#[cfg(test)]
use openplotva_core::ChatMessageMeta;
use openplotva_dialog::{
    ChatStepOutput, ChatStepRequest, ChatStepToolCall, DEFAULT_CONTEXT_HISTORY_LIMIT, DialogInput,
    DialogSampling, DialogTraceArtifacts, DialogTraceError, DialogTraceUsage, HistoryMessage,
    MESSAGE_KIND_TEXT, MESSAGE_KIND_TOOL_REQUEST, MESSAGE_KIND_TOOL_RESPONSE, NativeToolCall,
    NativeToolFunction, PROVIDER_AIFARM, PROVIDER_NVIDIA, PROVIDER_VMLX, ROLE_MODEL, ROLE_USER,
    ReplyLeakGuard, STEP_REACT_TO_MESSAGE, STEP_SEND_MESSAGE, SessionMessage, ToolParseDecision,
    ToolStep, ToolsMode, clone_history_messages, decode_plotva_final_response_with_salvage,
    is_dialog_history_noise_tool_call_name, normalize_history_message, parse_assistant_content,
    parse_native_tool_step, reply_shape, sanitize_tool_text,
    select_llm_history_messages_for_context, tool_telemetry,
};
use openplotva_history::{
    AIFARM_DEFAULT_HISTORY_SUMMARY_MODEL, HistorySummaryDecodeError, stages::HistoryStage,
};
use openplotva_memory::{
    DEFAULT_MEMORY_MAX_OUTPUT_TOKENS, ExtractInput, ExtractOutput, MemoryExtractor,
    MemoryExtractorFuture, MemoryResolverFuture, ResolutionInput, ResolutionPlan,
    decode_extraction_json, estimate_memory_tokens,
};

use crate::retry::{FailureReason, ProviderError, retryable_reason};

const DEFAULT_TIMEOUT_MS: i32 = 600_000;
const DEFAULT_AIFARM_BASE_URL: &str = "http://127.0.0.1:50051";
const DEFAULT_SERVICE_NAME: &str = "llm-openai";
const DEFAULT_ENDPOINT_NAME: &str = "chat_completions";
const DEFAULT_MODEL_NAME: &str = "Gemma 4 26B Heretic";
const DEFAULT_HISTORY_SUMMARY_MAX_OUTPUT_TOKENS: i32 = 4096;
// The Gemma primary reasons at length before the JSON, and the director payload
// carries the analysis and three tag layers before the lyrics.
const SONG_OPTIMIZER_MAX_TOKENS: i32 = 8192;
// Lyrics need more variety than prompt optimization; JSON stays well-formed at 0.7.
const SONG_DIRECTOR_TEMPERATURE: f64 = 0.7;
const DEFAULT_VRAM_CLOUD_TEMPERATURE: f64 = 0.7;
const DEFAULT_VRAM_CLOUD_TOP_P: f64 = 0.8;
const DEFAULT_VRAM_CLOUD_TOP_K: f64 = 20.0;
const DEFAULT_VRAM_CLOUD_PRESENCE_PENALTY: f64 = 1.5;
const DEFAULT_VRAM_CLOUD_REPETITION_PENALTY: f64 = 1.0;
const DEFAULT_VRAM_CLOUD_MAX_TOKENS: i32 = 768;

pub const DISCOVERY_PRIORITY_INTERACTIVE: i32 = 0;
pub const DISCOVERY_PRIORITY_MEMORY: i32 = 10;

pub const AIFARM_WORKLOAD_DIALOG: &str = "dialog";
pub const AIFARM_WORKLOAD_STRUCTURED: &str = "structured";
pub const AIFARM_WORKLOAD_SUMMARY: &str = "summary";
pub const AIFARM_WORKLOAD_MEMORY: &str = "memory";

/// AIFarm formatter error.
#[derive(Debug, Error)]
pub enum AifarmMessageError {
    /// Prompt rendering failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// JSON formatting failed.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// AIFarm chat message.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct ChatMessage {
    /// Chat role.
    pub role: String,
    /// Plain string content.
    pub content: String,
    /// Multimodal content parts. When non-empty these replace `content` at serialization time.
    #[serde(default, skip_serializing, skip_deserializing)]
    pub content_parts: Vec<ChatContentPart>,
    /// Native tool calls of an in-session assistant message (pre-encoded
    /// OpenAI `tool_calls` array).
    #[serde(default)]
    pub tool_calls: Option<Value>,
    /// Tool-call id linking a `role: "tool"` result message to its call.
    #[serde(default)]
    pub tool_call_id: Option<String>,
    /// Tool name of a `role: "tool"` result message.
    #[serde(default)]
    pub name: Option<String>,
}

impl Serialize for ChatMessage {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let extra_fields = usize::from(self.tool_calls.is_some())
            + usize::from(self.tool_call_id.is_some())
            + usize::from(self.name.is_some());
        let mut state = serializer.serialize_struct("ChatMessage", 2 + extra_fields)?;
        state.serialize_field("role", &self.role)?;
        if self.content_parts.is_empty() {
            state.serialize_field("content", &self.content)?;
        } else {
            state.serialize_field("content", &self.content_parts)?;
        }
        if let Some(tool_calls) = &self.tool_calls {
            state.serialize_field("tool_calls", tool_calls)?;
        }
        if let Some(tool_call_id) = &self.tool_call_id {
            state.serialize_field("tool_call_id", tool_call_id)?;
        }
        if let Some(name) = &self.name {
            state.serialize_field("name", name)?;
        }
        state.end()
    }
}

/// AIFarm multimodal content part.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChatContentPart {
    /// Part type.
    #[serde(rename = "type")]
    pub part_type: String,
    /// Text content.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    /// Image URL part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_url: Option<ChatImageUrlPart>,
    /// Video URL part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_url: Option<ChatVideoUrlPart>,
    /// Prompt-cache breakpoint at the end of this part (`{"type":"ephemeral"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_control: Option<Value>,
}

/// AIFarm image URL payload.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChatImageUrlPart {
    /// Data URL or HTTP URL.
    pub url: String,
    /// Image detail mode.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

/// OpenAI-compatible video URL payload.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChatVideoUrlPart {
    /// Data URL or HTTP URL.
    pub url: String,
}

/// Content-free sizes of the dialog inputs selected for one model call.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DialogContextShape {
    pub history_messages: usize,
    pub history_text_chars: usize,
    pub current_text_chars: usize,
    pub reference_blocks: usize,
    pub reference_text_chars: usize,
    pub shield_text_chars: usize,
    pub transcript_messages: usize,
}

/// OpenAI-compatible chat completion request subset used by AIFarm routing.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ChatCompletionRequest {
    /// Model name.
    #[serde(default)]
    pub model: String,
    /// Chat messages.
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    /// Streaming flag.
    #[serde(default)]
    pub stream: bool,
    /// OpenAI response format object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_format: Option<Value>,
    /// Tool definitions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<Value>,
    /// Tool-choice object/string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<Value>,
    /// Parallel tool calls flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel_tool_calls: Option<bool>,
    /// Max token limit.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub max_tokens: i32,
    /// Temperature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Top-p.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    /// Top-k.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_top_k"
    )]
    pub top_k: Option<f64>,
    /// Minimum token probability relative to the most likely token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_p: Option<f64>,
    /// llama.cpp repeat penalty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat_penalty: Option<f64>,
    /// OpenAI-compatible repetition penalty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repetition_penalty: Option<f64>,
    /// Frequency penalty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frequency_penalty: Option<f64>,
    /// Presence penalty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence_penalty: Option<f64>,
    /// DRY multiplier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_multiplier: Option<f64>,
    /// DRY base.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_base: Option<f64>,
    /// DRY allowed length.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub dry_allowed_length: i32,
    /// Include reasoning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_reasoning: Option<bool>,
    /// Native thinking control used by runtimes that expose it at the top level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_thinking: Option<bool>,
    /// Token sequences the engine must never emit (vLLM `bad_words`). Used to keep the
    /// model from writing the prompt's own scaffolding back into the reply.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bad_words: Vec<String>,
    /// Chat template kwargs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<Value>,
    /// Literal `extra_body` passthrough. OpenAI SDK clients flatten
    /// `extra_body` before sending, but closedrouter-style gateways
    /// (vram.cloud) strip unknown top-level keys and instead unwrap this key
    /// server-side — mirroring `chat_template_kwargs` here is the only way
    /// thinking control reaches their template engine. Plain llama.cpp and
    /// SGLang backends ignore the unknown key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_body: Option<Value>,
    /// Gateway routing preferences (OpenRouter `provider`), see [`GatewayRequestFields`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<Value>,
    /// Gateway reasoning control (OpenRouter `reasoning`), see [`GatewayRequestFields`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Value>,
    /// Trace metadata for low-level call observation. Never serialized to the wire.
    #[serde(skip)]
    pub trace: Option<crate::trace::LlmCallTrace>,
    /// Local diagnostics, excluded from provider payloads.
    #[serde(skip)]
    pub dialog_context: Option<DialogContextShape>,
    /// Tool calls written as markup in the text execute instead of rejecting the sample.
    /// Client-side policy, never serialized to the wire.
    #[serde(skip)]
    pub textual_tool_calls: bool,
}

impl ChatCompletionRequest {
    /// Set `chat_template_kwargs` and mirror them into `extra_body` so the
    /// setting survives gateways that drop unknown top-level fields.
    pub fn set_chat_template_kwargs(&mut self, kwargs: Value) {
        self.extra_body = Some(json!({ "chat_template_kwargs": kwargs.clone() }));
        self.chat_template_kwargs = Some(kwargs);
    }
}

struct RedactedChatCompletionRequest<'a>(&'a ChatCompletionRequest);

impl Serialize for RedactedChatCompletionRequest<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let request = self.0;
        let mut state = serializer.serialize_struct("ChatCompletionRequest", 22)?;
        state.serialize_field("model", &request.model)?;
        state.serialize_field("messages", &RedactedChatMessages(&request.messages))?;
        state.serialize_field("stream", &request.stream)?;
        if let Some(value) = &request.response_format {
            state.serialize_field("response_format", value)?;
        }
        if !request.tools.is_empty() {
            state.serialize_field("tools", &request.tools)?;
        }
        if let Some(value) = &request.tool_choice {
            state.serialize_field("tool_choice", value)?;
        }
        if let Some(value) = request.parallel_tool_calls {
            state.serialize_field("parallel_tool_calls", &value)?;
        }
        if request.max_tokens != 0 {
            state.serialize_field("max_tokens", &request.max_tokens)?;
        }
        serialize_optional_field(&mut state, "temperature", request.temperature)?;
        serialize_optional_field(&mut state, "top_p", request.top_p)?;
        if let Some(top_k) = request.top_k {
            state.serialize_field("top_k", &top_k_wire_value(top_k))?;
        }
        serialize_optional_field(&mut state, "min_p", request.min_p)?;
        serialize_optional_field(&mut state, "repeat_penalty", request.repeat_penalty)?;
        serialize_optional_field(&mut state, "repetition_penalty", request.repetition_penalty)?;
        serialize_optional_field(&mut state, "frequency_penalty", request.frequency_penalty)?;
        serialize_optional_field(&mut state, "presence_penalty", request.presence_penalty)?;
        serialize_optional_field(&mut state, "dry_multiplier", request.dry_multiplier)?;
        serialize_optional_field(&mut state, "dry_base", request.dry_base)?;
        if request.dry_allowed_length != 0 {
            state.serialize_field("dry_allowed_length", &request.dry_allowed_length)?;
        }
        if !request.bad_words.is_empty() {
            state.serialize_field("bad_words", &request.bad_words)?;
        }
        if let Some(value) = request.include_reasoning {
            state.serialize_field("include_reasoning", &value)?;
        }
        if let Some(value) = request.enable_thinking {
            state.serialize_field("enable_thinking", &value)?;
        }
        if let Some(value) = &request.chat_template_kwargs {
            state.serialize_field("chat_template_kwargs", value)?;
        }
        if let Some(value) = &request.extra_body {
            state.serialize_field("extra_body", value)?;
        }
        state.end()
    }
}

/// Strict-schema engines (NInfer) accept `top_k` only as an integer, so a whole value goes
/// out without a fractional part.
fn top_k_wire_value(top_k: f64) -> Value {
    if top_k.fract() == 0.0 && top_k.abs() < 9.0e15 {
        json!(top_k as i64)
    } else {
        json!(top_k)
    }
}

fn serialize_top_k<S>(top_k: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match top_k {
        Some(value) => top_k_wire_value(*value).serialize(serializer),
        None => serializer.serialize_none(),
    }
}

fn serialize_optional_field<S>(
    state: &mut S,
    name: &'static str,
    value: Option<f64>,
) -> Result<(), S::Error>
where
    S: serde::ser::SerializeStruct,
{
    if let Some(value) = value {
        state.serialize_field(name, &value)?;
    }
    Ok(())
}

struct RedactedChatMessages<'a>(&'a [ChatMessage]);

impl Serialize for RedactedChatMessages<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;

        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for message in self.0 {
            sequence.serialize_element(&RedactedChatMessage(message))?;
        }
        sequence.end()
    }
}

struct RedactedChatMessage<'a>(&'a ChatMessage);

impl Serialize for RedactedChatMessage<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let message = self.0;
        let extra_fields = usize::from(message.tool_calls.is_some())
            + usize::from(message.tool_call_id.is_some())
            + usize::from(message.name.is_some());
        let mut state = serializer.serialize_struct("ChatMessage", 2 + extra_fields)?;
        state.serialize_field("role", &message.role)?;
        if message.content_parts.is_empty() {
            state.serialize_field("content", &message.content)?;
        } else {
            state.serialize_field("content", &RedactedChatContentParts(&message.content_parts))?;
        }
        if let Some(value) = &message.tool_calls {
            state.serialize_field("tool_calls", value)?;
        }
        if let Some(value) = &message.tool_call_id {
            state.serialize_field("tool_call_id", value)?;
        }
        if let Some(value) = &message.name {
            state.serialize_field("name", value)?;
        }
        state.end()
    }
}

struct RedactedChatContentParts<'a>(&'a [ChatContentPart]);

impl Serialize for RedactedChatContentParts<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;

        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for part in self.0 {
            sequence.serialize_element(&RedactedChatContentPart(part))?;
        }
        sequence.end()
    }
}

struct RedactedChatContentPart<'a>(&'a ChatContentPart);

impl Serialize for RedactedChatContentPart<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let part = self.0;
        let mut state = serializer.serialize_struct("ChatContentPart", 5)?;
        state.serialize_field("type", &part.part_type)?;
        if !part.text.is_empty() {
            state.serialize_field("text", &part.text)?;
        }
        if let Some(value) = &part.image_url {
            state.serialize_field("image_url", &RedactedChatImageUrl(value))?;
        }
        if let Some(value) = &part.video_url {
            state.serialize_field("video_url", &RedactedChatVideoUrl(value))?;
        }
        if let Some(value) = &part.cache_control {
            state.serialize_field("cache_control", value)?;
        }
        state.end()
    }
}

struct RedactedChatImageUrl<'a>(&'a ChatImageUrlPart);

impl Serialize for RedactedChatImageUrl<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let mut state = serializer.serialize_struct("ChatImageUrlPart", 2)?;
        let url = if self.0.url.trim_start().starts_with("data:") {
            "data:<redacted-image>"
        } else {
            self.0.url.as_str()
        };
        state.serialize_field("url", url)?;
        if !self.0.detail.is_empty() {
            state.serialize_field("detail", &self.0.detail)?;
        }
        state.end()
    }
}

struct RedactedChatVideoUrl<'a>(&'a ChatVideoUrlPart);

impl Serialize for RedactedChatVideoUrl<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let mut state = serializer.serialize_struct("ChatVideoUrlPart", 1)?;
        let url = if self.0.url.trim_start().starts_with("data:") {
            "data:<redacted-video>"
        } else {
            self.0.url.as_str()
        };
        state.serialize_field("url", url)?;
        state.end()
    }
}

/// AIFarm completion error.
pub type CompletionError = Box<dyn Error + Send + Sync + 'static>;

/// AIFarm completion result.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CompletionResult {
    /// AIFarm or direct job ID.
    pub job_id: String,
    /// Upstream HTTP status code.
    pub status_code: u16,
    /// Raw response body.
    pub raw_body: String,
    /// Decoded OpenAI-compatible response body.
    pub response: Option<Value>,
}

/// AIFarm Discovery response decoding error.
#[derive(Debug, Error)]
pub enum AifarmDecodeError {
    /// Discovery response body was not valid base64.
    #[error("decode dialog response body: {0}")]
    DiscoveryBody(#[from] base64::DecodeError),
    /// Decoded chat completion payload was not JSON.
    #[error("decode chat completion payload: {0}")]
    ChatCompletionPayload(serde_json::Error),
}

/// AIFarm request construction error.
#[derive(Debug, Error)]
pub enum AifarmRequestError {
    /// Chat completion request serialization failed.
    #[error("marshal chat completion request: {0}")]
    ChatCompletionRequest(serde_json::Error),
    /// Direct chat completion request serialization failed.
    #[error("marshal direct chat completion request: {0}")]
    DirectChatCompletionRequest(serde_json::Error),
    /// Accepted direct request did not include a request ID.
    #[error("direct dialog request accepted but request ID is missing")]
    DirectRequestIdMissing,
}

/// AIFarm HTTP client error.
#[derive(Debug, Error)]
pub enum AifarmClientError {
    /// Request build failed.
    #[error(transparent)]
    Request(#[from] AifarmRequestError),
    /// Decode failed.
    #[error(transparent)]
    Decode(#[from] AifarmDecodeError),
    /// HTTP transport failed.
    #[error("{0}")]
    Transport(String),
    /// Submit failed.
    #[error("submit dialog job: {0}")]
    Submit(String),
    /// Status check failed.
    #[error("check dialog job status: {0}")]
    CheckStatus(String),
    /// Direct submit failed.
    #[error("submit direct dialog request: {0}")]
    SubmitDirect(String),
    /// Direct status check failed.
    #[error("poll direct dialog request {request_id}: {message}")]
    PollDirect {
        /// Request ID.
        request_id: String,
        /// Message.
        message: String,
    },
    /// Empty direct response body.
    #[error("{0}")]
    EmptyDirectResponse(String),
    /// Upstream non-2xx discovery result.
    #[error("{0}")]
    Upstream(String),
    /// Discovery could not reach or route to the backend service.
    #[error("{0}")]
    BackendUnavailable(String),
    /// Unknown Discovery status.
    #[error("unknown dialog job status {0:?}")]
    UnknownStatus(String),
}

/// Openings the dialog model must never write. Gemma's vocabulary has no whole-tag
/// tokens, so each entry bans `<` followed by that word; Telegram's own markup (`<b>`,
/// `<a href`, `<code>`) stays legal because only these continuations are masked, and the
/// native tool-call token is a special token this never touches.
///
/// Measured on 300 replayed production turns: the transcript envelope fell from 92 of 150
/// wrapped answers to none, executed tool calls rose from 37 to 43 of 50, and reply length
/// and language did not move.
pub const DIALOG_SCAFFOLDING_BAD_WORDS: &[&str] = &[
    // The history envelope the prompt renders.
    "<message",
    "<messages",
    "<last_message",
    "<message_type",
    "<text",
    "<user",
    "<reply_to",
    "<attach",
    "<history",
    // The runtime context message.
    "<chat_context",
    "<current_",
    "<locale",
    "<reference_context",
    "<memory",
    "<shield",
    "<custom_persona",
    "<daily_persona",
    "<accent",
    // The system contract.
    "<system_contract",
    "<identity",
    "<base_voice",
    "<persona",
    "<task",
    "<rule",
    "<dialog_",
    "<answer_policy",
    "<output_and_memory",
    "<transport",
    "<tool_contract",
    "<naming",
    "<final_check",
    "<check",
    "<step",
    // Answer envelopes and reasoning channels the guard already fights.
    "<answer",
    "<final_",
    "<response",
    "<reply",
    "<think",
    "<thought",
    "<reasoning",
    "<channel",
    "<assistant",
    "<context",
];

/// The named preset a routing model config selects with `"bad_words": "dialog_scaffolding"`.
pub const DIALOG_SCAFFOLDING_PRESET: &str = "dialog_scaffolding";

/// Resolve a routing config value into the sequences to ban: the preset name, an explicit
/// list, or nothing at all. Textual tool-call forms are deliberately absent — they are how
/// the model calls tools today.
#[must_use]
pub fn resolve_bad_words(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(name)) if name.trim() == DIALOG_SCAFFOLDING_PRESET => {
            DIALOG_SCAFFOLDING_BAD_WORDS
                .iter()
                .map(|word| (*word).to_owned())
                .collect()
        }
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str())
            .map(str::to_owned)
            .filter(|word| !word.is_empty())
            .collect(),
        _ => Vec::new(),
    }
}

/// Which validator rejected this output, as the stable code a re-sample carries back to
/// the model. The typed variant answers it; only a `Response` message falls back to
/// matching, and then on its own leading sentence, because the tail of one can quote the
/// model's text and would otherwise pick the verdict.
#[must_use]
pub fn rejection_verdict_for(error: &(dyn Error + 'static)) -> &'static str {
    let mut current = Some(error);
    while let Some(err) = current {
        if let Some(dialog) = err.downcast_ref::<AifarmDialogError>() {
            return match dialog {
                AifarmDialogError::FinalAnswerContextLeak => "context_leak",
                AifarmDialogError::FinalAnswerPromptLeak => "prompt_leak",
                AifarmDialogError::FinalAnswerProtocolOnly => "protocol_only",
                AifarmDialogError::FinalAnswerPathological(_) => "pathological",
                AifarmDialogError::FinalAnswerRepeatsOpening => "repeated_opening",
                AifarmDialogError::FinalAnswerUnexecutedAction => "unexecuted_action",
                AifarmDialogError::ReasoningBudgetExhausted { .. } => "reasoning_only",
                AifarmDialogError::OutputBudgetExhausted { .. } => "budget_exhausted",
                AifarmDialogError::Response(message) => response_rejection_verdict(message),
                _ => "other",
            };
        }
        current = err.source();
    }
    crate::retry::rejection_verdict_code(&error.to_string())
}

fn response_rejection_verdict(message: &str) -> &'static str {
    const RESPONSE_VERDICTS: &[(&str, &str)] = &[
        ("tool protocol error", "protocol_only"),
        ("chat completion returned empty final text", "empty"),
        ("chat completion returned no message", "empty"),
    ];
    let message = message.trim_start();
    RESPONSE_VERDICTS
        .iter()
        .find(|(prefix, _)| message.starts_with(prefix))
        .map_or("other", |(_, code)| *code)
}

/// AIFarm dialog-service error.
#[derive(Debug, Error)]
pub enum AifarmDialogError {
    /// Message formatting failed.
    #[error(transparent)]
    Message(#[from] AifarmMessageError),
    /// Upstream response did not contain a usable assistant message.
    #[error("{0}")]
    Response(String),
    /// Upstream final answer copied prompt context only.
    #[error("chat completion returned only copied context messages")]
    FinalAnswerContextLeak,
    /// Upstream final answer reproduced the system contract or runtime context.
    #[error("chat completion returned copied prompt context text")]
    FinalAnswerPromptLeak,
    /// Upstream final answer contained protocol artifacts only.
    #[error("chat completion returned only protocol artifacts")]
    FinalAnswerProtocolOnly,
    /// Upstream final answer looked pathological.
    #[error("chat completion returned pathological final text: {0}")]
    FinalAnswerPathological(String),
    /// Upstream final answer opened the way one of the bot's latest replies opened.
    #[error("chat completion final text repeats a recent reply opening")]
    FinalAnswerRepeatsOpening,
    /// Upstream final answer announced a generation that no tool call started.
    #[error("chat completion final text announces a generation without a tool call")]
    FinalAnswerUnexecutedAction,
    /// Reasoning model spent the whole token budget thinking and produced no
    /// final content (`finish_reason="length"` with only `reasoning_content`).
    #[error(
        "chat completion returned reasoning without final content ({reasoning_chars} reasoning chars)"
    )]
    ReasoningBudgetExhausted { reasoning_chars: usize },
    /// Upstream exhausted the output budget after producing only partial final content.
    #[error(
        "chat completion output token budget exhausted with truncated final content ({output_chars} chars)"
    )]
    OutputBudgetExhausted { output_chars: usize },
    /// Native tool definitions failed to serialize.
    #[error("encode dialog tool definition: {0}")]
    ToolDefinition(serde_json::Error),
}

/// AIFarm history-summary generation error.
#[derive(Debug, Error)]
pub enum AifarmHistorySummaryError {
    /// Prompt rendering or reading failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// Input marshaling failed.
    #[error("marshal history summary input: {0}")]
    Input(serde_json::Error),
    /// Completion failed.
    #[error("generate chat history summary: {source}")]
    Completion {
        /// Concrete completion error.
        #[source]
        source: CompletionError,
    },
    /// Response did not contain usable assistant content.
    #[error("{0}")]
    Response(String),
    /// Summary JSON decode failed.
    #[error("decode chat history summary: {0}")]
    Decode(#[from] HistorySummaryDecodeError),
}

/// AIFarm memory extraction error.
#[derive(Debug, Error)]
pub enum AifarmMemoryExtractorError {
    /// Prompt rendering or reading failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// Input marshaling failed.
    #[error("marshal memory input: {0}")]
    Input(serde_json::Error),
    /// Completion failed.
    #[error("generate memory extraction: {source}")]
    Completion {
        /// Concrete completion error.
        #[source]
        source: CompletionError,
    },
    /// Response did not contain usable assistant content.
    #[error("{0}")]
    Response(String),
    /// Memory JSON decode failed.
    #[error(transparent)]
    Decode(#[from] openplotva_memory::DecodeExtractionError),
}

#[derive(Debug, Error)]
pub enum GenkitOpenAiCompatibleMemoryExtractorError {
    /// Prompt rendering or reading failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// Input marshaling failed.
    #[error("marshal memory input: {0}")]
    Input(serde_json::Error),
    /// Completion failed.
    #[error("generate memory extraction: {source}")]
    Completion {
        /// Concrete completion error.
        #[source]
        source: CompletionError,
    },
    /// Response did not contain usable assistant content.
    #[error("{0}")]
    Response(String),
    /// Memory JSON decode failed.
    #[error(transparent)]
    Decode(#[from] openplotva_memory::DecodeExtractionError),
}

#[derive(Debug, Error)]
pub enum GenkitOpenAiCompatibleHistorySummaryError {
    /// Prompt rendering or reading failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// Input marshaling failed.
    #[error("marshal history summary input: {0}")]
    Input(serde_json::Error),
    /// Completion failed.
    #[error("generate chat history summary: {source}")]
    Completion {
        /// Concrete completion error.
        #[source]
        source: CompletionError,
    },
    /// Response did not contain usable assistant content.
    #[error("{0}")]
    Response(String),
    /// Summary JSON decode failed.
    #[error("decode chat history summary: {0}")]
    Decode(#[from] HistorySummaryDecodeError),
}

/// AIFarm structured JSON generator error.
#[derive(Debug, Error)]
pub enum AifarmStructuredJsonError {
    /// Completion failed.
    #[error("complete structured JSON request")]
    Completion {
        /// Concrete completion error.
        #[source]
        source: CompletionError,
    },
    /// Response did not contain usable assistant content.
    #[error("structured JSON response: {0}")]
    Response(String),
}

/// AIFarm media optimizer error.
#[derive(Debug, Error)]
pub enum AifarmMediaOptimizerError {
    /// Prompt rendering failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// Input text is empty.
    #[error("empty text")]
    EmptyText,
    /// Structured JSON generation failed.
    #[error(transparent)]
    Structured(#[from] AifarmStructuredJsonError),
    /// Optimizer payload failed to decode.
    #[error("decode {label} payload: {source}")]
    Decode {
        label: &'static str,
        /// JSON decode source.
        #[source]
        source: serde_json::Error,
    },
    /// Song reprompt payload failed validation.
    #[error("song reprompt: {source}")]
    SongPrompt {
        /// Concrete song-prompt validation error.
        #[source]
        source: openplotva_media::acestep::AceStepError,
    },
    #[error(transparent)]
    VideoPrompt {
        #[from]
        source: openplotva_media::video::VideoOptimizeError,
    },
}

/// AIFarm status update.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatusUpdate {
    /// Job ID.
    pub job_id: String,
    /// Normalized status.
    pub status: String,
    /// Human status message.
    pub message: String,
    /// Upstream HTTP status.
    pub http_status: u16,
    /// Backend label.
    pub backend: String,
    /// Model label.
    pub model: String,
}

/// AIFarm HTTP method.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AifarmHttpMethod {
    /// GET.
    Get,
    /// POST.
    Post,
}

/// AIFarm HTTP request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AifarmHttpRequest {
    /// Method.
    pub method: AifarmHttpMethod,
    /// URL.
    pub url: String,
    /// Headers.
    pub headers: BTreeMap<String, String>,
    /// Body.
    pub body: Vec<u8>,
    /// Whether one fresh attempt is safe after the connection drops before a response:
    /// Discovery jobs carry an idempotency key, and reads repeat without effect.
    pub retry_on_connection_drop: bool,
}

/// AIFarm HTTP response.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AifarmHttpResponse {
    /// HTTP status code.
    pub status_code: u16,
    /// HTTP status text.
    pub status_text: String,
    /// Headers.
    pub headers: BTreeMap<String, String>,
    /// Body bytes.
    pub body: Vec<u8>,
}

/// Boxed AIFarm transport future.
pub type AifarmHttpFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AifarmHttpResponse, CompletionError>> + Send + 'a>>;

/// Minimal HTTP transport for AIFarm clients.
pub trait AifarmHttpTransport: Send + Sync {
    /// Send request.
    fn send<'a>(&'a self, request: AifarmHttpRequest) -> AifarmHttpFuture<'a>;
}

/// Reqwest-backed AIFarm transport.
#[derive(Clone, Debug)]
pub struct ReqwestAifarmTransport {
    client: reqwest::Client,
}

impl ReqwestAifarmTransport {
    /// Build transport.
    #[must_use]
    pub fn new(client: reqwest::Client) -> Self {
        Self { client }
    }
}

/// Discovery and the services behind it run on uvicorn, which closes a keep-alive connection
/// after 5 s idle. A pooled connection reused past that point fails before the request is
/// read ("error sending request"), and the walker then hands the turn to the next model, one
/// without tools. Idle connections retire just before the server's cutoff instead of after
/// reqwest's 90 s default.
const FARM_POOL_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(4);

impl Default for ReqwestAifarmTransport {
    fn default() -> Self {
        let client = reqwest::Client::builder()
            .pool_idle_timeout(FARM_POOL_IDLE_TIMEOUT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { client }
    }
}

impl AifarmHttpTransport for ReqwestAifarmTransport {
    fn send<'a>(&'a self, request: AifarmHttpRequest) -> AifarmHttpFuture<'a> {
        Box::pin(async move {
            let method = match request.method {
                AifarmHttpMethod::Get => reqwest::Method::GET,
                AifarmHttpMethod::Post => reqwest::Method::POST,
            };
            let send = || {
                let mut builder = self.client.request(method.clone(), &request.url);
                for (name, value) in &request.headers {
                    builder = builder.header(name, value);
                }
                if !request.body.is_empty() {
                    builder = builder.body(request.body.clone());
                }
                builder.send()
            };
            // A pooled connection the far side already dropped fails before any response.
            let response = match send().await {
                Err(err)
                    if request.retry_on_connection_drop
                        && (err.is_request() || err.is_connect())
                        && !err.is_timeout() =>
                {
                    send().await
                }
                result => result,
            }
            .map_err(|err| {
                Box::new(AifarmClientError::Transport(err.to_string())) as CompletionError
            })?;
            let status = response.status();
            let mut headers = BTreeMap::new();
            for (name, value) in response.headers() {
                if let Ok(value) = value.to_str() {
                    headers.insert(name.as_str().to_owned(), value.to_owned());
                }
            }
            let body = response
                .bytes()
                .await
                .map_err(|err| {
                    Box::new(AifarmClientError::Transport(err.to_string())) as CompletionError
                })?
                .to_vec();
            Ok(AifarmHttpResponse {
                status_code: status.as_u16(),
                status_text: status.canonical_reason().unwrap_or_default().to_owned(),
                headers,
                body,
            })
        })
    }
}

/// HTTP-backed AIFarm client.
#[derive(Clone, Debug)]
pub struct AifarmHttpClient<T = ReqwestAifarmTransport> {
    cfg: AifarmClientConfig,
    transport: T,
    trace_registry: Arc<crate::trace::LlmCallTraceRegistry>,
    prompt_store: Option<Arc<openplotva_prompts::PromptStore>>,
}

struct AifarmTracedCompletion {
    result: Result<CompletionResult, CompletionError>,
    artifact: Option<DialogTraceArtifacts>,
}

struct PendingAifarmTrace {
    context: crate::trace::LlmCallContext,
    artifact: DialogTraceArtifacts,
    tools_offered: bool,
    textual_tool_calls: bool,
}

impl AifarmHttpClient<ReqwestAifarmTransport> {
    #[must_use]
    pub fn new(cfg: AifarmClientConfig) -> Self {
        let cfg = cfg.with_defaults();
        Self {
            cfg,
            transport: ReqwestAifarmTransport::default(),
            trace_registry: crate::trace::global_registry(),
            prompt_store: None,
        }
    }
}

impl<T> AifarmHttpClient<T>
where
    T: AifarmHttpTransport,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: AifarmClientConfig, transport: T) -> Self {
        Self {
            cfg: cfg.with_defaults(),
            transport,
            trace_registry: crate::trace::global_registry(),
            prompt_store: None,
        }
    }

    #[must_use]
    pub fn with_prompt_store(mut self, prompt_store: Arc<openplotva_prompts::PromptStore>) -> Self {
        self.prompt_store = Some(prompt_store);
        self
    }

    fn prompt_store(&self) -> Option<&openplotva_prompts::PromptStore> {
        self.prompt_store.as_deref()
    }

    /// Override the trace registry (production uses the global one by default; tests
    /// inject an isolated registry).
    #[must_use]
    pub fn with_trace_registry(
        mut self,
        trace_registry: Arc<crate::trace::LlmCallTraceRegistry>,
    ) -> Self {
        self.trace_registry = trace_registry;
        self
    }

    /// Cap for one fast HTTP round-trip (direct completions, submits, status
    /// polls). Without it a hung connection pinned a dialog worker for minutes
    /// while the configured `request_timeout` sat unused.
    fn request_limit(&self) -> StdDuration {
        nonzero_duration(self.cfg.request_timeout, StdDuration::from_secs(30))
    }

    /// Cap for the blocking Discovery submit and for result polling: the farm
    /// kills the job at `task_timeout` (sent as `timeout_ms`), so a connection
    /// alive past that plus a transfer margin is dead, not slow.
    fn task_limit(&self) -> StdDuration {
        let task = nonzero_duration(self.cfg.task_timeout, StdDuration::from_secs(12 * 60));
        task.saturating_add(task.min(StdDuration::from_secs(30)))
    }

    /// Total local budget for waiting out Discovery capacity, mirroring the
    /// `wait_for_capacity_ms` the farm receives; previously this loop retried
    /// forever at one-second intervals.
    fn capacity_wait_limit(&self) -> StdDuration {
        nonzero_duration(self.cfg.capacity_wait, StdDuration::from_secs(60))
    }

    /// Cap for `/v1/jobs/sync`: Discovery may first wait for capacity, then hold
    /// the connection until the result is ready, then the body has to arrive.
    fn sync_submit_limit(&self) -> StdDuration {
        self.capacity_wait_limit()
            .saturating_add(discovery_result_wait(&self.cfg))
            .saturating_add(self.request_limit())
    }

    async fn send_bounded(
        &self,
        request: AifarmHttpRequest,
        limit: StdDuration,
        what: &str,
    ) -> Result<AifarmHttpResponse, CompletionError> {
        match tokio::time::timeout(limit, self.transport.send(request)).await {
            Ok(result) => result,
            Err(_) => Err(Box::new(AifarmClientError::Transport(format!(
                "{what} timed out after {}s",
                limit.as_secs()
            ))) as CompletionError),
        }
    }

    /// Complete using direct endpoint when configured, otherwise Discovery.
    pub async fn complete(
        &self,
        request: ChatCompletionRequest,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        self.complete_traced(request, on_status).await.result
    }

    async fn complete_traced(
        &self,
        mut request: ChatCompletionRequest,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> AifarmTracedCompletion {
        if request.model.trim().is_empty() {
            request.model = self.cfg.default_model.clone();
        }
        normalize_request_for_client(&mut request, &self.cfg);
        let pending_trace = pending_aifarm_trace(&request);
        let started = std::time::Instant::now();
        let result = if self.uses_direct_endpoint() {
            self.complete_direct_with_job_id(request, &generated_dialog_job_id(), on_status)
                .await
        } else {
            self.complete_discovery_with_job_id(request, &generated_dialog_job_id(), on_status)
                .await
        };
        let artifact = self.finish_call_trace(pending_trace, &result, started.elapsed());
        AifarmTracedCompletion { result, artifact }
    }

    /// Emit one trace record per model round-trip when the request carries trace
    /// metadata. Fires on success and error.
    fn finish_call_trace(
        &self,
        pending: Option<PendingAifarmTrace>,
        result: &Result<CompletionResult, CompletionError>,
        elapsed: StdDuration,
    ) -> Option<DialogTraceArtifacts> {
        let PendingAifarmTrace {
            context,
            mut artifact,
            tools_offered,
            textual_tool_calls,
        } = pending?;
        match result {
            Ok(completion) => {
                apply_aifarm_trace_result(&mut artifact, completion);
                if artifact.flow == "dialog"
                    && let Some(error) = dialog_response_semantic_error(
                        completion.response.as_ref(),
                        &artifact.provider,
                        tools_offered,
                        textual_tool_calls,
                    )
                {
                    artifact.error = error;
                }
            }
            Err(error) => {
                artifact.error = error.to_string();
            }
        }
        let duration_ms = i32::try_from(elapsed.as_millis()).unwrap_or(i32::MAX);
        self.trace_registry.observe(crate::trace::LlmCallRecord {
            context,
            artifact: artifact.clone(),
            duration_ms,
            run: None,
        });
        Some(artifact)
    }

    pub async fn complete_discovery_with_job_id(
        &self,
        request: ChatCompletionRequest,
        job_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        let outcome = self
            .submit_with_capacity_wait(&request, job_id, on_status)
            .await?;
        self.finish_discovery_submit(outcome, on_status).await
    }

    /// Complete a raw JSON request through Discovery.
    pub async fn complete_json_discovery(
        &self,
        request: Value,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        self.complete_json_discovery_with_job_id(request, &generated_dialog_job_id(), on_status)
            .await
    }

    /// Complete a raw JSON request through Discovery with supplied job ID.
    pub async fn complete_json_discovery_with_job_id(
        &self,
        request: Value,
        job_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        let outcome = self
            .submit_json_with_capacity_wait(&request, job_id, on_status)
            .await?;
        self.finish_discovery_submit(outcome, on_status).await
    }

    /// Complete through a direct OpenAI-compatible endpoint with supplied job ID.
    pub async fn complete_direct_with_job_id(
        &self,
        mut request: ChatCompletionRequest,
        job_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        normalize_request_for_client(&mut request, &self.cfg);
        let body = direct_chat_completion_body(&request)
            .map_err(|err| Box::new(err) as CompletionError)?;
        emit_status(
            on_status,
            StatusUpdate {
                job_id: job_id.to_owned(),
                status: STATUS_SUBMITTED.to_owned(),
                message: "dialog request submitted".to_owned(),
                ..StatusUpdate::default()
            },
        );
        // For synchronous OpenAI-compatible endpoints this POST *is* the
        // generation call and legitimately runs for minutes, so it gets the
        // task budget, not the fast-round-trip budget; callers with a stricter
        // wall clock (the dialog turn) cut the whole attempt at their deadline.
        let response = self
            .send_bounded(
                AifarmHttpRequest {
                    method: AifarmHttpMethod::Post,
                    url: self.cfg.direct_url.clone(),
                    headers: direct_completion_headers(&self.cfg, &request),
                    body,
                    retry_on_connection_drop: false,
                },
                self.task_limit(),
                "direct dialog request",
            )
            .await?;
        let raw_body = response_body_text(&response);
        if response.status_code == 202 {
            let request_id = resolve_direct_request_id(&response.headers, &raw_body)
                .map_err(|err| Box::new(err) as CompletionError)?;
            emit_status(
                on_status,
                StatusUpdate {
                    job_id: request_id.clone(),
                    status: STATUS_QUEUED.to_owned(),
                    message: "dialog request accepted, polling status".to_owned(),
                    http_status: response.status_code,
                    ..StatusUpdate::default()
                },
            );
            return self.poll_direct_result(&request_id, on_status).await;
        }
        direct_http_status_error("direct dialog request", &response, &raw_body)?;
        let decoded = decode_direct_completion_payload(
            &response.body,
            &raw_body,
            "direct dialog request succeeded but response body is empty",
            "decode direct chat completion payload",
        )?;
        emit_status(
            on_status,
            StatusUpdate {
                job_id: job_id.to_owned(),
                status: STATUS_SUCCEEDED.to_owned(),
                message: "dialog request completed".to_owned(),
                http_status: response.status_code,
                ..StatusUpdate::default()
            },
        );
        Ok(CompletionResult {
            job_id: job_id.to_owned(),
            status_code: response.status_code,
            raw_body,
            response: Some(decoded),
        })
    }

    fn uses_direct_endpoint(&self) -> bool {
        !self.cfg.direct_url.trim().is_empty()
    }

    async fn submit_with_capacity_wait(
        &self,
        request: &ChatCompletionRequest,
        job_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<DiscoverySubmitOutcome, CompletionError> {
        let wait_deadline = tokio::time::Instant::now() + self.capacity_wait_limit();
        loop {
            match self.submit_discovery(request, job_id).await {
                Ok(result) => return Ok(result),
                Err(err) => {
                    if retryable_reason(err.as_ref()) != Some(FailureReason::CapacityUnavailable) {
                        return Err(err);
                    }
                    if self.cfg.fail_fast_on_capacity_unavailable
                        || tokio::time::Instant::now() >= wait_deadline
                    {
                        return Err(err);
                    }
                    emit_status(
                        on_status,
                        StatusUpdate {
                            status: STATUS_QUEUED.to_owned(),
                            message: "waiting for Discovery service capacity".to_owned(),
                            ..StatusUpdate::default()
                        },
                    );
                    tokio::time::sleep(nonzero_duration(
                        self.cfg.capacity_poll_interval,
                        StdDuration::from_secs(1),
                    ))
                    .await;
                }
            }
        }
    }

    async fn submit_json_with_capacity_wait(
        &self,
        request: &Value,
        job_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<DiscoverySubmitOutcome, CompletionError> {
        let wait_deadline = tokio::time::Instant::now() + self.capacity_wait_limit();
        loop {
            match self.submit_json_discovery(request, job_id).await {
                Ok(result) => return Ok(result),
                Err(err) => {
                    if retryable_reason(err.as_ref()) != Some(FailureReason::CapacityUnavailable) {
                        return Err(err);
                    }
                    if self.cfg.fail_fast_on_capacity_unavailable
                        || tokio::time::Instant::now() >= wait_deadline
                    {
                        return Err(err);
                    }
                    emit_status(
                        on_status,
                        StatusUpdate {
                            status: STATUS_QUEUED.to_owned(),
                            message: "waiting for Discovery service capacity".to_owned(),
                            ..StatusUpdate::default()
                        },
                    );
                    tokio::time::sleep(nonzero_duration(
                        self.cfg.capacity_poll_interval,
                        StdDuration::from_secs(1),
                    ))
                    .await;
                }
            }
        }
    }

    async fn submit_discovery(
        &self,
        request: &ChatCompletionRequest,
        job_id: &str,
    ) -> Result<DiscoverySubmitOutcome, CompletionError> {
        let job_request = build_discovery_job_request(&self.cfg, job_id, request)
            .map_err(|err| Box::new(err) as CompletionError)?;
        let body = serde_json::to_vec(&job_request).map_err(|err| {
            Box::new(AifarmClientError::Submit(err.to_string())) as CompletionError
        })?;
        let response = self
            .send_bounded(
                AifarmHttpRequest {
                    method: AifarmHttpMethod::Post,
                    url: self.cfg.endpoint("/v1/jobs/sync"),
                    headers: [("Content-Type".to_owned(), "application/json".to_owned())].into(),
                    body,
                    retry_on_connection_drop: true,
                },
                self.sync_submit_limit(),
                "discovery sync submit",
            )
            .await?;
        decode_discovery_submit_response(&response, job_id)
    }

    async fn submit_json_discovery(
        &self,
        request: &Value,
        job_id: &str,
    ) -> Result<DiscoverySubmitOutcome, CompletionError> {
        let job_request = build_discovery_json_job_request(&self.cfg, job_id, request)
            .map_err(|err| Box::new(err) as CompletionError)?;
        let body = serde_json::to_vec(&job_request).map_err(|err| {
            Box::new(AifarmClientError::Submit(err.to_string())) as CompletionError
        })?;
        let response = self
            .send_bounded(
                AifarmHttpRequest {
                    method: AifarmHttpMethod::Post,
                    url: self.cfg.endpoint("/v1/jobs/sync"),
                    headers: [("Content-Type".to_owned(), "application/json".to_owned())].into(),
                    body,
                    retry_on_connection_drop: true,
                },
                self.sync_submit_limit(),
                "discovery sync submit",
            )
            .await?;
        decode_discovery_submit_response(&response, job_id)
    }

    async fn finish_discovery_submit(
        &self,
        outcome: DiscoverySubmitOutcome,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        let DiscoverySubmitOutcome {
            job_id,
            initial_status,
            finished,
        } = outcome;
        emit_status(
            on_status,
            StatusUpdate {
                job_id: job_id.clone(),
                status: STATUS_SUBMITTED.to_owned(),
                message: "dialog job submitted".to_owned(),
                ..StatusUpdate::default()
            },
        );
        if !initial_status.status.is_empty() {
            emit_status(
                on_status,
                StatusUpdate {
                    job_id: job_id.clone(),
                    status: initial_status.status.clone(),
                    message: initial_status.message.clone(),
                    ..StatusUpdate::default()
                },
            );
        }
        if let Some(finished) = finished {
            return finished;
        }
        self.poll_discovery_result(&job_id, &initial_status, on_status)
            .await
    }

    async fn poll_discovery_result(
        &self,
        job_id: &str,
        initial_status: &StatusUpdate,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        let mut last_status = normalize_status(&initial_status.status);
        // The blocking submit returns at queue ADMISSION, so a job may still
        // wait for a farm worker before its own task_timeout window starts.
        // Allow the capacity budget for queueing, then re-anchor the task
        // budget when the job is first seen running.
        let mut running_seen = is_running_status(&last_status);
        let mut poll_deadline = if running_seen {
            tokio::time::Instant::now() + self.task_limit()
        } else {
            tokio::time::Instant::now() + self.capacity_wait_limit() + self.task_limit()
        };
        loop {
            if tokio::time::Instant::now() >= poll_deadline {
                return Err(Box::new(AifarmClientError::Transport(format!(
                    "discovery job {job_id} did not finish within the task timeout"
                ))));
            }
            let remaining = poll_deadline.saturating_duration_since(tokio::time::Instant::now());
            let wait = remaining.min(DISCOVERY_MAX_RESULT_WAIT);
            let asked = tokio::time::Instant::now();
            let status = self.check_discovery_status(job_id, wait).await?;
            let normalized = normalize_status(&status.status);
            if (is_queued_status(&normalized) || is_running_status(&normalized))
                && asked.elapsed() < DISCOVERY_LONG_POLL_MIN_HOLD
            {
                // An older Discovery ignores `wait_ms`; fall back to interval polling.
                tokio::time::sleep(nonzero_duration(
                    self.cfg.poll_interval,
                    StdDuration::from_secs(1),
                ))
                .await;
            }
            if !running_seen && is_running_status(&normalized) {
                running_seen = true;
                poll_deadline = tokio::time::Instant::now() + self.task_limit();
            }
            if !normalized.is_empty() && normalized != last_status {
                emit_status(on_status, status.as_update_with_status(&normalized));
                last_status = normalized.clone();
            }
            match discovery_result_from_status(job_id, &status, &normalized)? {
                Some(result) => return Ok(result),
                None => continue,
            }
        }
    }

    async fn check_discovery_status(
        &self,
        job_id: &str,
        wait: StdDuration,
    ) -> Result<DiscoveryJobStatus, CompletionError> {
        let response = self
            .send_bounded(
                AifarmHttpRequest {
                    method: AifarmHttpMethod::Get,
                    url: self.cfg.endpoint(&format!(
                        "/v1/jobs/{}?wait_ms={}",
                        job_id.trim(),
                        wait.as_millis()
                    )),
                    headers: BTreeMap::new(),
                    body: Vec::new(),
                    retry_on_connection_drop: true,
                },
                wait.saturating_add(self.request_limit()),
                "discovery job status poll",
            )
            .await?;
        if !(200..300).contains(&response.status_code) {
            return Err(Box::new(AifarmClientError::CheckStatus(format!(
                "status {}: {}",
                response.status_code,
                response_body_text(&response)
            ))));
        }
        let envelope =
            serde_json::from_slice::<DiscoveryJobEnvelope>(&response.body).map_err(|err| {
                Box::new(AifarmClientError::CheckStatus(format!(
                    "decode dialog job status response: {err}"
                ))) as CompletionError
            })?;
        discovery_status_from_envelope(job_id, &envelope)
            .map_err(|err| Box::new(err) as CompletionError)
    }

    async fn poll_direct_result(
        &self,
        request_id: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<CompletionResult, CompletionError> {
        let poll_deadline = tokio::time::Instant::now() + self.task_limit();
        loop {
            let response = self.check_direct_status(request_id).await?;
            if response.status_code == 202 {
                if tokio::time::Instant::now() >= poll_deadline {
                    return Err(Box::new(AifarmClientError::Transport(format!(
                        "direct dialog request {request_id} did not finish within the task timeout"
                    ))));
                }
                tokio::time::sleep(nonzero_duration(
                    self.cfg.poll_interval,
                    StdDuration::from_secs(1),
                ))
                .await;
                continue;
            }
            emit_status(
                on_status,
                StatusUpdate {
                    job_id: request_id.to_owned(),
                    status: STATUS_SUCCEEDED.to_owned(),
                    message: "dialog request completed".to_owned(),
                    http_status: response.status_code,
                    ..StatusUpdate::default()
                },
            );
            let raw_body = response_body_text(&response);
            let decoded = decode_direct_completion_payload(
                &response.body,
                &raw_body,
                &format!("direct dialog status {request_id} succeeded but response body is empty"),
                &format!("decode direct dialog status payload {request_id}"),
            )?;
            return Ok(CompletionResult {
                job_id: request_id.to_owned(),
                status_code: response.status_code,
                raw_body,
                response: Some(decoded),
            });
        }
    }

    async fn check_direct_status(
        &self,
        request_id: &str,
    ) -> Result<AifarmHttpResponse, CompletionError> {
        let response = self
            .send_bounded(
                AifarmHttpRequest {
                    method: AifarmHttpMethod::Get,
                    url: direct_status_endpoint(&self.cfg.direct_url, request_id),
                    headers: direct_status_headers(&self.cfg),
                    body: Vec::new(),
                    retry_on_connection_drop: true,
                },
                self.request_limit(),
                "direct dialog status poll",
            )
            .await?;
        if response.status_code == 202 {
            return Ok(response);
        }
        direct_http_status_error(
            &format!("poll direct dialog request {request_id}"),
            &response,
            &response_body_text(&response),
        )?;
        Ok(response)
    }
}

/// AIFarm dialog service configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AifarmDialogConfig {
    /// Public provider name.
    pub provider_name: String,
    /// AIFarm HTTP client configuration.
    pub client: AifarmClientConfig,
    /// Default model.
    pub model: String,
    /// Maximum tool-loop iterations.
    /// Maximum selected history turns including the current turn.
    pub max_history: usize,
    /// Configured max output tokens.
    pub max_tokens: i32,
    /// Temperature.
    pub temperature: Option<f64>,
    /// Top-p.
    pub top_p: Option<f64>,
    /// llama.cpp repeat penalty.
    pub repeat_penalty: Option<f64>,
    /// Frequency penalty.
    pub frequency_penalty: Option<f64>,
    /// Presence penalty.
    pub presence_penalty: Option<f64>,
    /// DRY multiplier.
    pub dry_multiplier: Option<f64>,
    /// DRY base.
    pub dry_base: Option<f64>,
    /// DRY allowed length.
    pub dry_allowed_length: i32,
    /// Whether OpenAI-compatible native tool calls are enabled.
    /// Whether model thinking is enabled.
    pub enable_thinking: Option<bool>,
    /// Whether reasoning output is included.
    pub include_reasoning: Option<bool>,
}

/// AIFarm history-summary generator configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AifarmHistorySummaryConfig {
    /// AIFarm HTTP client configuration.
    pub client: AifarmClientConfig,
    /// Model name.
    pub model: String,
    /// Maximum output tokens.
    pub max_output_tokens: i32,
    /// Temperature; unset takes the model family's default.
    pub temperature: Option<f64>,
    /// Top-p; unset takes the model family's default.
    pub top_p: Option<f64>,
    /// Top-k; unset takes the model family's default.
    pub top_k: Option<f64>,
    /// Whether model thinking is enabled.
    pub enable_thinking: Option<bool>,
    /// Whether reasoning output is included.
    pub include_reasoning: Option<bool>,
}

/// AIFarm memory extractor configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AifarmMemoryExtractorConfig {
    /// AIFarm HTTP client configuration.
    pub client: AifarmClientConfig,
    /// Model name.
    pub model: String,
    /// Maximum output tokens.
    pub max_output_tokens: i32,
    /// Temperature; unset takes the model family's default.
    pub temperature: Option<f64>,
    /// Top-p; unset takes the model family's default.
    pub top_p: Option<f64>,
    /// Top-k; unset takes the model family's default.
    pub top_k: Option<f64>,
    /// Frequency penalty; unset takes the model family's default.
    pub frequency_penalty: Option<f64>,
    /// Presence penalty; unset takes the model family's default.
    pub presence_penalty: Option<f64>,
    /// Whether model thinking is enabled.
    pub enable_thinking: Option<bool>,
    /// Whether reasoning output is included.
    pub include_reasoning: Option<bool>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GenkitOpenAiCompatibleMemoryExtractorConfig {
    /// OpenAI-compatible `/chat/completions` URL.
    pub direct_url: String,
    /// Provider API key.
    pub api_key: String,
    /// Provider model without the GenKit provider prefix.
    pub model: String,
    /// Request timeout.
    pub request_timeout: StdDuration,
    /// Maximum output tokens.
    pub max_output_tokens: i32,
    /// Temperature.
    pub temperature: f64,
    /// Top-p.
    pub top_p: f64,
}

impl Default for GenkitOpenAiCompatibleMemoryExtractorConfig {
    fn default() -> Self {
        Self {
            direct_url: String::new(),
            api_key: String::new(),
            model: String::new(),
            request_timeout: StdDuration::ZERO,
            max_output_tokens: DEFAULT_MEMORY_MAX_OUTPUT_TOKENS,
            temperature: 0.2,
            top_p: 0.9,
        }
    }
}

impl GenkitOpenAiCompatibleMemoryExtractorConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        if self.max_output_tokens <= 0 {
            self.max_output_tokens = DEFAULT_MEMORY_MAX_OUTPUT_TOKENS;
        }
        if self.temperature <= 0.0 {
            self.temperature = 0.2;
        }
        if self.top_p <= 0.0 {
            self.top_p = 0.9;
        }
        if self.request_timeout == StdDuration::ZERO {
            self.request_timeout = StdDuration::from_secs(600);
        }
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GenkitOpenAiCompatibleHistorySummaryConfig {
    /// OpenAI-compatible `/chat/completions` URL.
    pub direct_url: String,
    /// Provider API key.
    pub api_key: String,
    /// Provider model without the GenKit provider prefix.
    pub model: String,
    /// Request timeout.
    pub request_timeout: StdDuration,
    /// Maximum output tokens.
    pub max_output_tokens: i32,
    /// Temperature.
    pub temperature: f64,
    /// Top-p.
    pub top_p: f64,
}

impl Default for GenkitOpenAiCompatibleHistorySummaryConfig {
    fn default() -> Self {
        Self {
            direct_url: String::new(),
            api_key: String::new(),
            model: String::new(),
            request_timeout: StdDuration::ZERO,
            max_output_tokens: DEFAULT_HISTORY_SUMMARY_MAX_OUTPUT_TOKENS,
            temperature: 0.45,
            top_p: 0.9,
        }
    }
}

impl GenkitOpenAiCompatibleHistorySummaryConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        if self.max_output_tokens <= 0 {
            self.max_output_tokens = DEFAULT_HISTORY_SUMMARY_MAX_OUTPUT_TOKENS;
        }
        if self.temperature <= 0.0 {
            self.temperature = 0.45;
        }
        if self.top_p <= 0.0 {
            self.top_p = 0.9;
        }
        if self.request_timeout == StdDuration::ZERO {
            self.request_timeout = StdDuration::from_secs(600);
        }
        self
    }
}

/// AIFarm structured JSON generator configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AifarmStructuredJsonConfig {
    /// AIFarm HTTP client configuration.
    pub client: AifarmClientConfig,
    /// Default model.
    pub model: String,
    /// Default maximum output tokens.
    pub max_tokens: i32,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AifarmStructuredJsonMessage {
    /// Message role.
    pub role: String,
    /// Message content.
    pub content: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AifarmStructuredJsonRequest {
    /// JSON schema name / flow name.
    pub name: String,
    /// Per-request model override.
    pub model: String,
    /// Chat messages.
    pub messages: Vec<AifarmStructuredJsonMessage>,
    /// JSON schema object.
    pub schema: Value,
    /// Per-request maximum output tokens.
    pub max_tokens: i32,
    /// Per-request temperature.
    pub temperature: f64,
    /// Image data URLs the last user message shows before its text.
    pub images: Vec<String>,
}

impl AifarmHistorySummaryConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        self.model = default_string(&self.model, AIFARM_DEFAULT_HISTORY_SUMMARY_MODEL);
        self.max_output_tokens = if self.max_output_tokens <= 0 {
            DEFAULT_HISTORY_SUMMARY_MAX_OUTPUT_TOKENS
        } else {
            self.max_output_tokens
        };
        let family = worker_sampling_for_model(&self.model);
        self.temperature = Some(self.temperature.unwrap_or(family.temperature));
        self.top_p = self.top_p.or(family.top_p);
        self.top_k = self.top_k.or(family.top_k);
        if self.client.default_model.trim().is_empty() {
            self.client.default_model = self.model.clone();
        }
        if self.client.service_name.trim().is_empty() {
            self.client.service_name = DEFAULT_SERVICE_NAME.to_owned();
        }
        if self.client.endpoint_name.trim().is_empty() {
            self.client.endpoint_name = DEFAULT_ENDPOINT_NAME.to_owned();
        }
        if self.client.request_timeout == StdDuration::ZERO {
            self.client.request_timeout = StdDuration::from_secs(11 * 60);
        }
        if self.client.poll_interval == StdDuration::ZERO {
            self.client.poll_interval = StdDuration::from_secs(1);
        }
        if self.client.task_timeout == StdDuration::ZERO {
            self.client.task_timeout = StdDuration::from_secs(12 * 60);
        }
        if self.client.capacity_wait == StdDuration::ZERO {
            self.client.capacity_wait = StdDuration::from_secs(10 * 60);
        }
        if self.client.capacity_poll_interval == StdDuration::ZERO {
            self.client.capacity_poll_interval = StdDuration::from_secs(1);
        }
        self.client.workload = AIFARM_WORKLOAD_SUMMARY.to_owned();
        self.enable_thinking = Some(false);
        self.include_reasoning = Some(false);
        self
    }
}

impl AifarmMemoryExtractorConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        self.model = default_string(&self.model, DEFAULT_MODEL_NAME);
        self.max_output_tokens = if self.max_output_tokens <= 0 {
            DEFAULT_MEMORY_MAX_OUTPUT_TOKENS
        } else {
            self.max_output_tokens
        };
        // Fill what the deployment and the route left unset from the model
        // family, then clamp penalties to the [-2.0, 2.0] range the
        // OpenAI-compatible backend enforces so an out-of-range or non-finite
        // operator override cannot 400 every extraction request.
        let family = worker_sampling_for_model(&self.model);
        self.temperature = Some(self.temperature.unwrap_or(family.temperature));
        self.top_p = self.top_p.or(family.top_p);
        self.top_k = self.top_k.or(family.top_k);
        self.frequency_penalty = Some(clamp_penalty(
            self.frequency_penalty.unwrap_or(family.penalty),
            family.penalty,
        ));
        self.presence_penalty = Some(clamp_penalty(
            self.presence_penalty.unwrap_or(family.penalty),
            family.penalty,
        ));
        if self.client.default_model.trim().is_empty() {
            self.client.default_model = self.model.clone();
        }
        if self.client.service_name.trim().is_empty() {
            self.client.service_name = DEFAULT_SERVICE_NAME.to_owned();
        }
        if self.client.endpoint_name.trim().is_empty() {
            self.client.endpoint_name = DEFAULT_ENDPOINT_NAME.to_owned();
        }
        if self.client.request_timeout == StdDuration::ZERO {
            self.client.request_timeout = StdDuration::from_secs(11 * 60);
        }
        if self.client.poll_interval == StdDuration::ZERO {
            self.client.poll_interval = StdDuration::from_secs(1);
        }
        if self.client.task_timeout == StdDuration::ZERO {
            self.client.task_timeout = StdDuration::from_secs(12 * 60);
        }
        if self.client.capacity_wait == StdDuration::ZERO {
            self.client.capacity_wait = StdDuration::from_secs(10 * 60);
        }
        if self.client.capacity_poll_interval == StdDuration::ZERO {
            self.client.capacity_poll_interval = StdDuration::from_secs(1);
        }
        self.client.priority = DISCOVERY_PRIORITY_MEMORY;
        self.client.workload = AIFARM_WORKLOAD_MEMORY.to_owned();
        self.enable_thinking = Some(false);
        self.include_reasoning = Some(false);
        self
    }
}

impl AifarmStructuredJsonConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        self.model = default_string(&self.model, DEFAULT_MODEL_NAME);
        self.max_tokens = if self.max_tokens <= 0 {
            1024
        } else {
            self.max_tokens
        };
        if self.client.base_url.trim().is_empty() {
            self.client.base_url = DEFAULT_AIFARM_BASE_URL.to_owned();
        }
        if self.client.default_model.trim().is_empty() {
            self.client.default_model = self.model.clone();
        }
        if self.client.service_name.trim().is_empty() {
            self.client.service_name = DEFAULT_SERVICE_NAME.to_owned();
        }
        if self.client.endpoint_name.trim().is_empty() {
            self.client.endpoint_name = DEFAULT_ENDPOINT_NAME.to_owned();
        }
        if self.client.request_timeout == StdDuration::ZERO {
            self.client.request_timeout = StdDuration::from_secs(45);
        }
        self.client.task_timeout = if self.client.task_timeout == StdDuration::ZERO {
            StdDuration::from_secs(2 * 60)
        } else {
            self.client.task_timeout.min(StdDuration::from_secs(2 * 60))
        };
        if self.client.request_timeout <= self.client.task_timeout {
            self.client.request_timeout = self.client.task_timeout + StdDuration::from_secs(5);
        }
        if self.client.poll_interval == StdDuration::ZERO {
            self.client.poll_interval = StdDuration::from_secs(1);
        }
        if self.client.capacity_wait == StdDuration::ZERO {
            self.client.capacity_wait = StdDuration::from_secs(5);
        }
        if self.client.capacity_poll_interval == StdDuration::ZERO {
            self.client.capacity_poll_interval = StdDuration::from_secs(1);
        }
        self.client.priority = DISCOVERY_PRIORITY_INTERACTIVE;
        self.client.workload = AIFARM_WORKLOAD_STRUCTURED.to_owned();
        self
    }
}

impl AifarmDialogConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        self.provider_name = default_string(&self.provider_name, PROVIDER_AIFARM);
        self.model = default_string(&self.model, DEFAULT_MODEL_NAME);
        self.max_history = if self.max_history == 0 {
            DEFAULT_CONTEXT_HISTORY_LIMIT
        } else {
            self.max_history
        };
        if self.client.default_model.trim().is_empty() {
            self.client.default_model = self.model.clone();
        }
        if self.client.service_name.trim().is_empty() {
            self.client.service_name = DEFAULT_SERVICE_NAME.to_owned();
        }
        if self.client.endpoint_name.trim().is_empty() {
            self.client.endpoint_name = DEFAULT_ENDPOINT_NAME.to_owned();
        }
        self.client.priority = DISCOVERY_PRIORITY_INTERACTIVE;
        self.client.workload = default_string(&self.client.workload, AIFARM_WORKLOAD_DIALOG);
        if self
            .provider_name
            .trim()
            .eq_ignore_ascii_case(PROVIDER_AIFARM)
        {
            self.enable_thinking = Some(false);
            self.include_reasoning = Some(false);
        }
        self
    }

    fn provider(&self) -> String {
        canonical_provider_name(&self.provider_name)
    }

    fn model_for_input(&self, input: &DialogInput) -> String {
        default_string(&input.model, &self.model)
    }

    fn max_tokens_for_input(&self, input: &DialogInput) -> i32 {
        if input.max_output_tokens <= 0 {
            return self.max_tokens;
        }
        if self.max_tokens <= 0 {
            return input.max_output_tokens;
        }
        input.max_output_tokens.min(self.max_tokens)
    }
}

/// HTTP-backed AIFarm dialog provider.
#[derive(Clone)]
pub struct AifarmDialogProvider<T = ReqwestAifarmTransport> {
    cfg: AifarmDialogConfig,
    client: AifarmHttpClient<T>,
    provider_name: String,
}

/// HTTP-backed AIFarm history-summary generator.
#[derive(Clone)]
pub struct AifarmHistorySummaryGenerator<T = ReqwestAifarmTransport> {
    cfg: AifarmHistorySummaryConfig,
    client: AifarmHttpClient<T>,
}

/// HTTP-backed AIFarm memory extractor.
#[derive(Clone)]
pub struct AifarmMemoryExtractor<T = ReqwestAifarmTransport> {
    cfg: AifarmMemoryExtractorConfig,
    client: AifarmHttpClient<T>,
}

/// HTTP-backed GenKit OpenAI-compatible memory extractor.
#[derive(Clone)]
pub struct GenkitOpenAiCompatibleMemoryExtractor<T = ReqwestAifarmTransport> {
    cfg: GenkitOpenAiCompatibleMemoryExtractorConfig,
    client: AifarmHttpClient<T>,
}

/// HTTP-backed GenKit OpenAI-compatible history-summary generator.
#[derive(Clone)]
pub struct GenkitOpenAiCompatibleHistorySummaryGenerator<T = ReqwestAifarmTransport> {
    cfg: GenkitOpenAiCompatibleHistorySummaryConfig,
    client: AifarmHttpClient<T>,
}

/// HTTP-backed AIFarm structured JSON generator.
#[derive(Clone)]
pub struct AifarmStructuredJsonGenerator<T = ReqwestAifarmTransport> {
    cfg: AifarmStructuredJsonConfig,
    client: AifarmHttpClient<T>,
}

impl AifarmHistorySummaryGenerator<ReqwestAifarmTransport> {
    /// Build a reqwest-backed history-summary generator.
    #[must_use]
    pub fn new(cfg: AifarmHistorySummaryConfig) -> Self {
        let cfg = cfg.with_defaults();
        let client =
            AifarmHttpClient::with_transport(cfg.client.clone(), ReqwestAifarmTransport::default());
        Self { cfg, client }
    }
}

impl AifarmMemoryExtractor<ReqwestAifarmTransport> {
    /// Build a reqwest-backed memory extractor.
    #[must_use]
    pub fn new(cfg: AifarmMemoryExtractorConfig) -> Self {
        let cfg = cfg.with_defaults();
        let client =
            AifarmHttpClient::with_transport(cfg.client.clone(), ReqwestAifarmTransport::default());
        Self { cfg, client }
    }
}

/// Trace metadata for an auxiliary aifarm flow (memory/history/optimizers). Context is
/// left default — these flows are attributed by flow/source/model, which drive analytics.
fn aux_llm_call_trace(flow: &str, source: &str) -> crate::trace::LlmCallTrace {
    crate::trace::LlmCallTrace {
        context: crate::trace::LlmCallContext::default(),
        tags: crate::trace::LlmCallTags {
            provider: PROVIDER_AIFARM.to_owned(),
            source: source.to_owned(),
            flow: flow.to_owned(),
            mode: "json".to_owned(),
            request_kind: "openai.chat.completions".to_owned(),
            iteration: 1,
            docs_chars: 0,
        },
    }
}

impl AifarmStructuredJsonGenerator<ReqwestAifarmTransport> {
    /// Build a reqwest-backed structured JSON generator.
    #[must_use]
    pub fn new(cfg: AifarmStructuredJsonConfig) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::new(cfg.client.clone());
        Self { cfg, client }
    }
}

impl<T> AifarmStructuredJsonGenerator<T>
where
    T: AifarmHttpTransport,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: AifarmStructuredJsonConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::with_transport(cfg.client.clone(), transport);
        Self { cfg, client }
    }

    #[must_use]
    pub fn with_prompt_store(mut self, prompt_store: Arc<openplotva_prompts::PromptStore>) -> Self {
        self.client = self.client.with_prompt_store(prompt_store);
        self
    }

    /// Generate one structured JSON response.
    pub async fn generate_json(
        &self,
        request: AifarmStructuredJsonRequest,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<String, AifarmStructuredJsonError> {
        let flow = request.name.trim().to_owned();
        let mut chat_request = self.request(request);
        chat_request.trace = Some(aux_llm_call_trace(&flow, "aifarm_structured"));
        let result = self
            .client
            .complete(chat_request, on_status)
            .await
            .map_err(|source| AifarmStructuredJsonError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(AifarmStructuredJsonError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        first_choice_structured_content(response)
            .map_err(|err| AifarmStructuredJsonError::Response(err.to_string()))
    }

    pub async fn optimize_image_prompt(
        &self,
        text: &str,
        options: openplotva_media::OptimizePromptOptions,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<openplotva_media::ImageOptimize, AifarmMediaOptimizerError> {
        let text = text.trim();
        if text.is_empty() {
            return Err(AifarmMediaOptimizerError::EmptyText);
        }
        let variant_count = openplotva_media::normalize_variant_count(options.variant_count);
        let render_options = openplotva_media::OptimizePromptOptions {
            variant_count,
            ..options
        };
        let prompt = match self.client.prompt_store() {
            Some(prompts) => {
                openplotva_media::render_image_optimizer_prompt_with(prompts, render_options)?
            }
            None => openplotva_media::render_image_optimizer_prompt(render_options)?,
        };
        let tool = openplotva_media::optimize_prompt_terminator_definition(render_options);
        let content = self
            .generate_json(
                AifarmStructuredJsonRequest {
                    name: "optimize_prompt".to_owned(),
                    messages: optimizer_messages(&prompt, text),
                    schema: tool.input_schema,
                    max_tokens: aifarm_optimizer_max_tokens(variant_count),
                    temperature: 0.3,
                    ..AifarmStructuredJsonRequest::default()
                },
                on_status,
            )
            .await?;
        let mut optimized =
            openplotva_media::decode_image_optimize_payload(&content, text, variant_count)
                .map_err(|source| AifarmMediaOptimizerError::Decode {
                    label: "AI Farm image optimizer",
                    source,
                })?;
        openplotva_media::truncate_outputs_to_chars(
            &mut optimized.outputs,
            render_options.targets.prompt_max_chars(),
        );
        Ok(optimized)
    }

    /// Optimize an edit request; `images` are data URLs of the pictures being edited,
    /// in the order the request numbers them.
    pub async fn optimize_image_edit_prompt(
        &self,
        text: &str,
        images: &[String],
        options: openplotva_media::OptimizePromptOptions,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<openplotva_media::ImageEditOptimize, AifarmMediaOptimizerError> {
        let text = text.trim();
        if text.is_empty() {
            return Err(AifarmMediaOptimizerError::EmptyText);
        }
        let variant_count = openplotva_media::normalize_variant_count(options.variant_count);
        let render_options = openplotva_media::OptimizePromptOptions {
            variant_count,
            ..options
        };
        let prompt = match self.client.prompt_store() {
            Some(prompts) => {
                openplotva_media::render_image_edit_optimizer_prompt_with(prompts, render_options)?
            }
            None => openplotva_media::render_image_edit_optimizer_prompt(render_options)?,
        };
        let tool = openplotva_media::optimize_edit_prompt_terminator_definition(render_options);
        let images: Vec<String> = images
            .iter()
            .map(|image| image.trim())
            .filter(|image| !image.is_empty())
            .take(openplotva_media::MAX_EDIT_REFERENCE_IMAGES)
            .map(str::to_owned)
            .collect();
        let user_text = openplotva_media::image_edit_optimizer_text(text, images.len());
        let content = self
            .generate_json(
                AifarmStructuredJsonRequest {
                    name: "optimize_edit_prompt".to_owned(),
                    messages: optimizer_messages(&prompt, &user_text),
                    schema: tool.input_schema,
                    max_tokens: aifarm_optimizer_max_tokens(variant_count),
                    temperature: 0.3,
                    images,
                    ..AifarmStructuredJsonRequest::default()
                },
                on_status,
            )
            .await?;
        let mut optimized =
            openplotva_media::decode_image_edit_optimize_payload(&content, text, variant_count)
                .map_err(|source| AifarmMediaOptimizerError::Decode {
                    label: "AI Farm edit optimizer",
                    source,
                })?;
        openplotva_media::truncate_outputs_to_chars(
            &mut optimized.outputs,
            render_options.targets.prompt_max_chars(),
        );
        Ok(optimized)
    }

    pub async fn optimize_song_prompt(
        &self,
        request: openplotva_media::acestep::SongPromptRequest,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<openplotva_media::acestep::SongPromptResult, AifarmMediaOptimizerError> {
        let (topic, language) = openplotva_media::acestep::normalize_song_prompt_input(&request)
            .map_err(|source| AifarmMediaOptimizerError::SongPrompt { source })?;
        let messages = match self.client.prompt_store() {
            Some(prompts) => openplotva_media::acestep::render_song_director_messages_with(
                prompts, &request, &topic, &language,
            )?,
            None => openplotva_media::acestep::render_song_director_messages(
                &request, &topic, &language,
            )?,
        }
        .into_iter()
        .map(|message| AifarmStructuredJsonMessage {
            role: message.role,
            content: message.content,
        })
        .collect();
        let tool = openplotva_media::acestep::song_director_terminator_definition();
        let content = self
            .generate_json(
                AifarmStructuredJsonRequest {
                    name: "song_director".to_owned(),
                    messages,
                    schema: tool.input_schema,
                    max_tokens: SONG_OPTIMIZER_MAX_TOKENS,
                    temperature: SONG_DIRECTOR_TEMPERATURE,
                    ..AifarmStructuredJsonRequest::default()
                },
                on_status,
            )
            .await?;
        let payload = serde_json::from_str(&content).map_err(|source| {
            AifarmMediaOptimizerError::SongPrompt {
                source: openplotva_media::acestep::AceStepError::Json(source),
            }
        })?;
        use openplotva_media::acestep::{self, song_editor};
        let invalid = |source| AifarmMediaOptimizerError::SongPrompt { source };
        let draft = acestep::normalize_song_prompt_payload_for_request(payload, &request)
            .map_err(invalid)?;
        let Some(messages) = song_editor::messages(self.client.prompt_store(), &request, &draft)?
        else {
            return Ok(draft);
        };
        let editor = song_editor::definition();
        let content = self
            .generate_json(
                AifarmStructuredJsonRequest {
                    name: editor.name.to_owned(),
                    messages: messages
                        .into_iter()
                        .map(|message| AifarmStructuredJsonMessage {
                            role: message.role,
                            content: message.content,
                        })
                        .collect(),
                    schema: editor.input_schema,
                    max_tokens: song_editor::MAX_OUTPUT_TOKENS,
                    temperature: song_editor::TEMPERATURE,
                    ..AifarmStructuredJsonRequest::default()
                },
                on_status,
            )
            .await?;
        let review = serde_json::from_str(&content)
            .map_err(|source| invalid(acestep::AceStepError::Json(source)))?;
        song_editor::apply(draft, &request, review).map_err(invalid)
    }

    /// Write the video model's prompt for a clip from the user's `request` and the dialog's
    /// `brief`: FastFrames for a silent clip, MiniMax-H3 for a video with sound.
    pub async fn optimize_video_prompt(
        &self,
        request: &str,
        brief: &str,
        target: openplotva_media::video::VideoPromptTarget,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<openplotva_media::video::VideoOptimize, AifarmMediaOptimizerError> {
        if request.trim().is_empty() && brief.trim().is_empty() {
            return Err(AifarmMediaOptimizerError::EmptyText);
        }
        let messages = match self.client.prompt_store() {
            Some(prompts) => openplotva_media::video::render_video_optimizer_messages_with(
                prompts, request, brief, &target,
            )?,
            None => {
                openplotva_media::video::render_video_optimizer_messages(request, brief, &target)?
            }
        }
        .into_iter()
        .map(|message| AifarmStructuredJsonMessage {
            role: message.role,
            content: message.content,
        })
        .collect();
        let mut generation = AifarmStructuredJsonRequest {
            name: openplotva_media::video::VIDEO_OPTIMIZER_TOOL_NAME.to_owned(),
            messages,
            schema: openplotva_media::video::video_optimizer_schema(&target),
            max_tokens: aifarm_optimizer_max_tokens(1),
            temperature: 0.3,
            ..Default::default()
        };
        let content = self.generate_json(generation.clone(), on_status).await?;
        match target.decode_prompt(&content) {
            Err(openplotva_media::video::VideoOptimizeError::MissingPicture(index)) => {
                // Correct the text before any video work. Each source keeps its original index.
                if let Value::String(description) =
                    &mut generation.schema["properties"]["prompt"]["description"]
                {
                    description.push_str(&format!(" The previous prompt omitted <Picture {index}>. Include it with all other references."));
                }
                let corrected = self.generate_json(generation, on_status).await?;
                Ok(target.decode_prompt(&corrected)?)
            }
            result => Ok(result?),
        }
    }

    fn request(&self, request: AifarmStructuredJsonRequest) -> ChatCompletionRequest {
        let name = default_string(&request.name, "structured_response");
        let model = default_string(&request.model, &self.cfg.model);
        let max_tokens = if request.max_tokens <= 0 {
            self.cfg.max_tokens
        } else {
            request.max_tokens
        };
        let (top_p, top_k) = worker_nucleus_for_model(&model);
        let mut messages: Vec<ChatMessage> = request
            .messages
            .into_iter()
            .map(|message| ChatMessage {
                role: message.role,
                content: message.content,
                content_parts: Vec::new(),
                ..ChatMessage::default()
            })
            .collect();
        if let Some(message) = messages
            .iter_mut()
            .rev()
            .find(|message| message.role.eq_ignore_ascii_case("user"))
        {
            message.content_parts = images_then_text_parts(&request.images, &message.content);
        }
        ChatCompletionRequest {
            model,
            messages,
            stream: false,
            response_format: Some(json!({
                "type": "json_schema",
                "json_schema": {
                    "name": name,
                    "schema": request.schema,
                },
            })),
            max_tokens,
            temperature: Some(request.temperature),
            top_p,
            top_k,
            include_reasoning: Some(false),
            chat_template_kwargs: Some(json!({ "enable_thinking": false })),
            extra_body: Some(json!({
                "chat_template_kwargs": { "enable_thinking": false },
            })),
            ..ChatCompletionRequest::default()
        }
    }
}

/// Gemma 4 publishes top_p 0.95 and top_k 64. The farm serves it with
/// `--generation-config vllm`, which ignores the model's own defaults, so unsent
/// values fall back to top_p 1.0 and no top_k, and structured workers sampled
/// from the whole tail.
fn worker_nucleus_for_model(model: &str) -> (Option<f64>, Option<f64>) {
    if model.to_ascii_lowercase().contains("gemma") {
        (Some(0.95), Some(64.0))
    } else {
        (None, None)
    }
}

/// Sampling the JSON workers (memory, history) use when neither the deployment
/// nor the route sets it.
struct WorkerSampling {
    temperature: f64,
    top_p: Option<f64>,
    top_k: Option<f64>,
    penalty: f64,
}

/// Qwen 3.6/3.8 publish temperature 0.7, top_p 0.8 and top_k 20 for
/// non-thinking use, and loop on long outputs at low temperature; penalties stay
/// off because the output repeats names and ids from the input. Other models
/// keep the previous 0.2 with light penalties, plus the Gemma nucleus.
fn worker_sampling_for_model(model: &str) -> WorkerSampling {
    if model.to_ascii_lowercase().contains("qwen") {
        WorkerSampling {
            temperature: 0.7,
            top_p: Some(0.8),
            top_k: Some(20.0),
            penalty: 0.0,
        }
    } else {
        let (top_p, top_k) = worker_nucleus_for_model(model);
        WorkerSampling {
            temperature: 0.2,
            top_p,
            top_k,
            penalty: 0.3,
        }
    }
}

#[must_use]
pub fn aifarm_optimizer_max_tokens(variant_count: usize) -> i32 {
    let normalized = openplotva_media::normalize_variant_count(variant_count);
    let budget = normalized.saturating_mul(2048);
    i32::try_from(budget.max(4096)).unwrap_or(i32::MAX)
}

/// Content parts showing `images` first and `text` after them; empty without images,
/// so the message keeps its plain string content.
fn images_then_text_parts(images: &[String], text: &str) -> Vec<ChatContentPart> {
    if images.is_empty() {
        return Vec::new();
    }
    let mut parts: Vec<ChatContentPart> = images
        .iter()
        .map(|url| ChatContentPart {
            part_type: "image_url".to_owned(),
            text: String::new(),
            image_url: Some(ChatImageUrlPart {
                url: url.clone(),
                detail: "auto".to_owned(),
            }),
            video_url: None,
            cache_control: None,
        })
        .collect();
    parts.push(ChatContentPart {
        part_type: "text".to_owned(),
        text: text.to_owned(),
        image_url: None,
        video_url: None,
        cache_control: None,
    });
    parts
}

fn optimizer_messages(system_prompt: &str, text: &str) -> Vec<AifarmStructuredJsonMessage> {
    vec![
        AifarmStructuredJsonMessage {
            role: "system".to_owned(),
            content: system_prompt.to_owned(),
        },
        AifarmStructuredJsonMessage {
            role: "user".to_owned(),
            content: text.to_owned(),
        },
    ]
}

impl<T> AifarmHistorySummaryGenerator<T>
where
    T: AifarmHttpTransport + Clone,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: AifarmHistorySummaryConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::with_transport(cfg.client.clone(), transport);
        Self { cfg, client }
    }

    /// Model this generator calls.
    #[must_use]
    pub fn model(&self) -> &str {
        self.cfg.model.trim()
    }

    /// One call of the two-stage summary: the stage picks the prompt, the schema
    /// and the output budget. Returns the model's JSON text.
    pub async fn complete_stage(
        &self,
        stage: HistoryStage,
        payload: &str,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<String, AifarmHistorySummaryError> {
        let system_prompt = openplotva_prompts::read(stage.prompt_name())?;
        let mut request = self.request(&system_prompt, payload);
        request.response_format = stage.sends_response_schema().then(|| {
            json!({
                "type": "json_schema",
                "json_schema": {
                    "name": stage.schema_name(),
                    "schema": stage.response_schema(),
                },
            })
        });
        request.max_tokens = stage.max_output_tokens();
        request.trace = Some(aux_llm_call_trace(
            "history_summary",
            "aifarm_history_summary",
        ));
        let result = self
            .client
            .complete(request, on_status)
            .await
            .map_err(|source| AifarmHistorySummaryError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(AifarmHistorySummaryError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        first_choice_structured_content(response)
            .map_err(|err| AifarmHistorySummaryError::Response(err.to_string()))
    }

    fn request(&self, system_prompt: &str, payload: &str) -> ChatCompletionRequest {
        let mut request = ChatCompletionRequest {
            model: self.cfg.model.trim().to_owned(),
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: system_prompt.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: payload.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
            ],
            stream: false,
            max_tokens: self.cfg.max_output_tokens,
            temperature: self.cfg.temperature,
            top_p: self.cfg.top_p,
            top_k: self.cfg.top_k,
            include_reasoning: self.cfg.include_reasoning,
            ..ChatCompletionRequest::default()
        };
        if let Some(enable_thinking) = self.cfg.enable_thinking {
            request.set_chat_template_kwargs(json!({ "enable_thinking": enable_thinking }));
        }
        request
    }
}

impl<T> AifarmMemoryExtractor<T>
where
    T: AifarmHttpTransport + Clone,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: AifarmMemoryExtractorConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::with_transport(cfg.client.clone(), transport);
        Self { cfg, client }
    }

    pub async fn extract(
        &self,
        input: &ExtractInput,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<ExtractOutput, AifarmMemoryExtractorError> {
        let system_prompt = openplotva_prompts::read("memory/extraction")?;
        let payload = input
            .to_prompt_payload()
            .map_err(AifarmMemoryExtractorError::Input)?;
        let mut request = self.request(&system_prompt, &payload);
        request.trace = Some(aux_llm_call_trace(
            "memory_extraction",
            "aifarm_memory_extractor",
        ));
        let result = self
            .client
            .complete(request, on_status)
            .await
            .map_err(|source| AifarmMemoryExtractorError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(AifarmMemoryExtractorError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        decode_memory_extraction_output(response, &payload)
    }

    fn request(&self, system_prompt: &str, payload: &str) -> ChatCompletionRequest {
        let mut request = ChatCompletionRequest {
            model: self.cfg.model.trim().to_owned(),
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: system_prompt.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: payload.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
            ],
            stream: false,
            response_format: Some(memory_extraction_response_format()),
            max_tokens: self.cfg.max_output_tokens,
            temperature: self.cfg.temperature,
            top_p: self.cfg.top_p,
            top_k: self.cfg.top_k,
            frequency_penalty: self.cfg.frequency_penalty,
            presence_penalty: self.cfg.presence_penalty,
            include_reasoning: self.cfg.include_reasoning,
            ..ChatCompletionRequest::default()
        };
        if let Some(enable_thinking) = self.cfg.enable_thinking {
            request.set_chat_template_kwargs(json!({ "enable_thinking": enable_thinking }));
        }
        request
    }

    /// Run the backlog subject merge-pass over one (scope, subject) group: the
    /// model folds over-extracted near-duplicates into survivors. Same transport,
    /// config and decode/salvage as extraction, a dedicated card-on-card prompt.
    pub async fn merge_subject(
        &self,
        input: &openplotva_memory::SubjectMergeInput,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<openplotva_memory::SubjectMergePlan, AifarmMemoryExtractorError> {
        let system_prompt = openplotva_prompts::read("memory/subject_merge")?;
        let payload = input.to_prompt_payload();
        let mut request = self.subject_merge_request(&system_prompt, &payload);
        request.trace = Some(aux_llm_call_trace(
            "memory_subject_merge",
            "aifarm_memory_extractor",
        ));
        let result = self
            .client
            .complete(request, on_status)
            .await
            .map_err(|source| AifarmMemoryExtractorError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(AifarmMemoryExtractorError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        let content = first_choice_structured_content(response)
            .map_err(|err| AifarmMemoryExtractorError::Response(err.to_string()))?;
        Ok(openplotva_memory::decode_subject_merge_plan(&content)?)
    }

    /// Second phase of two-phase extraction: decide, per extracted candidate,
    /// how it relates to the existing cards on its shortlist.
    pub async fn resolve_candidates(
        &self,
        input: &ResolutionInput,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<ResolutionPlan, AifarmMemoryExtractorError> {
        let system_prompt = openplotva_prompts::read("memory/resolution")?;
        let payload = input.to_prompt_payload();
        let mut request = self.subject_merge_request(&system_prompt, &payload);
        request.response_format = Some(candidate_resolution_response_format());
        request.trace = Some(aux_llm_call_trace(
            "memory_resolution",
            "aifarm_memory_extractor",
        ));
        let result = self
            .client
            .complete(request, on_status)
            .await
            .map_err(|source| AifarmMemoryExtractorError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(AifarmMemoryExtractorError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        let content = first_choice_structured_content(response)
            .map_err(|err| AifarmMemoryExtractorError::Response(err.to_string()))?;
        Ok(openplotva_memory::decode_resolution_plan(&content)?)
    }

    fn subject_merge_request(&self, system_prompt: &str, payload: &str) -> ChatCompletionRequest {
        let mut request = ChatCompletionRequest {
            model: self.cfg.model.trim().to_owned(),
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: system_prompt.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: payload.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
            ],
            stream: false,
            response_format: Some(subject_merge_response_format()),
            max_tokens: self.cfg.max_output_tokens,
            temperature: self.cfg.temperature,
            top_p: self.cfg.top_p,
            top_k: self.cfg.top_k,
            // Merged text reuses the cards' own words, which penalties push away from.
            frequency_penalty: Some(0.0),
            presence_penalty: Some(0.0),
            include_reasoning: self.cfg.include_reasoning,
            ..ChatCompletionRequest::default()
        };
        if let Some(enable_thinking) = self.cfg.enable_thinking {
            request.set_chat_template_kwargs(json!({ "enable_thinking": enable_thinking }));
        }
        request
    }
}

impl<T> MemoryExtractor for AifarmMemoryExtractor<T>
where
    T: AifarmHttpTransport + Clone,
{
    type Error = AifarmMemoryExtractorError;

    fn extract<'a>(&'a self, input: &'a ExtractInput) -> MemoryExtractorFuture<'a, Self::Error> {
        Box::pin(async move {
            let mut on_status = |_status: StatusUpdate| {};
            AifarmMemoryExtractor::extract(self, input, &mut on_status).await
        })
    }

    fn resolve<'a>(&'a self, input: &'a ResolutionInput) -> MemoryResolverFuture<'a, Self::Error> {
        Box::pin(async move {
            let mut on_status = |_status: StatusUpdate| {};
            AifarmMemoryExtractor::resolve_candidates(self, input, &mut on_status)
                .await
                .map(Some)
        })
    }
}

impl<T> openplotva_memory::SubjectMerger for AifarmMemoryExtractor<T>
where
    T: AifarmHttpTransport + Clone,
{
    type Error = AifarmMemoryExtractorError;

    fn merge_subject<'a>(
        &'a self,
        input: &'a openplotva_memory::SubjectMergeInput,
    ) -> openplotva_memory::SubjectMergerFuture<'a, Self::Error> {
        Box::pin(async move {
            let mut on_status = |_status: StatusUpdate| {};
            AifarmMemoryExtractor::merge_subject(self, input, &mut on_status).await
        })
    }
}

impl GenkitOpenAiCompatibleMemoryExtractor<ReqwestAifarmTransport> {
    /// Build a reqwest-backed GenKit OpenAI-compatible memory extractor.
    #[must_use]
    pub fn new(cfg: GenkitOpenAiCompatibleMemoryExtractorConfig) -> Self {
        let cfg = cfg.with_defaults();
        let client = reqwest::Client::builder()
            .timeout(cfg.request_timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self::with_transport(cfg, ReqwestAifarmTransport::new(client))
    }
}

impl<T> GenkitOpenAiCompatibleMemoryExtractor<T>
where
    T: AifarmHttpTransport,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: GenkitOpenAiCompatibleMemoryExtractorConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: cfg.direct_url.clone(),
                api_key: cfg.api_key.clone(),
                request_timeout: cfg.request_timeout,
                default_model: cfg.model.clone(),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        Self { cfg, client }
    }

    pub fn request_for_input(
        &self,
        input: &ExtractInput,
    ) -> Result<ChatCompletionRequest, GenkitOpenAiCompatibleMemoryExtractorError> {
        let system_prompt = openplotva_prompts::read("memory/extraction")?;
        let payload = input
            .to_prompt_payload()
            .map_err(GenkitOpenAiCompatibleMemoryExtractorError::Input)?;
        Ok(ChatCompletionRequest {
            model: self.cfg.model.trim().to_owned(),
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: system_prompt,
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: payload,
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
            ],
            stream: false,
            max_tokens: self.cfg.max_output_tokens,
            temperature: Some(self.cfg.temperature),
            top_p: Some(self.cfg.top_p),
            ..ChatCompletionRequest::default()
        })
    }

    pub async fn extract(
        &self,
        input: &ExtractInput,
    ) -> Result<ExtractOutput, GenkitOpenAiCompatibleMemoryExtractorError> {
        let request = self.request_for_input(input)?;
        let payload = request
            .messages
            .get(1)
            .map(|message| message.content.clone())
            .unwrap_or_default();
        let result = self
            .client
            .complete(request, &mut |_| {})
            .await
            .map_err(|source| GenkitOpenAiCompatibleMemoryExtractorError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(GenkitOpenAiCompatibleMemoryExtractorError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        let content = first_choice_content(response).map_err(|error| {
            GenkitOpenAiCompatibleMemoryExtractorError::Response(error.to_string())
        })?;
        let mut out = decode_extraction_json(&content)?;
        if out.input_tokens == 0 {
            out.input_tokens = response
                .get("usage")
                .and_then(|usage| usage.get("prompt_tokens"))
                .and_then(Value::as_i64)
                .and_then(|value| i32::try_from(value).ok())
                .unwrap_or_default();
        }
        if out.output_tokens == 0 {
            out.output_tokens = response
                .get("usage")
                .and_then(|usage| usage.get("completion_tokens"))
                .and_then(Value::as_i64)
                .and_then(|value| i32::try_from(value).ok())
                .unwrap_or_default();
        }
        if out.input_tokens == 0 {
            out.input_tokens = estimate_memory_tokens(&payload);
        }
        if out.output_tokens == 0 {
            out.output_tokens = estimate_memory_tokens(&content);
        }
        Ok(out)
    }
}

impl<T> MemoryExtractor for GenkitOpenAiCompatibleMemoryExtractor<T>
where
    T: AifarmHttpTransport + Send + Sync,
{
    type Error = GenkitOpenAiCompatibleMemoryExtractorError;

    fn extract<'a>(&'a self, input: &'a ExtractInput) -> MemoryExtractorFuture<'a, Self::Error> {
        Box::pin(async move { GenkitOpenAiCompatibleMemoryExtractor::extract(self, input).await })
    }
}

impl GenkitOpenAiCompatibleHistorySummaryGenerator<ReqwestAifarmTransport> {
    /// Build a reqwest-backed GenKit OpenAI-compatible history-summary generator.
    #[must_use]
    pub fn new(cfg: GenkitOpenAiCompatibleHistorySummaryConfig) -> Self {
        let cfg = cfg.with_defaults();
        let client = reqwest::Client::builder()
            .timeout(cfg.request_timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self::with_transport(cfg, ReqwestAifarmTransport::new(client))
    }
}

impl<T> GenkitOpenAiCompatibleHistorySummaryGenerator<T>
where
    T: AifarmHttpTransport,
{
    /// Build with custom transport.
    #[must_use]
    pub fn with_transport(cfg: GenkitOpenAiCompatibleHistorySummaryConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: cfg.direct_url.clone(),
                api_key: cfg.api_key.clone(),
                request_timeout: cfg.request_timeout,
                default_model: cfg.model.clone(),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        Self { cfg, client }
    }

    /// Model this generator calls.
    #[must_use]
    pub fn model(&self) -> &str {
        self.cfg.model.trim()
    }

    pub fn request_for_stage(
        &self,
        stage: HistoryStage,
        payload: &str,
    ) -> Result<ChatCompletionRequest, GenkitOpenAiCompatibleHistorySummaryError> {
        let system_prompt = openplotva_prompts::read(stage.prompt_name())?;
        Ok(ChatCompletionRequest {
            model: self.cfg.model.trim().to_owned(),
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: system_prompt,
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: payload.to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                },
            ],
            stream: false,
            max_tokens: stage.max_output_tokens(),
            temperature: Some(self.cfg.temperature),
            top_p: Some(self.cfg.top_p),
            ..ChatCompletionRequest::default()
        })
    }

    /// One call of the two-stage summary. Returns the model's JSON text.
    pub async fn complete_stage(
        &self,
        stage: HistoryStage,
        payload: &str,
    ) -> Result<String, GenkitOpenAiCompatibleHistorySummaryError> {
        let request = self.request_for_stage(stage, payload)?;
        let result = self
            .client
            .complete(request, &mut |_| {})
            .await
            .map_err(|source| GenkitOpenAiCompatibleHistorySummaryError::Completion { source })?;
        let Some(response) = result.response.as_ref() else {
            return Err(GenkitOpenAiCompatibleHistorySummaryError::Response(
                "chat completion returned no response".to_owned(),
            ));
        };
        first_choice_content(response)
            .map_err(|error| GenkitOpenAiCompatibleHistorySummaryError::Response(error.to_string()))
    }
}

impl AifarmDialogProvider<ReqwestAifarmTransport> {
    /// Build a reqwest-backed AIFarm dialog provider.
    #[must_use]
    pub fn new(cfg: AifarmDialogConfig) -> Self {
        let cfg = cfg.with_defaults();
        let provider_name = cfg.provider();
        let client =
            AifarmHttpClient::with_transport(cfg.client.clone(), ReqwestAifarmTransport::default());
        Self {
            cfg,
            client,
            provider_name,
        }
    }
}

impl<T> AifarmDialogProvider<T>
where
    T: AifarmHttpTransport + Clone,
{
    /// Build with a custom transport.
    #[must_use]
    pub fn with_transport(cfg: AifarmDialogConfig, transport: T) -> Self {
        let cfg = cfg.with_defaults();
        let provider_name = cfg.provider();
        let client = AifarmHttpClient::with_transport(cfg.client.clone(), transport);
        Self {
            cfg,
            client,
            provider_name,
        }
    }

    #[must_use]
    pub fn with_prompt_store(mut self, prompt_store: Arc<openplotva_prompts::PromptStore>) -> Self {
        self.client = self.client.with_prompt_store(prompt_store);
        self
    }

    /// Stable provider name.
    #[must_use]
    pub fn provider(&self) -> &str {
        &self.provider_name
    }

    /// Run one HTTP-backed dialog request and return a provider-neutral output.
    /// Run one single-shot chat step: no tool execution, no iteration — the
    /// dialog session engine owns the loop and calls this once per iteration.
    pub async fn run_chat_step_with_status(
        &self,
        request: ChatStepRequest,
        on_status: &mut (dyn FnMut(StatusUpdate) + Send),
    ) -> Result<ChatStepOutput, CompletionError> {
        let history = build_session_history_with_limit(&request.input, self.cfg.max_history);
        let iteration = request.iteration.max(1);
        let mut completion_request = self
            .step_request_with_history(
                &request.input,
                &history,
                &request.transcript,
                &request.tools,
                iteration,
            )
            .map_err(|error| Box::new(error) as CompletionError)?;
        let forced_tool = request
            .required_tool
            .as_deref()
            .filter(|_| {
                !request.input.disable_tools && matches!(request.tools, ToolsMode::Native(_))
            })
            .and_then(|name| {
                completion_request
                    .tools
                    .iter()
                    .find(|tool| tool["function"]["name"].as_str() == Some(name))
                    .map(|tool| {
                        (
                            name.to_owned(),
                            tool["function"]["parameters"]["properties"].clone(),
                        )
                    })
            });
        if let Some((name, _)) = &forced_tool {
            completion_request.tool_choice =
                Some(json!({"type":"function", "function":{"name":name}}));
        }
        let model = completion_request.model.clone();
        let guard = reply_leak_guard(&completion_request.messages, &request.input);
        let generation_offered = completion_request.tools.iter().any(|tool| {
            tool["function"]["name"]
                .as_str()
                .is_some_and(|name| GENERATION_TOOL_NAMES.contains(&name))
        });
        let traced = self
            .client
            .complete_traced(completion_request, on_status)
            .await;
        let trace = traced.artifact.unwrap_or_else(|| DialogTraceArtifacts {
            provider: self.provider().to_owned(),
            source: self.provider().to_owned(),
            flow: "dialog".to_owned(),
            mode: "tools".to_owned(),
            request_kind: "openai.chat.completions".to_owned(),
            iteration: i32::try_from(iteration).unwrap_or(i32::MAX),
            model: model.clone(),
            ..DialogTraceArtifacts::default()
        });
        let result = match traced.result {
            Ok(result) => result,
            Err(error) => {
                return Err(aifarm_step_error_with_trace(error, trace));
            }
        };
        let Some(response) = result.response.as_ref() else {
            let error = Box::new(AifarmDialogError::Response(
                "chat completion response is nil".to_owned(),
            )) as CompletionError;
            return Err(aifarm_step_error_with_trace(error, trace));
        };

        // FinalOnly keeps the tool-aware prompt for cache stability but the
        // engine executes nothing on that pass: parse tool calls only when a
        // tools array was actually offered, so stray tool markup on the
        // forced-final step degrades to sanitized text instead of an empty
        // answer.
        let tools_offered =
            !request.input.disable_tools && matches!(request.tools, ToolsMode::Native(_));
        if !tools_offered {
            let strip_markup = !matches!(request.tools, ToolsMode::Disabled);
            let text = match extract_final_answer_for_provider(response, self.provider(), &guard) {
                Ok(text) => text,
                Err(error) => return Err(aifarm_step_error_with_trace(error, trace)),
            };
            let text = if strip_markup {
                sanitize_tool_text(&text)
            } else {
                text
            };
            let text = match review_reply_shape(
                &request.input,
                &history,
                &request.transcript,
                text,
                false,
            ) {
                Ok(text) => text,
                Err(error) => {
                    let error = model_output_rejected(self.provider(), &error);
                    return Err(aifarm_step_error_with_trace(error, trace));
                }
            };
            return Ok(ChatStepOutput {
                provider: self.provider().to_owned(),
                model,
                text,
                tool_calls: Vec::new(),
                trace: Some(trace),
            });
        }

        let mut selection = first_choice_tool_steps(response, request.input.textual_tool_calls);
        if request.input.textual_tool_calls
            && matches!(selection, Ok(ToolStepSelection::None(_)))
            && let Some((name, parameters)) = &forced_tool
            && let Some((step, text)) = forced_tool_markup_step(response, name, parameters)
        {
            selection = Ok(ToolStepSelection::Steps {
                steps: vec![step],
                text,
            });
        }
        match selection {
            Ok(ToolStepSelection::None(decision)) => {
                self.record_step_parser_decision(&model, iteration, &decision);
                let text =
                    match extract_final_answer_for_provider(response, self.provider(), &guard) {
                        Ok(text) => text,
                        Err(error) => return Err(aifarm_step_error_with_trace(error, trace)),
                    };
                let text = match review_reply_shape(
                    &request.input,
                    &history,
                    &request.transcript,
                    text,
                    generation_offered,
                ) {
                    Ok(text) => text,
                    Err(error) => {
                        let error = model_output_rejected(self.provider(), &error);
                        return Err(aifarm_step_error_with_trace(error, trace));
                    }
                };
                Ok(ChatStepOutput {
                    provider: self.provider().to_owned(),
                    model,
                    text,
                    tool_calls: Vec::new(),
                    trace: Some(trace),
                })
            }
            Ok(ToolStepSelection::Steps {
                mut steps,
                mut text,
            }) => {
                if let Some(error) = sanitize_tool_step_text(&guard, &mut text, &mut steps) {
                    return Err(aifarm_step_error_with_trace(error, trace));
                }
                let reaction_only = steps
                    .iter()
                    .all(|pending| pending.step.step == STEP_REACT_TO_MESSAGE);
                if reaction_only {
                    if text.trim().is_empty() {
                        text = reply_beside_native_reaction(response, &guard);
                    }
                    if !text.trim().is_empty() {
                        text = match review_reply_shape(
                            &request.input,
                            &history,
                            &request.transcript,
                            text,
                            generation_offered,
                        ) {
                            Ok(text) => text,
                            Err(error) => {
                                let error = model_output_rejected(self.provider(), &error);
                                return Err(aifarm_step_error_with_trace(error, trace));
                            }
                        };
                    }
                }
                let mut tool_calls = Vec::with_capacity(steps.len());
                let mut used_ids = steps
                    .iter()
                    .filter_map(|pending| pending.native_ref.as_deref())
                    .filter(|value| !value.trim().is_empty())
                    .map(ToOwned::to_owned)
                    .collect::<std::collections::BTreeSet<_>>();
                for (index, pending) in steps.into_iter().enumerate() {
                    let PendingToolStep {
                        step,
                        decision,
                        native_ref,
                    } = pending;
                    self.record_step_parser_decision(&model, iteration, &decision);
                    let salvaged = native_ref.is_none();
                    let id = native_ref
                        .filter(|value| !value.trim().is_empty())
                        .unwrap_or_else(|| {
                            let mut suffix = index;
                            loop {
                                let candidate = format!("call-{iteration}-{suffix}");
                                if used_ids.insert(candidate.clone()) {
                                    break candidate;
                                }
                                suffix += 1;
                            }
                        });
                    tool_calls.push(ChatStepToolCall { id, step, salvaged });
                }
                // Text beside a lone reaction is the reply; beside any other call it
                // is a draft, never a chat delivery.
                Ok(ChatStepOutput {
                    provider: self.provider().to_owned(),
                    model,
                    text,
                    tool_calls,
                    trace: Some(trace),
                })
            }
            Err(error) => Err(aifarm_step_error_with_trace(error, trace)),
        }
    }

    fn step_request_with_history(
        &self,
        input: &DialogInput,
        history: &[HistoryMessage],
        transcript: &[SessionMessage],
        tools: &ToolsMode,
        iteration: usize,
    ) -> Result<ChatCompletionRequest, AifarmDialogError> {
        let model = self.cfg.model_for_input(input);
        // The tool-aware system prompt stays constant across the whole session
        // (including forced-final passes) so the prompt-cache prefix survives;
        // only the request-level tools array varies.
        let mode = if input.disable_tools || matches!(tools, ToolsMode::Disabled) {
            ToolPromptMode::None
        } else {
            ToolPromptMode::Native
        };
        // The transcript wire form follows the actual tools offer: native
        // roles only when the request carries a tools array (FinalOnly keeps
        // the tool-aware prompt but renders tool activity as text blocks).
        let native = matches!(tools, ToolsMode::Native(_));
        let mut messages =
            build_initial_messages(input, history, mode, self.client.prompt_store())?;
        messages.extend(transcript_chat_messages(transcript, native));
        let mut request = ChatCompletionRequest {
            model,
            messages,
            dialog_context: Some(DialogContextShape {
                history_messages: history.len(),
                history_text_chars: history
                    .iter()
                    .map(|message| message.text.chars().count())
                    .sum(),
                current_text_chars: input.message.text.chars().count(),
                reference_blocks: input.reference_context.len(),
                reference_text_chars: input
                    .reference_context
                    .iter()
                    .map(|text| text.chars().count())
                    .sum(),
                shield_text_chars: input.shield_context.chars().count(),
                transcript_messages: transcript.len(),
            }),
            stream: false,
            max_tokens: self.cfg.max_tokens_for_input(input),
            temperature: self.cfg.temperature,
            top_p: self.cfg.top_p,
            repeat_penalty: self.cfg.repeat_penalty,
            frequency_penalty: self.cfg.frequency_penalty,
            presence_penalty: self.cfg.presence_penalty,
            dry_multiplier: self.cfg.dry_multiplier,
            dry_base: self.cfg.dry_base,
            dry_allowed_length: self.cfg.dry_allowed_length,
            include_reasoning: self.cfg.include_reasoning,
            ..ChatCompletionRequest::default()
        };
        apply_dialog_sampling(&mut request, &input.sampling);
        if let ToolsMode::Native(tool_values) = tools
            && !tool_values.is_empty()
        {
            request.tools = tool_values.clone();
            request.tool_choice = Some(Value::String("auto".to_owned()));
            request.parallel_tool_calls = Some(false);
        }
        if let Some(enable_thinking) = input.enable_thinking.or(self.cfg.enable_thinking) {
            request.set_chat_template_kwargs(json!({ "enable_thinking": enable_thinking }));
        }
        request.bad_words = input.bad_words.clone();
        request.textual_tool_calls = input.textual_tool_calls;
        let docs_chars = input
            .reference_context
            .iter()
            .map(String::len)
            .sum::<usize>()
            .min(i32::MAX as usize) as i32;
        let provider = self.provider().to_owned();
        request.trace = Some(crate::trace::LlmCallTrace {
            context: crate::trace::LlmCallContext {
                chat_id: input.context.chat_id,
                thread_id: input.context.thread_id,
                chat_title: input.context.chat_title.clone(),
                user_id: input.user.id,
                full_name: input.user.full_name.clone(),
                message_id: input.message.id,
            },
            tags: crate::trace::LlmCallTags {
                provider: provider.clone(),
                source: provider,
                flow: "dialog".to_owned(),
                mode: "session".to_owned(),
                request_kind: "openai.chat.completions".to_owned(),
                iteration,
                docs_chars,
            },
        });
        Ok(request)
    }

    fn record_step_parser_decision(
        &self,
        model: &str,
        iteration: usize,
        decision: &ToolParseDecision,
    ) {
        if decision.outcome.trim().is_empty() {
            return;
        }
        tool_telemetry::record(tool_telemetry::ToolTelemetryEvent {
            provider: self.provider().to_owned(),
            model: model.trim().to_owned(),
            tool: decision.tool.trim().to_owned(),
            form: decision.form.trim().to_owned(),
            outcome: decision.outcome.trim().to_owned(),
            reason: decision.reason.trim().to_owned(),
            iteration: i32::try_from(iteration).unwrap_or(i32::MAX),
            ..tool_telemetry::ToolTelemetryEvent::default()
        });
    }
}

impl<T> crate::ChatProvider for AifarmDialogProvider<T>
where
    T: AifarmHttpTransport + Clone + Send + Sync,
{
    fn provider_name(&self) -> &str {
        self.provider()
    }

    fn as_chat_step(&self) -> Option<&dyn crate::ChatStepProvider> {
        Some(self)
    }
}

impl<T> crate::ChatStepProvider for AifarmDialogProvider<T>
where
    T: AifarmHttpTransport + Clone + Send + Sync,
{
    fn provider_name(&self) -> &str {
        self.provider()
    }

    fn supports_native_tools(&self) -> bool {
        true
    }

    fn run_chat_step<'a>(&'a self, request: ChatStepRequest) -> crate::ChatStepFuture<'a> {
        Box::pin(async move {
            let mut ignore_status = |_| {};
            self.run_chat_step_with_status(request, &mut ignore_status)
                .await
        })
    }
}

/// Static routing tags for a low-level aifarm call trace.
#[derive(Clone, Copy)]
pub(crate) struct TraceTags<'a> {
    pub provider: &'a str,
    pub source: &'a str,
    pub flow: &'a str,
    pub mode: &'a str,
    pub request_kind: &'a str,
    pub iteration: usize,
}

/// Build a trace artifact for any aifarm completion (dialog or auxiliary). `docs_chars`
/// is passed explicitly (0 for non-dialog flows).
#[cfg(test)]
pub(crate) fn aifarm_call_trace_artifacts(
    request: &ChatCompletionRequest,
    result: &CompletionResult,
    docs_chars: i32,
    tags: TraceTags<'_>,
) -> DialogTraceArtifacts {
    let mut artifact = aifarm_request_trace_artifacts(request, docs_chars, tags);
    apply_aifarm_trace_result(&mut artifact, result);
    artifact
}

fn aifarm_request_trace_artifacts(
    request: &ChatCompletionRequest,
    docs_chars: i32,
    tags: TraceTags<'_>,
) -> DialogTraceArtifacts {
    let artifact = DialogTraceArtifacts {
        provider: tags.provider.trim().to_owned(),
        request_kind: tags.request_kind.to_owned(),
        source: tags.source.trim().to_owned(),
        mode: tags.mode.to_owned(),
        flow: tags.flow.to_owned(),
        iteration: i32::try_from(tags.iteration).unwrap_or(i32::MAX),
        model: request.model.trim().to_owned(),
        inference_params: aifarm_trace_inference_params(request),
        prompt_chars: crate::trace::serialized_size(&request.messages),
        prompt_messages: i32::try_from(request.messages.len()).unwrap_or(i32::MAX),
        docs_chars,
        ..DialogTraceArtifacts::default()
    };
    crate::trace::RedactedTraceArtifact::from_request(
        &RedactedChatCompletionRequest(request),
        artifact,
    )
    .into_inner()
}

fn pending_aifarm_trace(request: &ChatCompletionRequest) -> Option<PendingAifarmTrace> {
    let trace = request.trace.as_ref()?;
    let artifact = aifarm_request_trace_artifacts(
        request,
        trace.tags.docs_chars,
        TraceTags {
            provider: &trace.tags.provider,
            source: &trace.tags.source,
            flow: &trace.tags.flow,
            mode: &trace.tags.mode,
            request_kind: &trace.tags.request_kind,
            iteration: trace.tags.iteration,
        },
    );
    Some(PendingAifarmTrace {
        context: trace.context.clone(),
        artifact,
        tools_offered: !request.tools.is_empty(),
        textual_tool_calls: request.textual_tool_calls,
    })
}

fn apply_aifarm_trace_result(artifact: &mut DialogTraceArtifacts, result: &CompletionResult) {
    artifact.raw_response = aifarm_trace_raw_response(result);
    artifact.transport = aifarm_trace_transport(result);
    artifact.usage = result.response.as_ref().and_then(aifarm_trace_usage);
    artifact.timings = result.response.as_ref().and_then(aifarm_trace_timings);
}

#[cfg(test)]
mod call_trace_artifact_tests {
    use super::{
        ChatCompletionRequest, ChatContentPart, ChatImageUrlPart, ChatMessage, ChatVideoUrlPart,
        CompletionResult, RedactedChatCompletionRequest, TraceTags, aifarm_call_trace_artifacts,
        aifarm_request_trace_artifacts, aux_llm_call_trace, request_with_default_model,
    };

    #[test]
    fn aux_llm_call_trace_tags_match_go_for_memory() {
        let trace = aux_llm_call_trace("memory_extraction", "aifarm_memory_extractor");
        assert_eq!(trace.tags.flow, "memory_extraction");
        assert_eq!(trace.tags.source, "aifarm_memory_extractor");
        assert_eq!(trace.tags.provider, super::PROVIDER_AIFARM);
        assert_eq!(trace.tags.request_kind, "openai.chat.completions");
    }

    #[test]
    fn aifarm_call_trace_artifacts_tags_flow_and_model() {
        let request = ChatCompletionRequest {
            model: "vram.cloud/qwen3.6-27b".to_owned(),
            ..ChatCompletionRequest::default()
        };
        let result = CompletionResult::default();
        let artifact = aifarm_call_trace_artifacts(
            &request,
            &result,
            0,
            TraceTags {
                provider: "aifarm",
                source: "aifarm_memory_extractor",
                flow: "memory_extraction",
                mode: "json",
                request_kind: "openai.chat.completions",
                iteration: 1,
            },
        );
        assert_eq!(artifact.flow, "memory_extraction");
        assert_eq!(artifact.source, "aifarm_memory_extractor");
        assert_eq!(artifact.model, "vram.cloud/qwen3.6-27b");
        assert_eq!(artifact.request_kind, "openai.chat.completions");
        assert_eq!(artifact.provider, "aifarm");
        assert_eq!(
            artifact.raw_request,
            serde_json::to_value(&request).ok(),
            "redacted view must preserve the wire JSON shape without inline media"
        );
    }

    #[test]
    fn aifarm_call_trace_artifacts_redact_inline_media_but_keep_remote_urls() {
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content_parts: vec![
                    ChatContentPart {
                        part_type: "image_url".to_owned(),
                        text: String::new(),
                        image_url: Some(ChatImageUrlPart {
                            url: "data:image/png;base64,user-image-secret".to_owned(),
                            detail: "auto".to_owned(),
                        }),
                        video_url: None,
                        cache_control: None,
                    },
                    ChatContentPart {
                        part_type: "video_url".to_owned(),
                        text: String::new(),
                        image_url: None,
                        video_url: Some(ChatVideoUrlPart {
                            url: "data:video/mp4;base64,user-video-secret".to_owned(),
                        }),
                        cache_control: None,
                    },
                    ChatContentPart {
                        part_type: "image_url".to_owned(),
                        text: String::new(),
                        image_url: Some(ChatImageUrlPart {
                            url: "https://cdn.example/image.png".to_owned(),
                            detail: "auto".to_owned(),
                        }),
                        video_url: None,
                        cache_control: None,
                    },
                ],
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };

        let result = CompletionResult {
            raw_body: serde_json::json!({
                "echo": "data:image/png;base64,response-secret",
                "inlineData": {"data": "response-inline-secret", "mimeType": "image/png"}
            })
            .to_string(),
            ..CompletionResult::default()
        };
        let artifact = aifarm_call_trace_artifacts(
            &request,
            &result,
            0,
            TraceTags {
                provider: "aifarm",
                source: "aifarm",
                flow: "dialog",
                mode: "tools",
                request_kind: "openai.chat.completions",
                iteration: 1,
            },
        );
        let raw = artifact.raw_request.expect("raw request");
        let encoded = raw.to_string();

        assert!(!encoded.contains("user-image-secret"));
        assert!(!encoded.contains("user-video-secret"));
        assert_eq!(
            raw["messages"][0]["content"][0]["image_url"]["url"],
            "data:<redacted-image>"
        );
        assert_eq!(
            raw["messages"][0]["content"][1]["video_url"]["url"],
            "data:<redacted-video>"
        );
        assert_eq!(
            raw["messages"][0]["content"][2]["image_url"]["url"],
            "https://cdn.example/image.png"
        );
        let response = artifact.raw_response.expect("raw response");
        assert_eq!(response["echo"], "data:<redacted-media>");
        assert_eq!(response["inlineData"]["data"], "<redacted-inline-data>");
        assert!(!response.to_string().contains("response-secret"));
        assert!(!response.to_string().contains("response-inline-secret"));
    }

    fn large_multimodal_request() -> ChatCompletionRequest {
        ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content_parts: vec![
                    ChatContentPart {
                        part_type: "image_url".to_owned(),
                        text: String::new(),
                        image_url: Some(ChatImageUrlPart {
                            url: format!("data:image/png;base64,{}", "A".repeat(16 * 1024 * 1024)),
                            detail: "auto".to_owned(),
                        }),
                        video_url: None,
                        cache_control: None,
                    },
                    ChatContentPart {
                        part_type: "video_url".to_owned(),
                        text: String::new(),
                        image_url: None,
                        video_url: Some(ChatVideoUrlPart {
                            url: format!("data:video/mp4;base64,{}", "V".repeat(16 * 1024 * 1024)),
                        }),
                        cache_control: None,
                    },
                ],
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        }
    }

    #[test]
    #[ignore = "manual peak-RSS baseline for plan 017"]
    fn benchmark_legacy_multimodal_trace_clones() {
        let request = large_multimodal_request();
        let started = std::time::Instant::now();
        let defaulted = request_with_default_model(&request, "benchmark-model");
        let routed = defaulted.clone();
        let mut high_level_trace_request = defaulted.clone();
        let image_url = high_level_trace_request.messages[0].content_parts[0]
            .image_url
            .as_mut()
            .expect("image url");
        image_url.url = "data:<redacted-image>".to_owned();
        let video_url = high_level_trace_request.messages[0].content_parts[1]
            .video_url
            .as_mut()
            .expect("video url");
        video_url.url = "data:<redacted-video>".to_owned();
        let high_level_trace = serde_json::to_value(&high_level_trace_request).expect("high trace");
        let low_level_trace = serde_json::to_value(&defaulted).expect("low trace");
        let wire = serde_json::to_vec(&routed).expect("wire");
        let elapsed = started.elapsed();
        eprintln!(
            "legacy elapsed_ns={} wire_bytes={} low_trace_bytes={}",
            elapsed.as_nanos(),
            wire.len(),
            low_level_trace.to_string().len()
        );
        std::hint::black_box((
            request,
            defaulted,
            routed,
            high_level_trace_request,
            high_level_trace,
            low_level_trace,
            wire,
        ));
    }

    #[test]
    #[ignore = "manual peak-RSS benchmark for plan 017"]
    fn benchmark_borrowed_redacted_multimodal_trace() {
        let mut request = large_multimodal_request();
        request.model = "benchmark-model".to_owned();
        let started = std::time::Instant::now();
        let artifact = aifarm_request_trace_artifacts(
            &request,
            0,
            TraceTags {
                provider: "aifarm",
                source: "aifarm",
                flow: "dialog",
                mode: "tools",
                request_kind: "openai.chat.completions",
                iteration: 1,
            },
        );
        let wire = serde_json::to_vec(&request).expect("wire");
        let elapsed = started.elapsed();
        let raw = artifact.raw_request.as_ref().expect("raw request");
        eprintln!(
            "borrowed elapsed_ns={} wire_bytes={} raw_trace_bytes={}",
            elapsed.as_nanos(),
            wire.len(),
            raw.to_string().len()
        );
        assert_eq!(
            serde_json::to_value(RedactedChatCompletionRequest(&request)).ok(),
            artifact.raw_request
        );
        std::hint::black_box((request, artifact, wire));
    }
}

fn aifarm_step_error_with_trace(
    error: CompletionError,
    mut trace: DialogTraceArtifacts,
) -> CompletionError {
    if trace.error.trim().is_empty() {
        trace.error = error.to_string();
    }
    Box::new(DialogTraceError::new(error, vec![trace]))
}

/// OpenAI wire form of a tool call's `arguments`: a JSON-encoded string.
fn session_tool_call_arguments_wire(arguments: &Value) -> String {
    match arguments {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Map the in-session transcript onto wire messages. With `native` the
/// assistant tool calls and tool results use real roles and ids (OpenAI tools
/// protocol); otherwise tool activity renders as the same plain-text context
/// blocks cross-turn history uses, so tool-less echelons still see prior work.
pub(crate) fn transcript_chat_messages(
    transcript: &[SessionMessage],
    native: bool,
) -> Vec<ChatMessage> {
    let mut messages = Vec::with_capacity(transcript.len());
    for entry in transcript {
        match entry {
            SessionMessage::Assistant { text, tool_calls } => {
                if native {
                    let calls = (!tool_calls.is_empty()).then(|| {
                        Value::Array(
                            tool_calls
                                .iter()
                                .map(|call| {
                                    json!({
                                        "id": call.id,
                                        "type": "function",
                                        "function": {
                                            "name": call.name,
                                            "arguments":
                                                session_tool_call_arguments_wire(&call.arguments),
                                        },
                                    })
                                })
                                .collect(),
                        )
                    });
                    messages.push(ChatMessage {
                        role: "assistant".to_owned(),
                        content: text.clone(),
                        tool_calls: calls,
                        ..ChatMessage::default()
                    });
                } else {
                    if !text.trim().is_empty() {
                        messages.push(ChatMessage {
                            role: "assistant".to_owned(),
                            content: text.clone(),
                            ..ChatMessage::default()
                        });
                    }
                    for call in tool_calls {
                        messages.push(ChatMessage {
                            role: "assistant".to_owned(),
                            content: format!(
                                "<tool_call name=\"{}\" ref=\"{}\"/>",
                                call.name, call.id
                            ),
                            ..ChatMessage::default()
                        });
                    }
                }
            }
            SessionMessage::ToolResult {
                tool_call_id,
                name,
                content,
            } => {
                if native {
                    messages.push(ChatMessage {
                        role: "tool".to_owned(),
                        content: content.clone(),
                        tool_call_id: Some(tool_call_id.clone()),
                        name: Some(name.clone()),
                        ..ChatMessage::default()
                    });
                } else {
                    messages.push(ChatMessage {
                        role: "user".to_owned(),
                        content: format!(
                            "<tool_result name=\"{name}\" ref=\"{tool_call_id}\"><output>{content}</output></tool_result>"
                        ),
                        ..ChatMessage::default()
                    });
                }
            }
            SessionMessage::InjectedUser { rendered } => {
                messages.push(ChatMessage {
                    role: "user".to_owned(),
                    content: rendered.clone(),
                    ..ChatMessage::default()
                });
            }
        }
    }
    messages
}

fn aifarm_trace_raw_response(result: &CompletionResult) -> Option<Value> {
    let raw = result.raw_body.trim();
    if !raw.is_empty() {
        let mut value =
            serde_json::from_str::<Value>(raw).unwrap_or_else(|_| Value::String(raw.to_owned()));
        crate::trace::redact_json_media(&mut value);
        return Some(value);
    }
    let mut response = result.response.clone()?;
    crate::trace::redact_json_media(&mut response);
    Some(response)
}

fn aifarm_trace_transport(result: &CompletionResult) -> Option<Value> {
    if result.job_id.trim().is_empty() {
        return None;
    }
    Some(json!({ "job_id": result.job_id.trim() }))
}

fn aifarm_trace_inference_params(request: &ChatCompletionRequest) -> Option<Value> {
    let mut map = serde_json::Map::new();
    if let Some(shape) = &request.dialog_context {
        map.insert("dialog_context".to_owned(), json!(shape));
    }
    insert_positive_i32(&mut map, "max_tokens", request.max_tokens);
    insert_opt_f64(&mut map, "temperature", request.temperature);
    insert_opt_f64(&mut map, "top_p", request.top_p);
    insert_opt_f64(&mut map, "top_k", request.top_k);
    insert_opt_f64(&mut map, "min_p", request.min_p);
    insert_opt_f64(&mut map, "repeat_penalty", request.repeat_penalty);
    insert_opt_f64(&mut map, "repetition_penalty", request.repetition_penalty);
    insert_opt_f64(&mut map, "frequency_penalty", request.frequency_penalty);
    insert_opt_f64(&mut map, "presence_penalty", request.presence_penalty);
    insert_opt_f64(&mut map, "dry_multiplier", request.dry_multiplier);
    insert_opt_f64(&mut map, "dry_base", request.dry_base);
    insert_positive_i32(&mut map, "dry_allowed_length", request.dry_allowed_length);
    insert_opt_bool(&mut map, "include_reasoning", request.include_reasoning);
    insert_non_empty_string(&mut map, "tool_mode", aifarm_trace_tool_mode(request));
    if let Some(response_format) = aifarm_trace_response_format(request.response_format.as_ref()) {
        map.insert("response_format".to_owned(), Value::String(response_format));
    }
    if let Some(chat_template_kwargs) = request.chat_template_kwargs.clone() {
        if let Some(enable_thinking) = chat_template_kwargs
            .get("enable_thinking")
            .and_then(Value::as_bool)
        {
            insert_opt_bool(&mut map, "enable_thinking", Some(enable_thinking));
        }
        map.insert("chat_template_kwargs".to_owned(), chat_template_kwargs);
    }
    (!map.is_empty()).then_some(Value::Object(map))
}

fn aifarm_trace_tool_mode(request: &ChatCompletionRequest) -> String {
    if request.tools.is_empty() {
        return "none".to_owned();
    }
    let Some(choice) = request.tool_choice.as_ref() else {
        return "auto".to_owned();
    };
    if let Some(text) = choice.as_str() {
        let trimmed = text.trim();
        return if trimmed.is_empty() {
            "custom".to_owned()
        } else {
            trimmed.to_owned()
        };
    }
    choice
        .get("function")
        .and_then(|function| function.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| "custom".to_owned())
}

fn aifarm_trace_response_format(response_format: Option<&Value>) -> Option<String> {
    let response_format = response_format?;
    if let Some(kind) = response_format.get("type").and_then(Value::as_str) {
        let kind = kind.trim();
        if !kind.is_empty() {
            return Some(kind.to_owned());
        }
    }
    response_format
        .get("json_schema")
        .and_then(|schema| schema.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| format!("json_schema:{name}"))
}

fn aifarm_trace_usage(response: &Value) -> Option<DialogTraceUsage> {
    let usage = response.get("usage")?;
    let out = DialogTraceUsage {
        input_tokens: json_i32(usage, "prompt_tokens"),
        output_tokens: json_i32(usage, "completion_tokens"),
        total_tokens: json_i32(usage, "total_tokens"),
        cached_tokens: usage
            .get("prompt_tokens_details")
            .map(|details| json_i32(details, "cached_tokens"))
            .unwrap_or_default(),
        thoughts_tokens: usage
            .get("completion_tokens_details")
            .map(|details| json_i32(details, "reasoning_tokens"))
            .unwrap_or_default(),
        ..DialogTraceUsage::default()
    };
    (out.input_tokens != 0
        || out.output_tokens != 0
        || out.total_tokens != 0
        || out.cached_tokens != 0
        || out.thoughts_tokens != 0)
        .then_some(out)
}

fn aifarm_trace_timings(response: &Value) -> Option<Value> {
    let timings = response.get("timings")?;
    let mut map = serde_json::Map::new();
    insert_json_i32(&mut map, "prompt_eval_tokens", timings, "prompt_n");
    insert_json_f64(&mut map, "prompt_eval_ms", timings, "prompt_ms");
    insert_json_f64(&mut map, "prompt_tps", timings, "prompt_per_second");
    insert_json_i32(&mut map, "generation_tokens", timings, "predicted_n");
    insert_json_f64(&mut map, "generation_ms", timings, "predicted_ms");
    insert_json_f64(&mut map, "generation_tps", timings, "predicted_per_second");
    (!map.is_empty()).then_some(Value::Object(map))
}

fn insert_positive_i32(map: &mut serde_json::Map<String, Value>, key: &str, value: i32) {
    if value > 0 {
        map.insert(key.to_owned(), json!(value));
    }
}

fn insert_opt_f64(map: &mut serde_json::Map<String, Value>, key: &str, value: Option<f64>) {
    if let Some(value) = value {
        map.insert(key.to_owned(), json!(value));
    }
}

fn insert_opt_bool(map: &mut serde_json::Map<String, Value>, key: &str, value: Option<bool>) {
    if let Some(value) = value {
        map.insert(key.to_owned(), json!(value));
    }
}

fn insert_non_empty_string(map: &mut serde_json::Map<String, Value>, key: &str, value: String) {
    if !value.trim().is_empty() {
        map.insert(key.to_owned(), Value::String(value));
    }
}

fn insert_json_i32(
    map: &mut serde_json::Map<String, Value>,
    key: &str,
    value: &Value,
    field: &str,
) {
    let value = json_i32(value, field);
    if value != 0 {
        map.insert(key.to_owned(), json!(value));
    }
}

fn insert_json_f64(
    map: &mut serde_json::Map<String, Value>,
    key: &str,
    value: &Value,
    field: &str,
) {
    let value = json_f64(value, field);
    if value != 0.0 {
        map.insert(key.to_owned(), json!(value));
    }
}

fn json_i32(value: &Value, field: &str) -> i32 {
    value
        .get(field)
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
        .unwrap_or_default()
}

fn json_f64(value: &Value, field: &str) -> f64 {
    value.get(field).and_then(Value::as_f64).unwrap_or_default()
}

pub const STATUS_SUBMITTED: &str = "SUBMITTED";
pub const STATUS_QUEUED: &str = "JOB_STATE_QUEUED";
pub const STATUS_RUNNING: &str = "JOB_STATE_RUNNING";
pub const STATUS_SUCCEEDED: &str = "JOB_STATE_SUCCEEDED";
pub const STATUS_FAILED: &str = "JOB_STATE_FAILED";
pub const STATUS_CANCELED: &str = "JOB_STATE_CANCELED";
pub const STATUS_CANCELLED: &str = "JOB_STATE_CANCELLED";

const KNOWN_STATUSES: &[&str] = &[
    STATUS_SUBMITTED,
    STATUS_QUEUED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_FAILED,
    STATUS_CANCELED,
    STATUS_CANCELLED,
    "PENDING",
    "QUEUED",
    "RUNNING",
    "PROCESSING",
    "COMPLETED",
    "SUCCEEDED",
    "SUCCESS",
    "FAILED",
    "CANCELED",
    "CANCELLED",
];

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DiscoveryJobEnvelope {
    /// Nested job payload.
    #[serde(default)]
    pub job: Option<DiscoveryJob>,
    /// Top-level ID.
    #[serde(default)]
    pub id: String,
    /// Top-level job ID.
    #[serde(default)]
    pub job_id: String,
    /// Top-level status.
    #[serde(default)]
    pub status: String,
    /// Top-level state.
    #[serde(default)]
    pub state: String,
    /// Top-level error.
    #[serde(default)]
    pub error: Option<Value>,
    /// Top-level result.
    #[serde(default)]
    pub result: Option<DiscoveryJobResult>,
}

impl DiscoveryJobEnvelope {
    #[must_use]
    pub fn resolve_job(&self) -> DiscoveryJob {
        if let Some(job) = &self.job {
            return DiscoveryJob {
                id: choose_string(&job.id, &self.id),
                job_id: choose_string(&job.job_id, &self.job_id),
                status: choose_string(&job.status, &self.status),
                state: choose_string(&job.state, &self.state),
                error: job.error.clone().or_else(|| self.error.clone()),
                result: job.result.clone().or_else(|| self.result.clone()),
            };
        }
        DiscoveryJob {
            id: self.id.clone(),
            job_id: self.job_id.clone(),
            status: self.status.clone(),
            state: self.state.clone(),
            error: self.error.clone(),
            result: self.result.clone(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DiscoveryJob {
    /// Alternate ID.
    #[serde(default)]
    pub id: String,
    /// Job ID.
    #[serde(default)]
    pub job_id: String,
    /// Status.
    #[serde(default)]
    pub status: String,
    /// State.
    #[serde(default)]
    pub state: String,
    /// Error payload.
    #[serde(default)]
    pub error: Option<Value>,
    /// Result payload.
    #[serde(default)]
    pub result: Option<DiscoveryJobResult>,
}

impl DiscoveryJob {
    #[must_use]
    pub fn resolved_id(&self) -> String {
        if !self.job_id.trim().is_empty() {
            self.job_id.trim().to_owned()
        } else {
            self.id.trim().to_owned()
        }
    }

    #[must_use]
    pub fn resolved_status(&self) -> String {
        if !self.state.trim().is_empty() {
            self.state.trim().to_owned()
        } else {
            self.status.trim().to_owned()
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DiscoveryJobResult {
    /// HTTP response payload.
    #[serde(default)]
    pub response: Option<DiscoveryJobResponse>,
    /// Discovery's own failure, `{code, message}`, when the backend call produced no response.
    #[serde(default)]
    pub error: Option<Value>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct DiscoveryJobResponse {
    /// HTTP status code.
    #[serde(default)]
    pub status_code: u16,
    /// Base64-encoded body.
    #[serde(default)]
    pub body: String,
    /// Content type.
    #[serde(default)]
    pub content_type: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DiscoveryJobStatus {
    /// Job ID.
    pub job_id: String,
    /// Raw status.
    pub status: String,
    /// Message.
    pub message: String,
    /// Discovery failure code from `result.error`, such as `UPSTREAM_ERROR`.
    pub error_code: String,
    /// Upstream status code.
    pub status_code: u16,
    /// Raw decoded body.
    pub raw_body: String,
    /// Decoded response.
    pub response: Option<Value>,
}

impl DiscoveryJobStatus {
    fn as_update_with_status(&self, normalized: &str) -> StatusUpdate {
        StatusUpdate {
            job_id: self.job_id.clone(),
            status: normalized.to_owned(),
            message: self.message.clone(),
            http_status: self.status_code,
            ..StatusUpdate::default()
        }
    }

    fn completion_result(&self) -> CompletionResult {
        CompletionResult {
            job_id: self.job_id.clone(),
            status_code: self.status_code,
            raw_body: self.raw_body.clone(),
            response: self.response.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AifarmClientConfig {
    /// Direct OpenAI-compatible URL.
    pub direct_url: String,
    /// API key.
    pub api_key: String,
    /// Discovery base URL.
    pub base_url: String,
    /// Discovery service name.
    pub service_name: String,
    /// Discovery endpoint name.
    pub endpoint_name: String,
    /// HTTP request timeout.
    pub request_timeout: StdDuration,
    /// Discovery poll interval.
    pub poll_interval: StdDuration,
    /// Upstream task timeout.
    pub task_timeout: StdDuration,
    /// Capacity wait.
    pub capacity_wait: StdDuration,
    /// Capacity poll interval.
    pub capacity_poll_interval: StdDuration,
    /// Default model.
    pub default_model: String,
    /// Serving runtime hint used for request-shape normalization.
    pub runtime_hint: String,
    /// Whether the upstream accepts the optional OpenAI `messages[].name` field.
    pub supports_message_name: bool,
    /// Whether system messages are sent as text parts ending in a `cache_control` breakpoint.
    pub supports_cache_control: bool,
    /// Discovery priority.
    pub priority: i32,
    /// Workload label.
    pub workload: String,
    /// Fail fast on capacity errors.
    pub fail_fast_on_capacity_unavailable: bool,
    /// Per-model gateway fields added to every request this client sends.
    pub gateway_fields: GatewayRequestFields,
}

/// Request fields understood by OpenAI-compatible gateways such as OpenRouter:
/// `provider` (routing preferences like `require_parameters`, `quantizations`,
/// `order`) and `reasoning` (unified reasoning control, e.g. `{"enabled":
/// false}`). Configured per routed model through its config or assignment
/// overrides, and sent only when configured, so other backends never see them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GatewayRequestFields {
    pub provider: Option<Value>,
    pub reasoning: Option<Value>,
}

impl GatewayRequestFields {
    /// Read the `provider` and `reasoning` objects from routing overrides.
    #[must_use]
    pub fn from_overrides(extra: &Value) -> Self {
        let object = |key: &str| extra.get(key).filter(|value| value.is_object()).cloned();
        Self {
            provider: object("provider"),
            reasoning: object("reasoning"),
        }
    }

    fn apply(&self, request: &mut ChatCompletionRequest) {
        if request.provider.is_none() {
            request.provider.clone_from(&self.provider);
        }
        if request.reasoning.is_none() {
            request.reasoning.clone_from(&self.reasoning);
        }
    }
}

impl Default for AifarmClientConfig {
    fn default() -> Self {
        Self {
            direct_url: String::new(),
            api_key: String::new(),
            base_url: String::new(),
            service_name: String::new(),
            endpoint_name: String::new(),
            request_timeout: StdDuration::ZERO,
            poll_interval: StdDuration::ZERO,
            task_timeout: StdDuration::ZERO,
            capacity_wait: StdDuration::ZERO,
            capacity_poll_interval: StdDuration::ZERO,
            default_model: String::new(),
            runtime_hint: String::new(),
            supports_message_name: true,
            supports_cache_control: true,
            priority: 0,
            workload: String::new(),
            fail_fast_on_capacity_unavailable: false,
            gateway_fields: GatewayRequestFields::default(),
        }
    }
}

impl AifarmClientConfig {
    #[must_use]
    pub fn with_defaults(mut self) -> Self {
        self.base_url = default_string(&self.base_url, DEFAULT_AIFARM_BASE_URL);
        self.service_name = default_string(&self.service_name, DEFAULT_SERVICE_NAME);
        self.endpoint_name = default_string(&self.endpoint_name, DEFAULT_ENDPOINT_NAME);
        self.request_timeout = default_duration(self.request_timeout, StdDuration::from_secs(30));
        self.poll_interval = default_duration(self.poll_interval, StdDuration::from_secs(1));
        self.task_timeout = default_duration(self.task_timeout, StdDuration::from_secs(12 * 60));
        self.capacity_wait = default_duration(self.capacity_wait, StdDuration::from_secs(60));
        self.capacity_poll_interval =
            default_duration(self.capacity_poll_interval, StdDuration::from_secs(1));
        if self.direct_url.trim().is_empty()
            && self.request_timeout <= self.capacity_wait.saturating_mul(2)
        {
            self.request_timeout = self.capacity_wait.saturating_mul(2);
        }
        self.default_model = default_string(&self.default_model, DEFAULT_MODEL_NAME);
        self.workload = default_string(&self.workload, AIFARM_WORKLOAD_DIALOG);
        self.priority = self.priority.max(0);
        self.api_key = self.api_key.trim().to_owned();
        self.direct_url = self.direct_url.trim().to_owned();
        self
    }

    #[must_use]
    pub fn authorization_value(&self) -> String {
        let api_key = self.api_key.trim();
        if api_key.is_empty() {
            String::new()
        } else {
            format!("Bearer {api_key}")
        }
    }

    #[must_use]
    pub fn endpoint(&self, path: &str) -> String {
        format!("{}{}", self.base_url.trim_end_matches('/'), path)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct DiscoveryJobRequest {
    /// Invocation payload.
    pub invocation: DiscoveryInvocation,
    /// Idempotency key.
    pub idempotency_key: String,
    /// Discovery priority.
    pub priority: i32,
    /// Capacity wait in ms.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub wait_for_capacity_ms: i32,
    /// Capacity poll in ms.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub capacity_poll_ms: i32,
    /// How long `/v1/jobs/sync` holds the submit open for the job result, in ms.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub wait_for_result_ms: i32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct DiscoveryInvocation {
    /// Service name.
    pub service_name: String,
    /// Endpoint name.
    pub endpoint_name: String,
    /// Invocation headers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Invocation query.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub query: BTreeMap<String, String>,
    /// Base64 JSON body.
    pub body: String,
    /// Content type.
    pub content_type: String,
    /// Upstream timeout in ms.
    pub timeout_ms: i32,
}

/// AIFarm tool prompt mode.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ToolPromptMode {
    /// Tools unavailable.
    #[default]
    None,
    /// Native OpenAI-compatible tools available.
    Native,
}

impl ToolPromptMode {
    fn as_prompt_value(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Native => "native",
        }
    }

    fn has_tools(self) -> bool {
        matches!(self, Self::Native)
    }
}

pub fn build_initial_messages_with_options(
    input: &DialogInput,
    history: &[HistoryMessage],
    include_tools: bool,
) -> Result<Vec<ChatMessage>, AifarmMessageError> {
    let mode = if include_tools {
        ToolPromptMode::Native
    } else {
        ToolPromptMode::None
    };
    build_initial_messages_with_tool_prompt(input, history, mode)
}

pub fn build_initial_messages_with_tool_prompt(
    input: &DialogInput,
    history: &[HistoryMessage],
    mode: ToolPromptMode,
) -> Result<Vec<ChatMessage>, AifarmMessageError> {
    build_initial_messages(input, history, mode, None)
}

pub fn build_initial_messages_with_prompt_store(
    prompts: &openplotva_prompts::PromptStore,
    input: &DialogInput,
    history: &[HistoryMessage],
    mode: ToolPromptMode,
) -> Result<Vec<ChatMessage>, AifarmMessageError> {
    build_initial_messages(input, history, mode, Some(prompts))
}

/// Leak guard for one step: the system messages and the runtime context
/// message as rendered for this request are protected text, every transcript
/// entry authored by a participant is a history entry, the bot is a speaker.
#[must_use]
pub fn reply_leak_guard(messages: &[ChatMessage], input: &DialogInput) -> ReplyLeakGuard {
    let bot_name = fallback_string(&input.context.bot_name, "Plotva");
    let mut guard = ReplyLeakGuard::builder()
        .sender(&bot_name)
        .protected_text(&build_runtime_context(input));
    for message in messages {
        if message.role.trim().eq_ignore_ascii_case("system") {
            guard = guard.protected_text(&message.content);
        }
    }
    for turn in &input.history {
        let is_participant_text =
            turn.role != ROLE_MODEL && (turn.kind.is_empty() || turn.kind == MESSAGE_KIND_TEXT);
        if is_participant_text {
            guard = guard.history_entry(&turn.name, &turn.text);
        }
    }
    guard
        .history_entry(&input.user.full_name, &input.message.text)
        .build()
}

fn build_initial_messages(
    input: &DialogInput,
    history: &[HistoryMessage],
    mode: ToolPromptMode,
    prompts: Option<&openplotva_prompts::PromptStore>,
) -> Result<Vec<ChatMessage>, AifarmMessageError> {
    let mut messages = Vec::with_capacity(history.len() + 2);
    messages.push(ChatMessage {
        role: "system".to_owned(),
        content: build_system_prompt(input, mode, prompts)?,
        content_parts: Vec::new(),
        ..ChatMessage::default()
    });
    let mut current_index = None;
    let recent_openings = recent_reply_openings(input, history);
    for turn in history {
        let is_current =
            turn.role == ROLE_USER && turn.message_id != 0 && turn.message_id == input.message.id;
        if let Some(mut message) = format_history_message_with_store(
            turn,
            is_current.then_some(recent_openings.as_str()),
            &input.multimodal_images,
            prompts,
        )? {
            if message.role == "assistant" {
                let mut structured = turn.clone();
                structured.text = message.content;
                structured.original_text.clear();
                message.content = format_message_body(&structured);
            }
            if is_current {
                current_index = Some(messages.len());
            }
            messages.push(message);
        }
    }
    let context_index = current_index.unwrap_or(messages.len());
    let has_history = context_index > 1;
    if has_history && let Some(first_history) = messages.get_mut(1) {
        first_history.content = format!("История чата:\n{}", first_history.content);
    }
    let context = ChatMessage {
        role: "user".to_owned(),
        content: build_runtime_context(input),
        ..ChatMessage::default()
    };
    messages.insert(context_index, context);
    if let Some(note) = render_resample_note(input, prompts)? {
        append_resample_note(&mut messages, &note);
    }
    let mut packet = ChatMessage {
        role: "user".to_owned(),
        ..ChatMessage::default()
    };
    let mut parts = Vec::new();
    let history_items = context_index.saturating_sub(1);
    for (idx, message) in messages.drain(1..).enumerate() {
        if !packet.content.is_empty() {
            if idx < history_items {
                packet.content.push('\n');
            } else {
                packet.content.push_str("\n\n");
            }
        }
        packet.content.push_str(&message.content);
        if message.content_parts.is_empty() {
            parts.push(ChatContentPart {
                part_type: "text".into(),
                text: message.content,
                image_url: None,
                video_url: None,
                cache_control: None,
            });
        } else {
            parts.extend(message.content_parts);
        }
    }
    if parts.iter().any(|part| part.part_type != "text") {
        packet.content_parts = parts;
    }
    messages.push(packet);
    Ok(messages)
}

/// The note a re-sample carries: what the previous sample got wrong, in plain words. It
/// names no markup, so it cannot teach the shape it exists to prevent.
fn render_resample_note(
    input: &DialogInput,
    prompts: Option<&openplotva_prompts::PromptStore>,
) -> Result<Option<String>, AifarmMessageError> {
    let verdict = input.resample_verdict.trim();
    if verdict.is_empty() {
        return Ok(None);
    }
    let data = json!({
        "verdict": verdict,
        "specialClosing": matches!(
            verdict,
            "protocol_only"
                | "no_tool_calls"
                | "budget_exhausted"
                | "reasoning_only"
                | "repeated_opening"
                | "unexecuted_action"
        ),
    });
    let rendered = match prompts {
        Some(prompts) => prompts.render("aifarm/resample_note", &data)?,
        None => openplotva_prompts::render("aifarm/resample_note", &data)?,
    };
    let note = rendered
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    Ok((!note.is_empty()).then_some(note))
}

/// The note goes inside the last user message, after the rendered transcript element, so
/// the cached prefix is untouched and the generation point follows prose rather than a
/// closing tag. Content parts replace the string when they exist — on the wire and in the
/// trace alike — so the note goes to whichever of the two the request will actually carry.
fn append_resample_note(messages: &mut [ChatMessage], note: &str) {
    let Some(message) = messages
        .iter_mut()
        .rev()
        .find(|message| message.role.eq_ignore_ascii_case("user"))
    else {
        return;
    };
    if let Some(part) = message
        .content_parts
        .iter_mut()
        .rev()
        .find(|part| part.part_type == "text")
    {
        part.text.push_str("\n\n");
        part.text.push_str(note);
    } else if !message.content.trim().is_empty() {
        message.content.push_str("\n\n");
        message.content.push_str(note);
    }
}

pub fn build_system_prompt_with_tool_prompt(
    input: &DialogInput,
    mode: ToolPromptMode,
) -> Result<String, AifarmMessageError> {
    build_system_prompt(input, mode, None)
}

fn build_system_prompt(
    input: &DialogInput,
    mode: ToolPromptMode,
    prompts: Option<&openplotva_prompts::PromptStore>,
) -> Result<String, AifarmMessageError> {
    let locale = input.context.locale.trim();
    let data = json!({
        "toolMode": mode.as_prompt_value(),
        "hasTools": mode.has_tools(),
        "guestMode": input.guest_mode,
        "locale": xml_text(locale),
    });
    let rendered = match prompts {
        Some(prompts) => prompts.render("aifarm/system", &data)?,
        None => openplotva_prompts::render("aifarm/system", &data)?,
    };
    Ok(rendered.trim().to_owned())
}

#[must_use]
pub fn normalize_chat_completions_url(raw_url: &str) -> String {
    let value = raw_url.trim();
    if value.is_empty() {
        return String::new();
    }
    match Url::parse(value) {
        Ok(mut parsed) => {
            let trimmed_path = parsed.path().trim_end_matches('/').to_owned();
            if trimmed_path.ends_with("/chat/completions") {
                parsed.set_path(&trimmed_path);
                return parsed.to_string();
            }
            if trimmed_path.is_empty() {
                parsed.set_path("/v1/chat/completions");
            } else {
                parsed.set_path(&format!("{trimmed_path}/chat/completions"));
            }
            parsed.to_string()
        }
        Err(_) if !value.contains("://") => normalize_relative_chat_completions_url(value),
        Err(_) => value.to_owned(),
    }
}

#[must_use]
pub fn direct_compatible_request(
    request: &ChatCompletionRequest,
    model: &str,
) -> ChatCompletionRequest {
    let mut out = request.clone();
    out.model = model.trim().to_owned();
    out.max_tokens = DEFAULT_VRAM_CLOUD_MAX_TOKENS;
    out.temperature = Some(DEFAULT_VRAM_CLOUD_TEMPERATURE);
    out.top_p = Some(DEFAULT_VRAM_CLOUD_TOP_P);
    out.top_k = Some(DEFAULT_VRAM_CLOUD_TOP_K);
    out.min_p = None;
    out.repeat_penalty = None;
    out.repetition_penalty = Some(DEFAULT_VRAM_CLOUD_REPETITION_PENALTY);
    out.dry_multiplier = None;
    out.dry_base = None;
    out.dry_allowed_length = 0;
    out.frequency_penalty = None;
    out.presence_penalty = Some(DEFAULT_VRAM_CLOUD_PRESENCE_PENALTY);
    out.include_reasoning = None;
    out.chat_template_kwargs = request.chat_template_kwargs.clone();
    out
}

pub fn direct_chat_completion_body(
    request: &ChatCompletionRequest,
) -> Result<Vec<u8>, AifarmRequestError> {
    serde_json::to_vec(request).map_err(AifarmRequestError::DirectChatCompletionRequest)
}

#[must_use]
pub fn direct_completion_headers(
    cfg: &AifarmClientConfig,
    request: &ChatCompletionRequest,
) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("Content-Type".to_owned(), "application/json".to_owned());
    headers.insert(
        "Accept".to_owned(),
        if request.stream {
            "text/event-stream"
        } else {
            "application/json"
        }
        .to_owned(),
    );
    let auth = cfg.authorization_value();
    if !auth.is_empty() {
        headers.insert("Authorization".to_owned(), auth);
    }
    headers
}

#[must_use]
pub fn direct_status_headers(cfg: &AifarmClientConfig) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("Accept".to_owned(), "application/json".to_owned());
    let auth = cfg.authorization_value();
    if !auth.is_empty() {
        headers.insert("Authorization".to_owned(), auth);
    }
    headers
}

#[must_use]
pub fn is_capacity_unavailable(status_code: u16, raw_body: &str) -> bool {
    matches!(status_code, 429 | 503)
        && contains_any_ascii_fold(&parse_response_error(raw_body), &["capacity", "slot"])
}

#[must_use]
pub fn parse_response_error(raw_body: &str) -> String {
    let body = raw_body.trim();
    if body.is_empty() {
        return String::new();
    }
    match body.as_bytes()[0] {
        b'"' => serde_json::from_str::<String>(body)
            .map(|value| value.trim().to_owned())
            .unwrap_or_else(|_| body.to_owned()),
        b'{' => serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|value| parse_response_error_value(&value))
            .unwrap_or_else(|| body.to_owned()),
        _ => body.to_owned(),
    }
}

#[must_use]
pub fn direct_error_message(raw_body: &str, http_status: &str) -> String {
    let message = parse_response_error(raw_body);
    if !message.is_empty() {
        return message;
    }
    if !raw_body.is_empty() {
        return raw_body.to_owned();
    }
    http_status.to_owned()
}

#[must_use]
pub fn parse_direct_request_id_body(raw_body: &str) -> String {
    let body = raw_body.trim();
    if body.is_empty() {
        return String::new();
    }

    match body.as_bytes()[0] {
        b'"' => serde_json::from_str::<String>(body)
            .map(|value| value.trim().to_owned())
            .unwrap_or_default(),
        b'{' => serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|value| direct_request_id_from_value(&value))
            .unwrap_or_default(),
        _ => String::new(),
    }
}

pub fn resolve_direct_request_id(
    headers: &BTreeMap<String, String>,
    raw_body: &str,
) -> Result<String, AifarmRequestError> {
    for header in ["NVCF-REQID", "X-Request-ID", "X-Request-Id"] {
        if let Some(value) = header_value(headers, header).map(str::trim)
            && !value.is_empty()
        {
            return Ok(value.to_owned());
        }
    }
    let request_id = parse_direct_request_id_body(raw_body);
    if request_id.is_empty() {
        Err(AifarmRequestError::DirectRequestIdMissing)
    } else {
        Ok(request_id)
    }
}

fn header_value<'a>(headers: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
}

#[must_use]
pub fn direct_status_endpoint(direct_url: &str, request_id: &str) -> String {
    let request_id = request_id.trim();
    match Url::parse(direct_url) {
        Ok(mut parsed) if !parsed.scheme().is_empty() && parsed.host_str().is_some() => {
            parsed.set_path(&format!("/v1/status/{request_id}"));
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        _ => format!("{}/status/{}", direct_url.trim_end_matches('/'), request_id),
    }
}

#[must_use]
pub fn request_with_default_model(
    request: &ChatCompletionRequest,
    default_model: &str,
) -> ChatCompletionRequest {
    let mut out = request.clone();
    if out.model.trim().is_empty() {
        out.model = default_model.to_owned();
    }
    out
}

#[must_use]
pub fn invocation_headers(cfg: &AifarmClientConfig, job_id: &str) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("X-Request-Id".to_owned(), job_id.to_owned());
    let workload = cfg.workload.trim();
    if !workload.is_empty() {
        headers.insert("X-AIFarm-Workload".to_owned(), workload.to_owned());
    }
    let auth = cfg.authorization_value();
    if !auth.is_empty() {
        headers.insert("Authorization".to_owned(), auth);
    }
    headers
}

pub fn build_discovery_job_request(
    cfg: &AifarmClientConfig,
    job_id: &str,
    request: &ChatCompletionRequest,
) -> Result<DiscoveryJobRequest, AifarmRequestError> {
    let mut request = request_with_default_model(request, &cfg.default_model);
    normalize_request_for_client(&mut request, cfg);
    let payload =
        serde_json::to_vec(&request).map_err(AifarmRequestError::ChatCompletionRequest)?;
    build_discovery_json_payload_job_request(cfg, job_id, &payload)
}

fn normalize_request_for_client(request: &mut ChatCompletionRequest, cfg: &AifarmClientConfig) {
    cfg.gateway_fields.apply(request);
    normalize_request_for_runtime_hint(request, &cfg.runtime_hint);
    if !cfg.supports_message_name {
        for message in &mut request.messages {
            message.name = None;
        }
    }
    if cfg.supports_cache_control {
        mark_system_cache_breakpoints(request);
    }
}

/// The `cache_control` value of an ephemeral prompt-cache breakpoint.
#[must_use]
pub fn ephemeral_cache_control() -> Value {
    json!({ "type": "ephemeral" })
}

/// End every system message in a cache breakpoint, so the instructions many requests share
/// stay reusable whatever follows them. Idempotent: the client normalizes a request more
/// than once on its way to the wire.
fn mark_system_cache_breakpoints(request: &mut ChatCompletionRequest) {
    for message in &mut request.messages {
        if !message.role.eq_ignore_ascii_case("system") {
            continue;
        }
        if message.content_parts.is_empty() {
            if message.content.trim().is_empty() {
                continue;
            }
            message.content_parts.push(ChatContentPart {
                part_type: "text".to_owned(),
                text: message.content.clone(),
                image_url: None,
                video_url: None,
                cache_control: None,
            });
        }
        if let Some(part) = message
            .content_parts
            .iter_mut()
            .rev()
            .find(|part| part.part_type == "text")
        {
            part.cache_control = Some(ephemeral_cache_control());
        }
    }
}

fn normalize_request_for_runtime_hint(request: &mut ChatCompletionRequest, runtime_hint: &str) {
    if runtime_hint.trim().eq_ignore_ascii_case("mlx") {
        // The Maple facade rejects unsupported nonzero DRY controls. Omit them
        // rather than relying on an upstream to silently ignore a false parity
        // claim; repeat_penalty and float top_k remain part of its accepted
        // normalization contract. Its OpenAI compatibility layer recursively
        // unwraps nested `extra_body` objects, so scrub the same controls at
        // every level that can be promoted to the top-level request.
        request.dry_multiplier = None;
        request.dry_base = None;
        request.dry_allowed_length = 0;
        if let Some(extra_body) = request.extra_body.as_mut() {
            scrub_mlx_extra_body(extra_body);
        }
    } else if runtime_hint.trim().eq_ignore_ascii_case("ninfer") {
        normalize_ninfer_request(request);
    }
}

fn normalize_ninfer_request(request: &mut ChatCompletionRequest) {
    request.enable_thinking = request
        .enable_thinking
        .or_else(|| chat_template_enable_thinking(request.chat_template_kwargs.as_ref()))
        .or_else(|| {
            request
                .extra_body
                .as_ref()
                .and_then(|body| body.get("chat_template_kwargs"))
                .and_then(|kwargs| chat_template_enable_thinking(Some(kwargs)))
        });
    request.include_reasoning = None;
    request.chat_template_kwargs = None;
    request.extra_body = None;

    // NInfer uses the model's native top-k/repetition defaults and implements
    // OpenAI frequency/presence penalties. Omit controls its strict schema does
    // not accept instead of allowing a legacy provider setting to reject every
    // request during a routing cutover.
    request.top_k = None;
    request.repeat_penalty = None;
    request.repetition_penalty = None;
    request.dry_multiplier = None;
    request.dry_base = None;
    request.dry_allowed_length = 0;

    let Some(response_format) = request.response_format.as_ref() else {
        return;
    };
    if response_format.get("type").and_then(Value::as_str) != Some("json_schema") {
        return;
    }
    let Some(json_schema) = response_format.get("json_schema") else {
        return;
    };
    let Some(name) = json_schema
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
    else {
        return;
    };
    let Some(schema) = json_schema.get("schema").cloned() else {
        return;
    };

    request.tools.push(json!({
        "type": "function",
        "function": {
            "name": name,
            "parameters": schema,
        },
    }));
    request.tool_choice = Some(json!({
        "type": "function",
        "function": {"name": name},
    }));
    request.parallel_tool_calls = Some(false);
    request.response_format = None;
}

fn chat_template_enable_thinking(kwargs: Option<&Value>) -> Option<bool> {
    kwargs?.get("enable_thinking").and_then(Value::as_bool)
}

fn scrub_mlx_extra_body(extra_body: &mut Value) {
    let Value::Object(object) = extra_body else {
        return;
    };
    for key in [
        "dry_multiplier",
        "dry_base",
        "dry_allowed_length",
        "dry_penalty_last_n",
    ] {
        object.remove(key);
    }
    if let Some(nested) = object.get_mut("extra_body") {
        scrub_mlx_extra_body(nested);
    }
}

pub fn build_discovery_json_job_request(
    cfg: &AifarmClientConfig,
    job_id: &str,
    request: &Value,
) -> Result<DiscoveryJobRequest, AifarmRequestError> {
    let payload = serde_json::to_vec(request).map_err(AifarmRequestError::ChatCompletionRequest)?;
    build_discovery_json_payload_job_request(cfg, job_id, &payload)
}

fn build_discovery_json_payload_job_request(
    cfg: &AifarmClientConfig,
    job_id: &str,
    payload: &[u8],
) -> Result<DiscoveryJobRequest, AifarmRequestError> {
    Ok(DiscoveryJobRequest {
        invocation: DiscoveryInvocation {
            service_name: cfg.service_name.clone(),
            endpoint_name: cfg.endpoint_name.clone(),
            headers: invocation_headers(cfg, job_id),
            query: BTreeMap::new(),
            body: general_purpose::STANDARD.encode(payload),
            content_type: "application/json".to_owned(),
            timeout_ms: timeout_ms(cfg.task_timeout),
        },
        idempotency_key: job_id.to_owned(),
        priority: cfg.priority.max(0),
        wait_for_capacity_ms: duration_ms(cfg.capacity_wait),
        capacity_poll_ms: duration_ms(cfg.capacity_poll_interval),
        wait_for_result_ms: duration_ms(discovery_result_wait(cfg)),
    })
}

#[must_use]
pub fn normalize_status(status: &str) -> String {
    let status = status.trim();
    for known in KNOWN_STATUSES {
        if status.eq_ignore_ascii_case(known) {
            return (*known).to_owned();
        }
    }
    status.to_uppercase()
}

#[must_use]
pub fn is_queued_status(status: &str) -> bool {
    matches!(
        normalize_status(status).as_str(),
        STATUS_QUEUED | "PENDING" | "QUEUED"
    )
}

#[must_use]
pub fn is_running_status(status: &str) -> bool {
    matches!(
        normalize_status(status).as_str(),
        STATUS_RUNNING | "RUNNING" | "PROCESSING"
    )
}

#[must_use]
pub fn is_success_status(status: &str) -> bool {
    matches!(
        normalize_status(status).as_str(),
        STATUS_SUCCEEDED | "COMPLETED" | "SUCCEEDED" | "SUCCESS"
    )
}

#[must_use]
pub fn is_failure_status(status: &str) -> bool {
    matches!(
        normalize_status(status).as_str(),
        STATUS_FAILED | STATUS_CANCELED | STATUS_CANCELLED | "FAILED" | "CANCELED" | "CANCELLED"
    )
}

#[must_use]
pub fn parse_job_error(raw: Option<&Value>) -> String {
    let Some(raw) = raw else {
        return String::new();
    };
    match raw {
        Value::String(text) => text.trim().to_owned(),
        Value::Object(map) => {
            for key in ["message", "error", "detail", "code"] {
                let Some(Value::String(text)) = map.get(key) else {
                    continue;
                };
                if !text.trim().is_empty() {
                    return text.trim().to_owned();
                }
            }
            raw.to_string()
        }
        _ => raw.to_string(),
    }
    .trim()
    .to_owned()
}

pub fn decode_chat_completion_response(
    result: Option<&DiscoveryJobResult>,
) -> Result<CompletionResult, AifarmDecodeError> {
    let Some(response) = result.and_then(|result| result.response.as_ref()) else {
        return Ok(CompletionResult::default());
    };
    if response.body.is_empty() {
        return Ok(CompletionResult {
            status_code: response.status_code,
            ..CompletionResult::default()
        });
    }

    let payload = decode_discovery_body(&response.body)?;
    let body_text = String::from_utf8_lossy(&payload).trim().to_owned();
    if body_text.is_empty() {
        return Ok(CompletionResult {
            status_code: response.status_code,
            ..CompletionResult::default()
        });
    }
    if response.status_code >= 400 {
        return Ok(CompletionResult {
            status_code: response.status_code,
            raw_body: body_text,
            ..CompletionResult::default()
        });
    }

    let parsed = serde_json::from_slice::<Value>(&payload)
        .map_err(AifarmDecodeError::ChatCompletionPayload)?;
    Ok(CompletionResult {
        status_code: response.status_code,
        raw_body: body_text,
        response: Some(parsed),
        ..CompletionResult::default()
    })
}

pub fn decode_discovery_body(body: &str) -> Result<Vec<u8>, base64::DecodeError> {
    let body = body.trim();
    if body.is_empty() {
        return Ok(Vec::new());
    }
    let encodings = [
        general_purpose::STANDARD,
        general_purpose::URL_SAFE,
        general_purpose::STANDARD_NO_PAD,
        general_purpose::URL_SAFE_NO_PAD,
    ];
    let mut first_error = None;
    for encoding in encodings {
        match encoding.decode(body) {
            Ok(payload) => return Ok(payload),
            Err(err) if first_error.is_none() => first_error = Some(err),
            Err(_) => {}
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(Vec::new()),
    }
}

pub fn job_status_from_envelope(
    fallback_job_id: &str,
    envelope: &DiscoveryJobEnvelope,
) -> Result<StatusUpdate, AifarmDecodeError> {
    let status = discovery_status_from_envelope(fallback_job_id, envelope)?;
    Ok(status.as_update_with_status(&normalize_status(&status.status)))
}

/// What `/v1/jobs/sync` returned: the job id and first status, plus the final
/// result when Discovery already had it.
struct DiscoverySubmitOutcome {
    job_id: String,
    initial_status: StatusUpdate,
    finished: Option<Result<CompletionResult, CompletionError>>,
}

fn decode_discovery_submit_response(
    response: &AifarmHttpResponse,
    job_id: &str,
) -> Result<DiscoverySubmitOutcome, CompletionError> {
    if !(200..300).contains(&response.status_code) {
        let body = response_body_text(response);
        if is_capacity_unavailable(response.status_code, &body) {
            return Err(Box::new(ProviderError::new(
                "aifarm",
                FailureReason::CapacityUnavailable,
                format!(
                    "discovery service capacity unavailable: status {}: {}",
                    response.status_code, body
                ),
            )));
        }
        return Err(Box::new(AifarmClientError::Submit(format!(
            "status {}: {}",
            response.status_code, body
        ))));
    }
    let envelope =
        serde_json::from_slice::<DiscoveryJobEnvelope>(&response.body).map_err(|err| {
            Box::new(AifarmClientError::Submit(format!(
                "decode discovery submit response: {err}"
            ))) as CompletionError
        })?;
    let job = envelope.resolve_job();
    let resolved_id = fallback_string(&job.resolved_id(), job_id);
    let normalized = normalize_status(&job.resolved_status());
    let finished = if is_success_status(&normalized) || is_failure_status(&normalized) {
        let status = discovery_status_from_envelope(&resolved_id, &envelope)
            .map_err(|err| Box::new(err) as CompletionError)?;
        Some(
            discovery_result_from_status(&resolved_id, &status, &normalized).and_then(|result| {
                result.ok_or_else(|| {
                    Box::new(AifarmClientError::UnknownStatus(status.status.clone()))
                        as CompletionError
                })
            }),
        )
    } else {
        let error_message = parse_job_error(job.error.as_ref());
        if !error_message.is_empty() {
            return Err(Box::new(AifarmClientError::Submit(error_message)));
        }
        None
    };
    Ok(DiscoverySubmitOutcome {
        job_id: resolved_id.clone(),
        initial_status: StatusUpdate {
            job_id: resolved_id,
            status: normalized,
            message: parse_job_error(job.error.as_ref()),
            ..StatusUpdate::default()
        },
        finished,
    })
}

pub fn discovery_status_from_envelope(
    fallback_job_id: &str,
    envelope: &DiscoveryJobEnvelope,
) -> Result<DiscoveryJobStatus, AifarmDecodeError> {
    let job = envelope.resolve_job();
    let (error_code, result_error) =
        parse_discovery_result_error(job.result.as_ref().and_then(|result| result.error.as_ref()));
    let job_error = parse_job_error(job.error.as_ref());
    let mut status = DiscoveryJobStatus {
        job_id: fallback_string(&job.resolved_id(), fallback_job_id),
        status: job.resolved_status(),
        message: if job_error.is_empty() {
            result_error
        } else {
            job_error
        },
        error_code,
        ..DiscoveryJobStatus::default()
    };

    let result = decode_chat_completion_response(job.result.as_ref())?;
    status.status_code = result.status_code;
    status.raw_body = result.raw_body.clone();
    status.response = result.response.clone();
    if status.message.is_empty() && result.status_code >= 400 && !status.raw_body.is_empty() {
        status.message = parse_response_error(&status.raw_body);
    }
    Ok(status)
}

/// Discovery failure codes meaning the backend was never reached: a connection or DNS
/// error (`UPSTREAM_ERROR`) or a service/endpoint that is not registered or is disabled.
/// `UPSTREAM_TIMEOUT` is not one of them: the backend accepted the call and may be busy.
const DISCOVERY_BACKEND_UNAVAILABLE_CODES: &[&str] = &[
    "UPSTREAM_ERROR",
    "SERVICE_NOT_FOUND",
    "SERVICE_DISABLED",
    "ENDPOINT_NOT_FOUND",
];

/// Discovery's `result.error` as its code and a `CODE: message` description.
fn parse_discovery_result_error(raw: Option<&Value>) -> (String, String) {
    let Some(raw) = raw else {
        return (String::new(), String::new());
    };
    let field = |key: &str| {
        raw.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_owned()
    };
    let (code, message) = (field("code"), field("message"));
    let description = match (code.is_empty(), message.is_empty()) {
        (false, false) => format!("{code}: {message}"),
        (false, true) => code.clone(),
        (true, false) => message,
        (true, true) => parse_job_error(Some(raw)),
    };
    (code, description)
}

fn choose_string(primary: &str, fallback: &str) -> String {
    if primary.is_empty() {
        fallback.to_owned()
    } else {
        primary.to_owned()
    }
}

fn discovery_result_from_status(
    job_id: &str,
    status: &DiscoveryJobStatus,
    normalized: &str,
) -> Result<Option<CompletionResult>, CompletionError> {
    if is_queued_status(normalized) || is_running_status(normalized) {
        return Ok(None);
    }
    if is_success_status(normalized) {
        if !(200..300).contains(&status.status_code) {
            return Err(Box::new(AifarmClientError::Upstream(
                discovery_upstream_error_message(status),
            )));
        }
        if status.response.is_none() {
            return Err(Box::new(AifarmClientError::EmptyDirectResponse(format!(
                "dialog job {job_id} succeeded but response body is empty"
            ))));
        }
        return Ok(Some(status.completion_result()));
    }
    if is_failure_status(normalized) {
        let message = failed_discovery_status_error(status);
        if DISCOVERY_BACKEND_UNAVAILABLE_CODES.contains(&status.error_code.as_str()) {
            return Err(Box::new(AifarmClientError::BackendUnavailable(message)));
        }
        return Err(Box::new(AifarmClientError::Upstream(message)));
    }
    if status.response.is_some() && (200..300).contains(&status.status_code) {
        return Ok(Some(status.completion_result()));
    }
    Err(Box::new(AifarmClientError::UnknownStatus(
        status.status.clone(),
    )))
}

fn discovery_upstream_error_message(status: &DiscoveryJobStatus) -> String {
    let message = status.message.trim();
    if message.is_empty() {
        format!("upstream returned status {}", status.status_code)
    } else {
        format!("upstream returned status {}: {message}", status.status_code)
    }
}

fn failed_discovery_status_error(status: &DiscoveryJobStatus) -> String {
    let message = status.message.trim();
    if message.is_empty() {
        "dialog job failed".to_owned()
    } else {
        message.to_owned()
    }
}

fn direct_http_status_error(
    prefix: &str,
    response: &AifarmHttpResponse,
    raw_body: &str,
) -> Result<(), CompletionError> {
    if (200..300).contains(&response.status_code) {
        return Ok(());
    }
    let hints = direct_status_error_hints(response, raw_body);
    let suffix = if hints.is_empty() {
        String::new()
    } else {
        format!(" ({})", hints.join(" "))
    };
    Err(Box::new(AifarmClientError::Upstream(format!(
        "{prefix}: status {}: {}{}",
        response.status_code,
        direct_error_message(raw_body, &response.status_text),
        suffix
    ))))
}

fn direct_status_error_hints(response: &AifarmHttpResponse, raw_body: &str) -> Vec<String> {
    let mut hints = Vec::new();
    if let Some(retry_after) = header_value(&response.headers, "retry-after")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        hints.push(format!("retry_after_seconds={retry_after}"));
    }
    if let Ok(value) = serde_json::from_str::<Value>(raw_body)
        && let Some(error_type) = value
            .get("error")
            .and_then(|error| error.get("metadata"))
            .and_then(|metadata| metadata.get("error_type"))
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
    {
        hints.push(format!("openrouter_error_type={}", error_type.trim()));
    }
    hints
}

fn decode_direct_completion_payload(
    body: &[u8],
    raw_body: &str,
    empty_err: &str,
    decode_err: &str,
) -> Result<Value, CompletionError> {
    if raw_body.trim().is_empty() {
        return Err(Box::new(AifarmClientError::EmptyDirectResponse(
            empty_err.to_owned(),
        )));
    }
    serde_json::from_slice::<Value>(body).map_err(|err| {
        Box::new(AifarmClientError::EmptyDirectResponse(format!(
            "{decode_err}: {err}"
        ))) as CompletionError
    })
}

fn response_body_text(response: &AifarmHttpResponse) -> String {
    String::from_utf8_lossy(&response.body).trim().to_owned()
}

enum ToolStepSelection {
    None(ToolParseDecision),
    Steps {
        steps: Vec<PendingToolStep>,
        text: String,
    },
}

struct PendingToolStep {
    step: ToolStep,
    decision: ToolParseDecision,
    native_ref: Option<String>,
}

fn dialog_response_semantic_error(
    response: Option<&Value>,
    provider: &str,
    tools_offered: bool,
    textual_tool_calls: bool,
) -> Option<String> {
    let Some(response) = response else {
        return Some("chat completion response is nil".to_owned());
    };
    let guard = ReplyLeakGuard::default();
    if !tools_offered {
        return extract_final_answer_for_provider(response, provider, &guard)
            .err()
            .map(|error| error.to_string());
    }
    match first_choice_tool_steps(response, textual_tool_calls) {
        Err(error) => Some(error.to_string()),
        Ok(ToolStepSelection::None(_)) => {
            extract_final_answer_for_provider(response, provider, &guard)
                .err()
                .map(|error| error.to_string())
        }
        Ok(ToolStepSelection::Steps { .. }) => None,
    }
}

fn first_choice_tool_steps(
    response: &Value,
    textual_tool_calls: bool,
) -> Result<ToolStepSelection, CompletionError> {
    let message = first_choice_message_value(response)?;
    if let Some(tool_calls) = message
        .get("tool_calls")
        .filter(|value| value.as_array().is_some_and(|calls| !calls.is_empty()))
    {
        let calls =
            serde_json::from_value::<Vec<NativeToolCall>>(tool_calls.clone()).map_err(|err| {
                tool_protocol_completion_error(format!("decode native tool calls: {err}"))
            })?;
        let mut steps = Vec::with_capacity(calls.len());
        let mut seen_ids = std::collections::BTreeSet::new();
        for call in calls {
            let native_ref = if call.id.trim().is_empty() || !seen_ids.insert(call.id.clone()) {
                Some(String::new())
            } else {
                Some(call.id.clone())
            };
            let decision = native_tool_parse_decision(std::slice::from_ref(&call), None);
            let step = parse_native_tool_step(&[call])
                .map_err(|err| tool_protocol_completion_error(err.to_string()))?;
            steps.push(PendingToolStep {
                step,
                decision,
                native_ref,
            });
        }
        return Ok(ToolStepSelection::Steps {
            steps,
            text: String::new(),
        });
    }

    let content = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    let parsed = parse_assistant_content(content)
        .map_err(|err| tool_protocol_completion_error(err.to_string()))?;
    if textual_tool_calls && !parsed.tool_steps.is_empty() && !parsed.residual_protocol {
        let steps = parsed
            .tool_steps
            .into_iter()
            .map(|step| {
                let mut decision = parsed.decision.clone();
                decision.tool = step.step.clone();
                PendingToolStep {
                    step,
                    decision,
                    native_ref: None,
                }
            })
            .collect();
        return Ok(ToolStepSelection::Steps {
            steps,
            text: parsed.text,
        });
    }
    if !parsed.tool_steps.is_empty() || parsed.residual_protocol {
        return Err(tool_protocol_completion_error(
            "Use native tool_calls; assistant text cannot execute tools",
        ));
    }
    Ok(ToolStepSelection::None(parsed.decision))
}

/// The arguments of a required tool written as markup elements (`<parameter>value</parameter>`
/// or a named `<arg>`/`<parameter>` element), the shape a model without native tool calling
/// falls back to when the request names one tool; the engine's own call wrapper may enclose
/// them. Every element must name a parameter of that tool. Text may only follow a closed call wrapper; it is
/// returned as the text that accompanies the call.
fn forced_tool_markup_step(
    response: &Value,
    name: &str,
    parameters: &Value,
) -> Option<(PendingToolStep, String)> {
    let parameters = parameters.as_object()?;
    let content = first_choice_message_value(response)
        .ok()?
        .get("content")
        .and_then(Value::as_str)?;
    let function_open = format!("<function={name}>");
    let wrappers = [
        "<tool_call>",
        "</tool_call>",
        function_open.as_str(),
        "<function>",
        "</function>",
    ];
    let mut rest = content.trim();
    let mut arguments = serde_json::Map::new();
    let mut call_closed = false;
    let mut text = String::new();
    while !rest.is_empty() {
        if let Some((wrapper, after)) = wrappers
            .iter()
            .find_map(|wrapper| rest.strip_prefix(wrapper).map(|after| (*wrapper, after)))
        {
            call_closed |= wrapper.starts_with("</");
            rest = after.trim_start();
            continue;
        }
        if call_closed && !arguments.is_empty() && !rest.starts_with('<') {
            text = rest.trim().to_owned();
            break;
        }
        let tail = rest.strip_prefix('<')?;
        let tag_end = tail.find('>')?;
        let (tag, close) = markup_argument_tag(&tail[..tag_end])?;
        let schema = parameters.get(tag)?;
        let body = &tail[tag_end + 1..];
        let value_end = body.find(&close)?;
        let raw = body[..value_end].trim();
        let value = match schema.get("type").and_then(Value::as_str) {
            Some("string") | None => Value::String(raw.to_owned()),
            Some(_) => serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned())),
        };
        arguments.insert(tag.to_owned(), value);
        rest = body[value_end + close.len()..].trim_start();
    }
    if arguments.is_empty() {
        return None;
    }
    let step = parse_native_tool_step(&[NativeToolCall {
        id: String::new(),
        call_type: "function".to_owned(),
        function: NativeToolFunction {
            name: name.to_owned(),
            arguments: Value::Object(arguments),
        },
    }])
    .ok()?;
    Some((
        PendingToolStep {
            decision: ToolParseDecision {
                form: "forced_markup".to_owned(),
                tool: name.to_owned(),
                outcome: "detected".to_owned(),
                reason: String::new(),
            },
            step,
            native_ref: None,
        },
        text,
    ))
}

/// The argument name an opening tag carries and the tag that closes it: `<name>`,
/// `<arg name="name">`, `<parameter=name>` or `<parameter name="name">`.
fn markup_argument_tag(tag: &str) -> Option<(&str, String)> {
    fn quoted_name(attributes: &str) -> Option<&str> {
        let value = attributes.trim().strip_prefix("name=")?;
        let quote = value.chars().next().filter(|ch| matches!(ch, '"' | '\''))?;
        value[1..].strip_suffix(quote)
    }
    if let Some(attributes) = tag.strip_prefix("arg ") {
        return Some((quoted_name(attributes)?, "</arg>".to_owned()));
    }
    if let Some(name) = tag.strip_prefix("parameter=") {
        return Some((name.trim(), "</parameter>".to_owned()));
    }
    if let Some(attributes) = tag.strip_prefix("parameter ") {
        return Some((quoted_name(attributes)?, "</parameter>".to_owned()));
    }
    Some((tag, format!("</{tag}>")))
}

fn tool_protocol_completion_error(message: impl Into<String>) -> CompletionError {
    Box::new(AifarmDialogError::Response(format!(
        "tool protocol error: {}",
        message.into()
    ))) as CompletionError
}

fn native_tool_parse_decision(
    calls: &[NativeToolCall],
    reason: Option<String>,
) -> ToolParseDecision {
    let tool = if calls.len() == 1 {
        calls[0].function.name.trim().to_owned()
    } else {
        String::new()
    };
    if let Some(reason) = reason {
        return ToolParseDecision {
            form: "native".to_owned(),
            tool,
            outcome: "error".to_owned(),
            reason,
        };
    }
    ToolParseDecision {
        form: "native".to_owned(),
        tool,
        outcome: "detected".to_owned(),
        reason: String::new(),
    }
}

fn extract_final_answer_for_provider(
    response: &Value,
    provider: &str,
    guard: &ReplyLeakGuard,
) -> Result<String, CompletionError> {
    match extract_final_answer(response, guard) {
        Ok(answer) => Ok(answer),
        Err(err) if is_retryable_final_answer_error(&err) => Err(Box::new(ProviderError::new(
            provider,
            FailureReason::ModelOutputRejected,
            err.to_string(),
        ))),
        Err(err) => Err(Box::new(err)),
    }
}

const GENERATION_TOOL_NAMES: &[&str] = &[
    "draw_image",
    "draw_api",
    "generate_song",
    "make_video",
    "make_movie",
];

/// The turn's own sampling, set by the routing config of the serving model, replaces the
/// provider's configured value field by field.
fn apply_dialog_sampling(request: &mut ChatCompletionRequest, sampling: &DialogSampling) {
    request.temperature = sampling.temperature.or(request.temperature);
    request.top_p = sampling.top_p.or(request.top_p);
    request.top_k = sampling.top_k.or(request.top_k);
    request.min_p = sampling.min_p.or(request.min_p);
    request.repeat_penalty = sampling.repeat_penalty.or(request.repeat_penalty);
    request.frequency_penalty = sampling.frequency_penalty.or(request.frequency_penalty);
    request.presence_penalty = sampling.presence_penalty.or(request.presence_penalty);
}

/// A final reply that opens like one of the bot's latest replies in `history`, or that
/// announces a generation no call of this turn started, is re-sampled once per turn: a
/// re-sample already carries a verdict and is delivered as it is. A custom persona may
/// keep a fixed opening of its own, so it is never re-sampled.
fn review_reply_shape(
    input: &DialogInput,
    history: &[HistoryMessage],
    transcript: &[SessionMessage],
    text: String,
    generation_offered: bool,
) -> Result<String, AifarmDialogError> {
    let custom_persona = !input.persona.custom_persona.trim().is_empty();
    let recent_replies = recent_bot_replies(history);
    let context = reply_shape::ReplyContext {
        recent_replies: &recent_replies,
        generation_pending: generation_offered && !generation_started(transcript),
        resample_allowed: !custom_persona && input.resample_verdict.trim().is_empty(),
    };
    match reply_shape::review_reply(&text, &context) {
        reply_shape::ReplyShape::Keep => Ok(text),
        reply_shape::ReplyShape::Resample(reply_shape::ShapeFault::RepeatedOpening) => {
            Err(AifarmDialogError::FinalAnswerRepeatsOpening)
        }
        reply_shape::ReplyShape::Resample(reply_shape::ShapeFault::UnexecutedAction) => {
            Err(AifarmDialogError::FinalAnswerUnexecutedAction)
        }
    }
}

/// The bot's latest text replies in `history`, newest first.
fn recent_bot_replies(history: &[HistoryMessage]) -> Vec<&str> {
    history
        .iter()
        .rev()
        .filter(|turn| {
            turn.role == ROLE_MODEL && (turn.kind.is_empty() || turn.kind == MESSAGE_KIND_TEXT)
        })
        .map(|turn| turn.text.as_str())
        .filter(|text| !text.trim().is_empty())
        .take(reply_shape::RECENT_REPLY_WINDOW)
        .collect()
}

/// Distinct opening frames of the bot's latest replies, joined for the last-message note
/// so the model avoids them up front. A custom persona may keep a fixed opening, so it
/// gets none.
fn recent_reply_openings(input: &DialogInput, history: &[HistoryMessage]) -> String {
    if !input.persona.custom_persona.trim().is_empty() {
        return String::new();
    }
    let mut openings: Vec<String> = Vec::new();
    for frame in recent_bot_replies(history)
        .into_iter()
        .filter_map(reply_shape::opening_frame)
    {
        if !openings.contains(&frame) {
            openings.push(frame);
        }
    }
    openings.join("; ")
}

fn generation_started(transcript: &[SessionMessage]) -> bool {
    transcript.iter().any(|message| match message {
        SessionMessage::Assistant { tool_calls, .. } => tool_calls
            .iter()
            .any(|call| GENERATION_TOOL_NAMES.contains(&call.name.as_str())),
        SessionMessage::ToolResult { name, .. } => GENERATION_TOOL_NAMES.contains(&name.as_str()),
        SessionMessage::InjectedUser { .. } => false,
    })
}

fn model_output_rejected(provider: &str, error: &AifarmDialogError) -> CompletionError {
    Box::new(ProviderError::new(
        provider,
        FailureReason::ModelOutputRejected,
        error.to_string(),
    ))
}

fn extract_final_answer(
    response: &Value,
    guard: &ReplyLeakGuard,
) -> Result<String, AifarmDialogError> {
    let content = first_choice_content(response)?;
    let content = legacy_final_response_answer(&content).unwrap_or(content);
    match openplotva_dialog::finalize_dialog_reply_with_guard(&content, guard) {
        openplotva_dialog::DialogReplyOutcome::Reply(answer) => Ok(answer),
        openplotva_dialog::DialogReplyOutcome::Suppressed(reason) => {
            Err(final_answer_error_from_suppression(reason))
        }
    }
}

fn final_answer_error_from_suppression(
    reason: openplotva_dialog::DialogReplySuppression,
) -> AifarmDialogError {
    use openplotva_dialog::DialogReplySuppression as Suppression;
    match reason {
        Suppression::ContextLeak | Suppression::TranscriptLeak => {
            AifarmDialogError::FinalAnswerContextLeak
        }
        Suppression::PromptLeak => AifarmDialogError::FinalAnswerPromptLeak,
        Suppression::Pathological(reason) => AifarmDialogError::FinalAnswerPathological(reason),
        Suppression::Empty | Suppression::ProtocolOnly | Suppression::ReasoningLeak => {
            AifarmDialogError::FinalAnswerProtocolOnly
        }
    }
}

// Text that reaches the chat next to tool calls (the announcement and every
// `send_message` body) is held to the same leak rules as a final answer.
/// The content a model wrote next to native `react_to_message` calls, finalized like a
/// reply; empty when nothing deliverable remains.
fn reply_beside_native_reaction(response: &Value, guard: &ReplyLeakGuard) -> String {
    let content = first_choice_message_value(response)
        .ok()
        .and_then(|message| message.get("content"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    if content.trim().is_empty() {
        return String::new();
    }
    match openplotva_dialog::finalize_dialog_reply_with_guard(content, guard) {
        openplotva_dialog::DialogReplyOutcome::Reply(answer) => answer,
        openplotva_dialog::DialogReplyOutcome::Suppressed(_) => String::new(),
    }
}

fn sanitize_tool_step_text(
    guard: &ReplyLeakGuard,
    text: &mut String,
    steps: &mut [PendingToolStep],
) -> Option<CompletionError> {
    let bodies = steps
        .iter_mut()
        .filter(|pending| pending.step.step == STEP_SEND_MESSAGE)
        .map(|pending| &mut pending.step.text);
    for candidate in std::iter::once(text)
        .chain(bodies)
        .filter(|text| !text.trim().is_empty())
    {
        match openplotva_dialog::finalize_dialog_reply_with_guard(candidate, guard) {
            openplotva_dialog::DialogReplyOutcome::Reply(answer) => *candidate = answer,
            openplotva_dialog::DialogReplyOutcome::Suppressed(reason) => {
                return Some(tool_protocol_completion_error(format!(
                    "assistant text beside tool calls rejected: {reason:?}"
                )));
            }
        }
    }
    None
}

fn first_choice_content(response: &Value) -> Result<String, AifarmDialogError> {
    let message = first_choice_message_value(response)?;
    let content = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned();
    if !content.is_empty() && first_choice_finish_reason(response).eq_ignore_ascii_case("length") {
        return Err(AifarmDialogError::OutputBudgetExhausted {
            output_chars: content.chars().count(),
        });
    }
    if content.is_empty() {
        // Reasoning output must never be promoted into the answer, but a
        // reasoning-only completion is a budget problem, not a protocol one:
        // classify it so retries reselect a backend with headroom.
        let reasoning_chars = first_choice_reasoning_len(message);
        if reasoning_chars > 0
            || first_choice_finish_reason(response).eq_ignore_ascii_case("length")
        {
            return Err(AifarmDialogError::ReasoningBudgetExhausted { reasoning_chars });
        }
        return Err(AifarmDialogError::Response(
            "chat completion returned empty final text".to_owned(),
        ));
    }
    Ok(content)
}

fn first_choice_structured_content(response: &Value) -> Result<String, AifarmDialogError> {
    let message = first_choice_message_value(response)?;
    let content = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    if !content.is_empty() {
        return first_choice_content(response);
    }

    let tool_calls = message.get("tool_calls").and_then(Value::as_array);
    if let Some([tool_call]) = tool_calls.map(Vec::as_slice) {
        let arguments = tool_call
            .get("function")
            .and_then(|function| function.get("arguments"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if !arguments.is_empty() {
            return Ok(arguments.to_owned());
        }
    }

    first_choice_content(response)
}

fn first_choice_reasoning_len(message: &Value) -> usize {
    ["reasoning_content", "reasoning"]
        .iter()
        .filter_map(|key| message.get(key).and_then(Value::as_str))
        .map(|text| text.trim().len())
        .max()
        .unwrap_or(0)
}

fn first_choice_finish_reason(response: &Value) -> &str {
    response
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or_default()
}

fn first_choice_message_value(response: &Value) -> Result<&Value, AifarmDialogError> {
    let Some(choices) = response.get("choices").and_then(Value::as_array) else {
        return Err(AifarmDialogError::Response(
            "chat completion returned no choices".to_owned(),
        ));
    };
    let Some(choice) = choices.first() else {
        return Err(AifarmDialogError::Response(
            "chat completion returned no choices".to_owned(),
        ));
    };
    choice.get("message").ok_or_else(|| {
        AifarmDialogError::Response("chat completion returned no message".to_owned())
    })
}

fn decode_memory_extraction_output(
    response: &Value,
    payload: &str,
) -> Result<ExtractOutput, AifarmMemoryExtractorError> {
    let content = first_choice_structured_content(response)
        .map_err(|err| AifarmMemoryExtractorError::Response(err.to_string()))?;
    let mut out = decode_extraction_json(&content)?;
    if out.input_tokens == 0 {
        out.input_tokens = response
            .get("usage")
            .and_then(|usage| usage.get("prompt_tokens"))
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok())
            .unwrap_or_default();
    }
    if out.output_tokens == 0 {
        out.output_tokens = response
            .get("usage")
            .and_then(|usage| usage.get("completion_tokens"))
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok())
            .unwrap_or_default();
    }
    if out.input_tokens == 0 {
        out.input_tokens = estimate_memory_tokens(payload);
    }
    if out.output_tokens == 0 {
        out.output_tokens = estimate_memory_tokens(&content);
    }
    Ok(out)
}

fn subject_merge_response_format() -> Value {
    json!({
        "type": "json_schema",
        "json_schema": {
            "name": "memory_subject_merge",
            "schema": subject_merge_response_schema(),
        },
    })
}

fn subject_merge_response_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["decisions", "survivors"],
        "properties": {
            "decisions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["index", "reason", "action"],
                    "properties": {
                        "index": {"type": "integer"},
                        "reason": {"type": "string"},
                        "action": {"type": "string", "enum": ["keep", "cluster_with", "demote"]},
                        "survivor_index": {"type": "integer"},
                    },
                },
            },
            "survivors": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["survivor_index", "merged_fact_text"],
                    "properties": {
                        "survivor_index": {"type": "integer"},
                        "merged_fact_text": {"type": "string"},
                    },
                },
            },
        },
    })
}

fn candidate_resolution_response_format() -> Value {
    json!({
        "type": "json_schema",
        "json_schema": {
            "name": "memory_resolution",
            "schema": candidate_resolution_response_schema(),
        },
    })
}

fn candidate_resolution_response_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["decisions"],
        "properties": {
            "decisions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["candidate_index", "reason", "action"],
                    "properties": {
                        "candidate_index": {"type": "integer"},
                        "reason": {"type": "string"},
                        "action": {
                            "type": "string",
                            "enum": ["add", "reinforce", "update", "supersede", "competing"],
                        },
                        "card_index": {"type": "integer"},
                        "new_fact_text": {"type": "string"},
                    },
                },
            },
        },
    })
}

fn memory_extraction_response_format() -> Value {
    json!({
        "type": "json_schema",
        "json_schema": {
            "name": "memory_extraction",
            "schema": memory_extraction_response_schema(),
        },
    })
}

fn memory_extraction_response_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": [
            "episode_summary",
            "topics",
            "participants",
            "candidate_cards",
            "resolutions",
            "links",
        ],
        "properties": {
            "episode_summary": {"type": "string"},
            "topics": {
                "type": "array",
                "items": {"type": "string"},
            },
            "participants": {
                "type": "array",
                "items": {"type": "string"},
            },
            "candidate_cards": {
                "type": "array",
                "items": memory_candidate_card_schema(),
            },
            "resolutions": {
                "type": "array",
                "items": memory_resolution_schema(),
            },
            "links": {
                "type": "array",
                "items": memory_link_schema(),
            },
        },
    })
}

fn memory_candidate_card_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": [
            "evidence_quote",
            "why_durable",
            "scope_type",
            "card_type",
            "durability",
            "subject",
            "predicate",
            "object",
            "fact_text",
            "confidence",
            "salience",
            "source_message_ids",
        ],
        "properties": {
            "evidence_quote": {"type": "string"},
            "why_durable": {"type": "string"},
            "scope_type": {"type": "string", "enum": ["chat", "thread", "user"]},
            "user_id": {"type": "integer"},
            "card_type": {
                "type": "string",
                "enum": [
                    "preference",
                    "identity",
                    "project",
                    "decision",
                    "relationship",
                    "recurring_topic",
                    "joke",
                    "warning",
                    "technical_fact",
                    "event",
                ],
            },
            "durability": {"type": "string", "enum": ["permanent", "long", "short", "ephemeral"]},
            "subject": {"type": "string"},
            "predicate": {"type": "string"},
            "object": {"type": "string"},
            "fact_text": {"type": "string"},
            "confidence": {"type": "number"},
            "salience": {"type": "number"},
            "portable": {"type": "boolean"},
            "source_message_ids": {
                "type": "array",
                "items": {"type": "integer"},
            },
        },
    })
}

fn memory_resolution_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["old_card_id", "reason", "decision"],
        "properties": {
            "old_card_id": {"type": "integer"},
            "reason": {"type": "string"},
            "decision": {
                "type": "string",
                "enum": ["reinforce", "update", "merge", "supersede", "competing", "demote"],
            },
            "into_card_id": {"type": "integer"},
            "new_fact_text": {"type": "string"},
            "conflict_score": {"type": "number"},
        },
    })
}

fn memory_link_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["from_fact_text", "to_fact_text", "relation", "confidence"],
        "properties": {
            "from_fact_text": {"type": "string"},
            "to_fact_text": {"type": "string"},
            "relation": {"type": "string"},
            "confidence": {"type": "number"},
        },
    })
}

fn legacy_final_response_answer(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() || !raw.starts_with('{') {
        return None;
    }
    let decoded = decode_plotva_final_response_with_salvage(raw).ok()?;
    decoded
        .step
        .trim()
        .eq_ignore_ascii_case("final_response")
        .then(|| decoded.answer.trim().to_owned())
}

fn is_retryable_final_answer_error(err: &AifarmDialogError) -> bool {
    matches!(
        err,
        AifarmDialogError::FinalAnswerContextLeak
            | AifarmDialogError::FinalAnswerPromptLeak
            | AifarmDialogError::FinalAnswerProtocolOnly
            | AifarmDialogError::FinalAnswerPathological(_)
            | AifarmDialogError::FinalAnswerRepeatsOpening
            | AifarmDialogError::FinalAnswerUnexecutedAction
            | AifarmDialogError::ReasoningBudgetExhausted { .. }
            | AifarmDialogError::OutputBudgetExhausted { .. }
    )
}

fn canonical_provider_name(provider: &str) -> String {
    let provider = provider.trim();
    if provider.eq_ignore_ascii_case(PROVIDER_AIFARM) {
        PROVIDER_AIFARM.to_owned()
    } else if provider.eq_ignore_ascii_case(PROVIDER_NVIDIA) {
        PROVIDER_NVIDIA.to_owned()
    } else if provider.eq_ignore_ascii_case(PROVIDER_VMLX) {
        PROVIDER_VMLX.to_owned()
    } else {
        provider.to_lowercase()
    }
}

fn emit_status(on_status: &mut (dyn FnMut(StatusUpdate) + Send), status: StatusUpdate) {
    if status.status.trim().is_empty() {
        return;
    }
    on_status(status);
}

fn nonzero_duration(value: StdDuration, fallback: StdDuration) -> StdDuration {
    if value.is_zero() { fallback } else { value }
}

fn generated_dialog_job_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or_default();
    format!("dialog-{nanos}")
}

fn default_string(value: &str, fallback: &str) -> String {
    if value.trim().is_empty() {
        fallback.to_owned()
    } else {
        value.to_owned()
    }
}

fn clamp_penalty(value: f64, fallback: f64) -> f64 {
    if value.is_finite() {
        value.clamp(-2.0, 2.0)
    } else {
        fallback
    }
}

fn default_duration(value: StdDuration, fallback: StdDuration) -> StdDuration {
    if value.is_zero() { fallback } else { value }
}

/// Discovery caps `/v1/jobs/sync` and long-poll result waits at two minutes.
const DISCOVERY_MAX_RESULT_WAIT: StdDuration = StdDuration::from_secs(120);
/// A long-poll answer faster than this means the server ignored `wait_ms`.
const DISCOVERY_LONG_POLL_MIN_HOLD: StdDuration = StdDuration::from_millis(50);

fn discovery_result_wait(cfg: &AifarmClientConfig) -> StdDuration {
    nonzero_duration(cfg.task_timeout, StdDuration::from_secs(12 * 60))
        .min(DISCOVERY_MAX_RESULT_WAIT)
}

fn duration_ms(value: StdDuration) -> i32 {
    if value.is_zero() {
        return 0;
    }
    let ms = value.as_millis();
    if ms == 0 { 1 } else { saturating_i32(ms) }
}

fn timeout_ms(value: StdDuration) -> i32 {
    if value.is_zero() {
        return DEFAULT_TIMEOUT_MS;
    }
    let ms = value.as_millis();
    if ms == 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        saturating_i32(ms)
    }
}

fn saturating_i32(value: u128) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

#[must_use]
pub fn build_runtime_context(input: &DialogInput) -> String {
    let mut out = String::new();
    out.push_str("<chat_context>\n");
    let requested_tool = input.message.meta.requested_tool.as_str();
    if !input.disable_tools
        && matches!(
            requested_tool,
            "draw_image" | "draw_api" | "generate_song" | "make_video" | "make_movie"
        )
    {
        write_text_element(
            &mut out,
            "explicit_tool_request",
            &format!(
                "The current user explicitly requested {requested_tool}. Execute this action through the tool; a text description or promise does not fulfill it. A recorded tool result fulfills the request, including an actual failure."
            ),
        );
    }
    write_text_element(
        &mut out,
        "bot_name",
        &fallback_string(&input.context.bot_name, "Plotva"),
    );
    if let Some(thread_id) = input.context.thread_id.filter(|thread_id| *thread_id != 0) {
        write_int_element(&mut out, "  ", "thread_id", i64::from(thread_id));
    }
    write_text_element(
        &mut out,
        "chat_title",
        &fallback_string(&input.context.chat_title, "private chat"),
    );
    write_text_element(
        &mut out,
        "current_user",
        &fallback_string(&input.user.full_name, "unknown"),
    );
    write_int_element(&mut out, "  ", "current_user_id", input.user.id);
    write_text_element(
        &mut out,
        "locale",
        &fallback_string(&input.context.locale, "ru"),
    );
    if let Some(current_datetime) = input.timestamp.or(input.message.timestamp) {
        write_text_element(
            &mut out,
            "current_datetime_utc",
            &format_timestamp(current_datetime),
        );
    }
    let raw_mood = fallback_string(&input.persona.mood, "neutral");
    write_text_element(&mut out, "mood", &format_mood_instruction(&raw_mood));
    let profanity_note = if !input.persona.profanity {
        "Без мата и грубых ругательств — оставайся живой и острой, но без обсценной лексики."
    } else if raw_mood.eq_ignore_ascii_case("explicit_raw") {
        "Мат и жёсткие выражения разрешены и естественны к месту."
    } else {
        "Допустимы разговорная резкость и мат к месту."
    };
    write_text_element(&mut out, "profanity", profanity_note);
    write_runtime_persona(&mut out, input);
    let shield = input.shield_context.trim();
    if !shield.is_empty() {
        out.push_str("  ");
        out.push_str(shield);
        out.push('\n');
    }
    write_reference_context(&mut out, &input.reference_context);
    out.push_str("</chat_context>\n");
    out.trim().to_owned()
}

fn write_runtime_persona(out: &mut String, input: &DialogInput) {
    let custom = input.persona.custom_persona.trim();
    if !custom.is_empty() {
        write_text_element(out, "custom_persona", custom);
        return;
    }
    let Some(persona) = input.persona.persona.as_ref() else {
        return;
    };
    write_daily_persona_accent(out, persona);
}

fn format_mood_instruction(mood: &str) -> String {
    let trimmed = mood.trim();
    if trimmed.eq_ignore_ascii_case("explicit_raw") {
        return "Дерзкий режим: бей коротко, едко и прямо в лоб — как острый на язык завсегдатай в чате. Сухой стёб, подколы за противоречия и глупости, чёрный юмор, никакого политеса, сочувственного тона, поучений и вежливых оговорок. На короткий выпад отвечай одной хлёсткой фразой.".to_owned();
    }
    if trimmed.eq_ignore_ascii_case("friendly") {
        return "Тёплый режим: общайся по-свойски, легко и живо, как близкий друг в чате. Нормально подшутить и поддержать, без слащавости, дежурных комплиментов и канцелярита.".to_owned();
    }
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("neutral") {
        return "Обычный живой режим: общайся свободно и на равных, как обычный человек из чата — с иронией, своим мнением и без официоза, вежливых обёрток и энциклопедического тона.".to_owned();
    }
    trimmed.to_owned()
}

fn write_daily_persona_accent(out: &mut String, persona: &openplotva_dialog::DailyPersona) {
    let name = persona.name.trim();
    // Surface the speech-style `tone` as the accent, not the behavioural `boundaries`:
    // tone distinguishes the day with a lively vocal tint, whereas boundaries reads as
    // "what the character does" and pushes theatrical role-play into the answer itself.
    let accent = persona.tone.trim();
    if name.is_empty() && accent.is_empty() {
        return;
    }

    out.push_str("  <daily_persona_accent>\n");
    out.push_str("    ");
    write_inline_text_element(
        out,
        "instruction",
        "Лёгкий оттенок интонации и манеры речи поверх обычного голоса Плотвы. Не переводи тему разговора на лор, профессию или реквизит персонажа и не вставляй штампы насильно; если к теме не клеится — отвечай просто своим живым голосом.",
    );
    out.push('\n');
    if !name.is_empty() {
        out.push_str("    ");
        write_inline_text_element(out, "name", name);
        out.push('\n');
    }
    if !accent.is_empty() {
        out.push_str("    ");
        write_inline_text_element(out, "accent", accent);
        out.push('\n');
    }
    out.push_str("  </daily_persona_accent>\n");
}

fn write_reference_context(out: &mut String, chunks: &[String]) {
    if chunks.is_empty() {
        return;
    }
    out.push_str("  <reference_context>\n");
    for (idx, chunk) in chunks.iter().enumerate() {
        let chunk = chunk.trim();
        if chunk.is_empty() {
            continue;
        }
        out.push_str("    <chunk index=\"");
        let _ = write!(out, "{}", idx + 1);
        out.push_str("\">");
        out.push_str(&xml_text(chunk));
        out.push_str("</chunk>\n");
    }
    out.push_str("  </reference_context>\n");
}

#[must_use]
pub fn build_session_history_with_limit(
    input: &DialogInput,
    max_history: usize,
) -> Vec<HistoryMessage> {
    let history_limit = input.llm_history_limit(max_history);
    let thread_id = input.context.thread_id.unwrap_or_default();
    let selected = select_llm_history_messages_for_context(
        &input.history,
        history_limit,
        input.message.id,
        thread_id,
    );
    let mut history = Vec::with_capacity(selected.len() + 1);
    for turn in clone_history_messages(&selected) {
        if turn
            .tool_call
            .as_ref()
            .is_some_and(|tool_call| is_dialog_history_noise_tool_call_name(&tool_call.name))
        {
            continue;
        }
        history.push(turn);
    }
    cap_stored_tool_outputs(&mut history);
    history.push(HistoryMessage {
        role: ROLE_USER.to_owned(),
        kind: MESSAGE_KIND_TEXT.to_owned(),
        name: input.user.full_name.trim().to_owned(),
        text: input.message.text.clone(),
        original_text: input.message.original_text.clone(),
        timestamp: input.message.timestamp,
        message_id: input.message.id,
        thread_id,
        user_id: input.user.id,
        reply_to_id: input.message.reply_to_id,
        reply_to_name: input.message.reply_to_name.clone(),
        meta: input.message.meta.clone(),
        ..HistoryMessage::default()
    });
    history
}

/// Stored tool outputs re-enter every later prompt while their message stays in
/// the history window, and the window counts visible messages, not tool results.
/// One turn with a dozen web searches once kept a chat over the model context
/// until the window slid past it, so stored outputs share a character budget,
/// newest first.
const STORED_TOOL_OUTPUT_MAX_CHARS: usize = 3_000;
const STORED_TOOL_OUTPUTS_TOTAL_MAX_CHARS: usize = 12_000;

fn cap_stored_tool_outputs(history: &mut [HistoryMessage]) {
    let mut total_remaining = STORED_TOOL_OUTPUTS_TOTAL_MAX_CHARS;
    for tool_call in history
        .iter_mut()
        .rev()
        .filter_map(|turn| turn.tool_call.as_mut())
    {
        if total_remaining == 0 {
            tool_call.output = None;
            continue;
        }
        let Some(output) = tool_call.output.as_mut() else {
            continue;
        };
        let budget = STORED_TOOL_OUTPUT_MAX_CHARS.min(total_remaining);
        let mut lengths = Vec::new();
        collect_json_string_lengths(output, &mut lengths);
        let cap = fair_string_cap(lengths, budget);
        let kept = cap_json_strings(output, cap);
        total_remaining -= if cap == usize::MAX { kept } else { budget };
    }
}

fn collect_json_string_lengths(value: &Value, lengths: &mut Vec<usize>) {
    match value {
        Value::String(text) => lengths.push(text.chars().count()),
        Value::Array(items) => items
            .iter()
            .for_each(|item| collect_json_string_lengths(item, lengths)),
        Value::Object(fields) => fields
            .values()
            .for_each(|field| collect_json_string_lengths(field, lengths)),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// Largest per-string length that keeps the strings within `budget`, so short
/// fields such as a status or a query stay whole and only long ones are cut.
fn fair_string_cap(mut lengths: Vec<usize>, budget: usize) -> usize {
    lengths.sort_unstable();
    let mut remaining = budget;
    let count = lengths.len();
    for (index, length) in lengths.into_iter().enumerate() {
        let share = remaining / (count - index);
        if length > share {
            return share;
        }
        remaining -= length;
    }
    usize::MAX
}

fn cap_json_strings(value: &mut Value, cap: usize) -> usize {
    match value {
        Value::String(text) => {
            let chars = text.chars().count();
            if chars <= cap {
                return chars;
            }
            let mut kept: String = text.chars().take(cap).collect();
            kept.push('…');
            *text = kept;
            cap
        }
        Value::Array(items) => items
            .iter_mut()
            .map(|item| cap_json_strings(item, cap))
            .sum(),
        Value::Object(fields) => fields
            .values_mut()
            .map(|field| cap_json_strings(field, cap))
            .sum(),
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
    }
}

pub fn build_default_initial_messages(
    input: &DialogInput,
) -> Result<Vec<ChatMessage>, AifarmMessageError> {
    let history = build_session_history_with_limit(input, DEFAULT_CONTEXT_HISTORY_LIMIT);
    build_initial_messages_with_options(input, &history, true)
}

pub fn format_history_message(
    turn: &HistoryMessage,
    is_current: bool,
    images: &[openplotva_dialog::MultimodalImage],
) -> Result<Option<ChatMessage>, AifarmMessageError> {
    format_history_message_with_store(turn, is_current.then_some(""), images, None)
}

/// `current` carries the recent reply openings when `turn` is the message being answered.
fn format_history_message_with_store(
    turn: &HistoryMessage,
    current: Option<&str>,
    images: &[openplotva_dialog::MultimodalImage],
    prompts: Option<&openplotva_prompts::PromptStore>,
) -> Result<Option<ChatMessage>, AifarmMessageError> {
    let is_current = current.is_some();
    let normalized = normalize_history_message(turn.clone());
    match normalized.kind.as_str() {
        MESSAGE_KIND_TOOL_REQUEST => Ok(None),
        MESSAGE_KIND_TOOL_RESPONSE => {
            let content = format_stored_tool_response_message(&normalized)?;
            if content.is_empty() {
                return Ok(None);
            }
            Ok(Some(ChatMessage {
                role: "user".to_owned(),
                content,
                content_parts: Vec::new(),
                ..ChatMessage::default()
            }))
        }
        _ => {
            if normalized.role == ROLE_MODEL {
                let Some(sanitized) = sanitize_assistant_history_turn(normalized) else {
                    return Ok(None);
                };
                let content = sanitized.text.trim().to_owned();
                if content.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(ChatMessage {
                    role: "assistant".to_owned(),
                    content,
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                }));
            }
            let content = format_turn(&normalized, current, prompts)?;
            let content_parts = if is_current {
                multimodal_content_parts(&content, images)
            } else {
                Vec::new()
            };
            Ok(Some(ChatMessage {
                role: "user".to_owned(),
                content,
                content_parts,
                ..ChatMessage::default()
            }))
        }
    }
}

fn multimodal_content_parts(
    text: &str,
    images: &[openplotva_dialog::MultimodalImage],
) -> Vec<ChatContentPart> {
    if images.is_empty() {
        return Vec::new();
    }
    let mut parts = Vec::with_capacity(images.len() + 1);
    for image in images {
        let data_url = image.data_url.trim();
        if data_url.is_empty() {
            continue;
        }
        parts.push(ChatContentPart {
            part_type: "image_url".to_owned(),
            text: String::new(),
            image_url: Some(ChatImageUrlPart {
                url: data_url.to_owned(),
                detail: "auto".to_owned(),
            }),
            video_url: None,
            cache_control: None,
        });
    }
    if parts.is_empty() {
        return Vec::new();
    }
    parts.push(ChatContentPart {
        part_type: "text".to_owned(),
        text: text.trim().to_owned(),
        image_url: None,
        video_url: None,
        cache_control: None,
    });
    parts
}

fn sanitize_assistant_history_turn(mut turn: HistoryMessage) -> Option<HistoryMessage> {
    let text = openplotva_dialog::sanitize_assistant_text(&turn.text);
    let original_text = openplotva_dialog::sanitize_assistant_text(&turn.original_text);
    if text.residual_protocol || original_text.residual_protocol {
        return None;
    }
    turn.text = text.text;
    turn.original_text = original_text.text;
    if turn.text.trim().is_empty() && turn.original_text.trim().is_empty() {
        return None;
    }
    Some(turn)
}

fn format_turn(
    turn: &HistoryMessage,
    current: Option<&str>,
    prompts: Option<&openplotva_prompts::PromptStore>,
) -> Result<String, AifarmMessageError> {
    let message = format_message_body(turn);
    if message.is_empty() {
        return Ok(String::new());
    }
    let Some(recent_openings) = current else {
        return Ok(message);
    };
    let data = json!({ "message": message, "recent_openings": recent_openings });
    let rendered = match prompts {
        Some(prompts) => prompts.render("aifarm/last_message_wrapper", &data)?,
        None => openplotva_prompts::render("aifarm/last_message_wrapper", &data)?,
    };
    Ok(rendered.trim().to_owned())
}

fn format_stored_tool_response_message(
    turn: &HistoryMessage,
) -> Result<String, AifarmMessageError> {
    let Some(tool_call) = turn.tool_call.as_ref() else {
        return Ok(String::new());
    };
    let name = tool_call.name.trim();
    if name.is_empty() {
        return Ok(String::new());
    }
    let mut payload = serde_json::Map::new();
    payload.insert("tool".to_owned(), Value::String(name.to_owned()));
    if !tool_call.r#ref.trim().is_empty() {
        payload.insert(
            "ref".to_owned(),
            Value::String(tool_call.r#ref.trim().to_owned()),
        );
    }
    // The script is the artifact the model edits on a follow-up request.
    if name == openplotva_dialog::STEP_RUN_PYTHON
        && let Some(code) = tool_call
            .input
            .as_ref()
            .and_then(|input| input.get("code"))
            .and_then(Value::as_str)
            .filter(|code| !code.trim().is_empty())
    {
        payload.insert("code".to_owned(), Value::String(code.to_owned()));
    }
    if let Some(output) = tool_call.output.clone() {
        payload.insert("output".to_owned(), output);
    }
    let encoded = serde_json::to_string(&payload)?;

    let mut out = String::new();
    out.push_str("<tool_result name=\"");
    out.push_str(&xml_attr(name));
    out.push('"');
    if !tool_call.r#ref.trim().is_empty() {
        out.push_str(" ref=\"");
        out.push_str(&xml_attr(&tool_call.r#ref));
        out.push('"');
    }
    out.push_str(">\n  <output>");
    out.push_str(&xml_text(&encoded));
    out.push_str("</output>\n</tool_result>");
    Ok(out)
}

#[must_use]
pub fn format_message_body(turn: &HistoryMessage) -> String {
    let mut out = String::new();
    write_compact_header(&mut out, turn);
    write_compact_speaker(&mut out, turn);
    out.push(':');
    write_compact_content(&mut out, turn);
    out.trim().to_owned()
}

fn write_compact_header(out: &mut String, turn: &HistoryMessage) {
    let mut header = Vec::new();
    if turn.message_id != 0 {
        header.push(format!("#{}", turn.message_id));
    }
    if turn.thread_id != 0 {
        header.push(format!("thread:{}", turn.thread_id));
    }
    if let Some(timestamp) = turn.timestamp {
        header.push(format_compact_timestamp(timestamp));
    }
    if turn.reply_to_id != 0 || !turn.reply_to_name.trim().is_empty() {
        let mut reply = String::from("↩");
        if turn.reply_to_id != 0 {
            let _ = write!(reply, " #{}", turn.reply_to_id);
        }
        let reply_user = turn.reply_to_name.trim();
        if !reply_user.is_empty() {
            reply.push(' ');
            reply.push_str(reply_user);
        }
        header.push(reply);
    }
    if !header.is_empty() {
        out.push('[');
        out.push_str(&header.join(" "));
        out.push_str("] ");
    }
}

fn write_compact_speaker(out: &mut String, turn: &HistoryMessage) {
    let is_bot = turn.role == ROLE_MODEL;
    let name = turn.name.trim();
    if name.is_empty() {
        out.push_str(if is_bot { "Плотва" } else { "user" });
    } else {
        out.push_str(name);
    }

    if is_bot {
        out.push_str(" (ты)");
        return;
    }

    let mut details = Vec::new();
    let username = turn.meta.sender_username.trim().trim_start_matches('@');
    if !username.is_empty() {
        details.push(format!("@{username}"));
    }
    if turn.user_id != 0 {
        details.push(format!("uid:{}", turn.user_id));
    }
    let sender_type = turn.meta.sender_type.trim();
    if !sender_type.is_empty() && sender_type != "user" {
        details.push(format!("type:{sender_type}"));
    }
    if !details.is_empty() {
        out.push_str(" (");
        out.push_str(&details.join(", "));
        out.push(')');
    }
}

fn write_compact_content(out: &mut String, turn: &HistoryMessage) {
    let trimmed_text = turn.text.trim();
    let trimmed_original = turn.original_text.trim();
    let annotation = turn.meta.annotation.trim();
    let vision = turn.meta.vision_description.trim();

    let mut has_inline = false;
    if !trimmed_text.is_empty() {
        out.push(' ');
        out.push_str(trimmed_text);
        has_inline = true;
    }
    if !annotation.is_empty() {
        out.push_str(" [note: ");
        out.push_str(annotation);
        out.push(']');
        has_inline = true;
    }
    if !turn.meta.attachments.is_empty() {
        let mut media_index = 0;
        for attachment in &turn.meta.attachments {
            out.push(' ');
            media_index = write_compact_attachment(out, turn.message_id, media_index, attachment);
        }
        has_inline = true;
    }
    if !trimmed_original.is_empty() && trimmed_original != trimmed_text {
        out.push_str("\n  [original: ");
        out.push_str(trimmed_original);
        out.push(']');
        has_inline = true;
    }
    if !vision.is_empty() {
        out.push_str("\n  [vision: ");
        out.push_str(vision);
        out.push(']');
        has_inline = true;
    }
    if !has_inline {
        let msg_type = turn.meta.message_type.trim();
        if !msg_type.is_empty() && msg_type != "text" {
            out.push_str(" [");
            out.push_str(msg_type);
            out.push(']');
        } else {
            out.push_str(" [empty]");
        }
    }
}

fn write_compact_attachment(
    out: &mut String,
    message_id: i32,
    mut media_index: i32,
    attachment: &ChatAttachment,
) -> i32 {
    let kind = attachment.kind.trim();
    let label = if kind.is_empty() { "file" } else { kind };
    out.push('[');
    out.push_str(label);

    let file_unique_id = attachment.file_unique_id.trim();
    if !file_unique_id.is_empty() {
        if matches!(
            kind.to_ascii_lowercase().as_str(),
            "image" | "video" | "animation" | "video_note"
        ) {
            media_index += 1;
            if message_id > 0 {
                out.push_str(" file_id=");
                write_vision_attachment_handle(out, message_id, kind, media_index);
            }
            out.push_str(" file_unique_id=");
            out.push_str(file_unique_id);
        } else {
            out.push_str(" file_id=");
            out.push_str(file_unique_id);
        }
    }
    if !attachment.source.trim().is_empty() {
        out.push_str(" source=");
        out.push_str(attachment.source.trim());
    }
    if !attachment.media_group_id.trim().is_empty() {
        out.push_str(" media_group_id=");
        out.push_str(attachment.media_group_id.trim());
    }
    if !attachment.content.trim().is_empty() {
        out.push_str(" content=");
        out.push_str(attachment.content.trim());
    }
    out.push(']');
    media_index
}

fn format_compact_timestamp(timestamp: OffsetDateTime) -> String {
    let utc = timestamp.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}",
        utc.year(),
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute()
    )
}

fn fallback_string(value: &str, fallback: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        fallback.to_owned()
    } else {
        value.to_owned()
    }
}

fn xml_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.trim().chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_attr(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.trim().chars() {
        match ch {
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            _ => out.push(ch),
        }
    }
    out
}

fn write_text_element(out: &mut String, name: &str, value: &str) {
    out.push_str("  ");
    write_inline_text_element(out, name, value);
    out.push('\n');
}

fn write_int_element(out: &mut String, indent: &str, name: &str, value: i64) {
    out.push_str(indent);
    out.push('<');
    out.push_str(name);
    out.push('>');
    let _ = write!(out, "{value}");
    out.push_str("</");
    out.push_str(name);
    out.push_str(">\n");
}

fn write_inline_text_element(out: &mut String, name: &str, value: &str) {
    out.push('<');
    out.push_str(name);
    out.push('>');
    out.push_str(&xml_text(value));
    out.push_str("</");
    out.push_str(name);
    out.push('>');
}

fn write_vision_attachment_handle(out: &mut String, message_id: i32, kind: &str, index: i32) {
    out.push_str("message_");
    let _ = write!(out, "{message_id}");
    out.push('_');
    out.push_str(&kind.trim().to_ascii_lowercase());
    out.push('_');
    let _ = write!(out, "{index}");
}

fn format_timestamp(timestamp: OffsetDateTime) -> String {
    timestamp
        .to_offset(time::UtcOffset::UTC)
        .format(&Rfc3339)
        .unwrap_or_else(|_| timestamp.unix_timestamp().to_string())
}

fn normalize_relative_chat_completions_url(value: &str) -> String {
    let trimmed_path = value.trim_end_matches('/');
    if trimmed_path.ends_with("/chat/completions") {
        return trimmed_path.to_owned();
    }
    format!("{trimmed_path}/chat/completions")
}

fn parse_response_error_value(value: &Value) -> Option<String> {
    let object = value.as_object()?;
    for key in ["message", "error", "detail", "code"] {
        let Some(value) = object.get(key) else {
            continue;
        };
        match value {
            Value::String(text) if !text.trim().is_empty() => {
                return Some(text.trim().to_owned());
            }
            Value::Object(_) => {
                if let Some(message) = parse_response_error_value(value) {
                    return Some(message);
                }
            }
            _ => {}
        }
    }
    None
}

fn direct_request_id_from_value(value: &Value) -> Option<String> {
    let object = value.as_object()?;
    for key in ["requestId", "request_id", "id"] {
        let Some(Value::String(value)) = object.get(key) else {
            continue;
        };
        let value = value.trim();
        if !value.is_empty() {
            return Some(value.to_owned());
        }
    }
    None
}

fn contains_any_ascii_fold(haystack: &str, needles: &[&str]) -> bool {
    needles
        .iter()
        .copied()
        .any(|needle| contains_ascii_fold(haystack, needle))
}

fn contains_ascii_fold(haystack: &str, needle: &str) -> bool {
    let haystack = haystack.as_bytes();
    let needle = needle.as_bytes();
    if needle.is_empty() {
        return true;
    }
    if haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn is_zero_i32(value: &i32) -> bool {
    *value == 0
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        fs,
        sync::{Arc, Mutex, MutexGuard},
        time::SystemTime,
    };

    use serde_json::json;
    use time::{Duration, Month, OffsetDateTime};

    use super::*;
    use openplotva_core::{ChatAttachment, SENDER_TYPE_USER, ToolCall};
    use openplotva_dialog::{
        DailyPersona, DialogContext, DialogMessage, DialogUser, DrawRequest, HistorySearchRequest,
        HistorySummaryRequest, Persona, ROLE_TOOL, RatesRequest, SESSION_REACT_TO_MESSAGE_SPEC,
        STEP_CHAT_HISTORY_SUMMARY, STEP_CURRENCY_RATES, STEP_DRAW_IMAGE, STEP_HISTORY_SEARCH,
        STEP_REACT_TO_MESSAGE, STEP_SEND_MESSAGE, STEP_UNDERSTAND_MEDIA, STEP_WEB_SEARCH,
        TOOL_RESULT_STATUS_OK, ToolResult, VisionRequest,
    };

    fn at(hour: u8, minute: u8) -> OffsetDateTime {
        time::Date::from_calendar_date(2026, Month::May, 1)
            .expect("date")
            .with_hms(hour, minute, 0)
            .expect("time")
            .assume_utc()
    }

    fn base_input() -> DialogInput {
        DialogInput {
            context: DialogContext {
                bot_name: "Plotva".to_owned(),
                locale: "ru".to_owned(),
                ..DialogContext::default()
            },
            user: DialogUser {
                id: 42,
                full_name: "Alice".to_owned(),
            },
            ..DialogInput::default()
        }
    }

    fn prompt_store_with(files: &[(&str, &str)]) -> Arc<openplotva_prompts::PromptStore> {
        static NEXT_DIRECTORY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let directory_id = NEXT_DIRECTORY.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "openplotva-aifarm-prompts-{}-{nonce}-{directory_id}",
            std::process::id()
        ));
        fs::create_dir_all(&root).expect("create prompt root");
        for (name, source) in files {
            let path = root.join(name);
            fs::create_dir_all(path.parent().expect("prompt parent"))
                .expect("create prompt directory");
            fs::write(path, source).expect("write prompt");
        }
        let store =
            openplotva_prompts::PromptStore::from_root(&root).expect("compile prompt store");
        fs::remove_dir_all(root).expect("remove prompt root");
        Arc::new(store)
    }

    fn completion_text(result: &CompletionResult) -> Option<&str> {
        result
            .response
            .as_ref()?
            .get("choices")?
            .get(0)?
            .get("message")?
            .get("content")?
            .as_str()
    }

    #[derive(Clone, Debug)]
    struct FakeTransport {
        state: Arc<Mutex<FakeTransportState>>,
    }

    #[derive(Debug, Default)]
    struct FakeTransportState {
        requests: Vec<AifarmHttpRequest>,
        responses: VecDeque<Result<AifarmHttpResponse, CompletionError>>,
    }

    impl FakeTransport {
        fn new(responses: Vec<Result<AifarmHttpResponse, CompletionError>>) -> Self {
            Self {
                state: Arc::new(Mutex::new(FakeTransportState {
                    requests: Vec::new(),
                    responses: responses.into(),
                })),
            }
        }

        fn requests(&self) -> Vec<AifarmHttpRequest> {
            self.state().requests.clone()
        }

        fn state(&self) -> MutexGuard<'_, FakeTransportState> {
            match self.state.lock() {
                Ok(state) => state,
                Err(err) => panic!("fake transport state poisoned: {err}"),
            }
        }
    }

    impl AifarmHttpTransport for FakeTransport {
        fn send<'a>(&'a self, request: AifarmHttpRequest) -> AifarmHttpFuture<'a> {
            Box::pin(async move {
                let mut state = self.state();
                state.requests.push(request);
                state.responses.pop_front().unwrap_or_else(|| {
                    Ok(AifarmHttpResponse {
                        status_code: 500,
                        status_text: "Internal Server Error".to_owned(),
                        body: b"unexpected fake transport request".to_vec(),
                        ..AifarmHttpResponse::default()
                    })
                })
            })
        }
    }

    #[derive(Clone, Debug)]
    struct HangingTransport;

    impl AifarmHttpTransport for HangingTransport {
        fn send<'a>(&'a self, _request: AifarmHttpRequest) -> AifarmHttpFuture<'a> {
            Box::pin(std::future::pending())
        }
    }

    #[derive(Clone, Debug)]
    struct RepeatingTransport {
        response: AifarmHttpResponse,
    }

    impl AifarmHttpTransport for RepeatingTransport {
        fn send<'a>(&'a self, _request: AifarmHttpRequest) -> AifarmHttpFuture<'a> {
            let response = self.response.clone();
            Box::pin(async move { Ok(response) })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn direct_dialog_request_times_out_on_the_task_budget_not_the_request_budget() {
        // The synchronous direct POST is the generation call: it must get the
        // task budget (60s + 30s margin here), never the fast request budget.
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                request_timeout: StdDuration::from_secs(5),
                task_timeout: StdDuration::from_secs(60),
                ..AifarmClientConfig::default()
            },
            HangingTransport,
        );
        let mut on_status = |_: StatusUpdate| {};
        let err = client
            .complete(ChatCompletionRequest::default(), &mut on_status)
            .await
            .expect_err("hung transport must time out");
        assert!(err.to_string().contains("timed out after 90s"), "{err}");
        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::ProviderUnavailable)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_sync_submit_is_bounded_by_capacity_result_and_request_budgets() {
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                request_timeout: StdDuration::from_secs(30),
                task_timeout: StdDuration::from_secs(600),
                ..AifarmClientConfig::default()
            },
            HangingTransport,
        );
        let mut on_status = |_: StatusUpdate| {};
        let err = client
            .complete(ChatCompletionRequest::default(), &mut on_status)
            .await
            .expect_err("hung sync submit must time out");
        // Default capacity wait + result wait capped at 120s + the 30s request budget,
        // instead of the 630s task budget the old blocking submit used.
        assert!(err.to_string().contains("timed out after 300s"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_poll_gives_up_on_the_task_budget_once_the_job_runs() {
        let envelope = br#"{"id": "j1", "status": "JOB_STATE_RUNNING"}"#.to_vec();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                task_timeout: StdDuration::from_secs(5),
                poll_interval: StdDuration::from_secs(1),
                capacity_wait: StdDuration::from_secs(60),
                ..AifarmClientConfig::default()
            },
            RepeatingTransport {
                response: AifarmHttpResponse {
                    status_code: 200,
                    status_text: "OK".to_owned(),
                    body: envelope,
                    ..AifarmHttpResponse::default()
                },
            },
        );
        let started = tokio::time::Instant::now();
        let mut on_status = |_: StatusUpdate| {};
        let err = client
            .complete(ChatCompletionRequest::default(), &mut on_status)
            .await
            .expect_err("a job stuck in RUNNING must give up");
        assert!(err.to_string().contains("did not finish"), "{err}");
        // Once the job is running the task budget applies, not the extra
        // capacity/queue allowance.
        assert!(
            started.elapsed() < StdDuration::from_secs(60),
            "gave up after {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn direct_poll_gives_up_at_the_task_timeout() {
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                task_timeout: StdDuration::from_secs(5),
                poll_interval: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            RepeatingTransport {
                response: AifarmHttpResponse {
                    status_code: 202,
                    status_text: "Accepted".to_owned(),
                    headers: [("X-Request-ID".to_owned(), "req-1".to_owned())].into(),
                    body: Vec::new(),
                },
            },
        );
        let mut on_status = |_: StatusUpdate| {};
        let err = client
            .complete(ChatCompletionRequest::default(), &mut on_status)
            .await
            .expect_err("a request stuck on 202 must give up");
        assert!(err.to_string().contains("did not finish"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_wait_gives_up_only_after_the_configured_budget() {
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                capacity_wait: StdDuration::from_secs(3),
                capacity_poll_interval: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            RepeatingTransport {
                response: AifarmHttpResponse {
                    status_code: 503,
                    status_text: "Service Unavailable".to_owned(),
                    body: br#"{"error": "no capacity available"}"#.to_vec(),
                    ..AifarmHttpResponse::default()
                },
            },
        );
        let started = tokio::time::Instant::now();
        let mut queued = 0usize;
        let mut on_status = |update: StatusUpdate| {
            if update.status == STATUS_QUEUED {
                queued += 1;
            }
        };
        let err = client
            .complete(ChatCompletionRequest::default(), &mut on_status)
            .await
            .expect_err("permanent capacity shortage must surface");
        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::CapacityUnavailable)
        );
        assert!(
            started.elapsed() >= StdDuration::from_secs(3),
            "gave up after {:?} without waiting out the capacity budget",
            started.elapsed()
        );
        assert!(
            queued >= 2,
            "expected repeated capacity waits, got {queued}"
        );
    }

    #[derive(Default)]
    struct RecordingObserver(Arc<Mutex<Vec<crate::trace::LlmCallRecord>>>);

    impl crate::trace::LlmCallObserver for RecordingObserver {
        fn observe(&self, record: crate::trace::LlmCallRecord) {
            self.0.lock().expect("observer mutex").push(record);
        }
    }

    #[tokio::test]
    async fn aifarm_complete_emits_trace_record_with_flow_model_and_context() {
        let response = json!({
            "choices": [{"message": {"role": "assistant", "content": "ok"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5}
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response).expect("serialize response"),
            ..AifarmHttpResponse::default()
        })]);
        let probe = transport.clone();
        let sink = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(crate::trace::LlmCallTraceRegistry::new());
        assert!(registry.set(Arc::new(RecordingObserver(Arc::clone(&sink)))));
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                api_key: "token".to_owned(),
                ..AifarmClientConfig::default()
            },
            transport,
        )
        .with_trace_registry(registry);
        let request = ChatCompletionRequest {
            model: "vram.cloud/qwen3.6-27b".to_owned(),
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content_parts: vec![ChatContentPart {
                    part_type: "image_url".to_owned(),
                    text: String::new(),
                    image_url: Some(ChatImageUrlPart {
                        url: "data:image/png;base64,registry-secret".to_owned(),
                        detail: "auto".to_owned(),
                    }),
                    video_url: None,
                    cache_control: None,
                }],
                ..ChatMessage::default()
            }],
            trace: Some(crate::trace::LlmCallTrace {
                context: crate::trace::LlmCallContext {
                    chat_id: -100,
                    user_id: 7,
                    message_id: 77,
                    ..crate::trace::LlmCallContext::default()
                },
                tags: crate::trace::LlmCallTags {
                    provider: "aifarm".to_owned(),
                    source: "aifarm".to_owned(),
                    flow: "dialog".to_owned(),
                    mode: "tools".to_owned(),
                    request_kind: "openai.chat.completions".to_owned(),
                    iteration: 1,
                    docs_chars: 0,
                },
            }),
            ..ChatCompletionRequest::default()
        };
        let mut noop = |_status: StatusUpdate| {};
        let result = client.complete(request, &mut noop).await;
        assert!(result.is_ok(), "complete should succeed: {result:?}");
        let records = sink.lock().expect("sink mutex");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].artifact.flow, "dialog");
        assert_eq!(records[0].artifact.model, "vram.cloud/qwen3.6-27b");
        assert_eq!(records[0].artifact.source, "aifarm");
        assert_eq!(records[0].context.chat_id, -100);
        assert_eq!(records[0].context.user_id, 7);
        assert!(records[0].artifact.error.is_empty());
        let raw_request = records[0]
            .artifact
            .raw_request
            .as_ref()
            .expect("raw request");
        assert_eq!(
            raw_request["messages"][0]["content"][0]["image_url"]["url"],
            "data:<redacted-image>"
        );
        assert!(!raw_request.to_string().contains("registry-secret"));
        let wire = probe.requests();
        let wire_request: Value = serde_json::from_slice(&wire[0].body).expect("wire request JSON");
        assert_eq!(
            wire_request["messages"][0]["content"][0]["image_url"]["url"],
            "data:image/png;base64,registry-secret",
            "trace redaction must not change the provider request"
        );
    }

    #[tokio::test]
    async fn dialog_call_trace_records_semantic_protocol_failure_after_http_success() {
        let response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "<attach_id>1</attach_id>\n<message id=\"1\"><text>copied context</text></message>"
                }
            }]
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response).expect("serialize response"),
            ..AifarmHttpResponse::default()
        })]);
        let sink = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(crate::trace::LlmCallTraceRegistry::new());
        assert!(registry.set(Arc::new(RecordingObserver(Arc::clone(&sink)))));
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                ..AifarmClientConfig::default()
            },
            transport,
        )
        .with_trace_registry(registry);
        let request = ChatCompletionRequest {
            trace: Some(crate::trace::LlmCallTrace {
                tags: crate::trace::LlmCallTags {
                    provider: PROVIDER_AIFARM.to_owned(),
                    flow: "dialog".to_owned(),
                    ..crate::trace::LlmCallTags::default()
                },
                ..crate::trace::LlmCallTrace::default()
            }),
            ..ChatCompletionRequest::default()
        };

        let result = client.complete(request, &mut |_status| {}).await;

        assert!(
            result.is_ok(),
            "transport result stays successful: {result:?}"
        );
        let records = sink.lock().expect("sink mutex");
        assert_eq!(records.len(), 1);
        assert!(
            records[0].artifact.error.contains("context"),
            "semantic failure was not recorded: {}",
            records[0].artifact.error
        );
    }

    #[tokio::test]
    async fn aifarm_complete_discovery_emits_exactly_one_trace_record() {
        let completion_payload = r#"{"choices":[{"message":{"role":"assistant","content":"ok"}}]}"#;
        let transport = FakeTransport::new(vec![
            Ok(json_response(
                json!({"job_id":"job-1","state":"JOB_STATE_QUEUED"}),
            )),
            Ok(json_response(json!({
                "job": {
                    "job_id": "job-1",
                    "state": "JOB_STATE_SUCCEEDED",
                    "result": {
                        "response": {
                            "status_code": 200,
                            "body": general_purpose::STANDARD.encode(completion_payload)
                        }
                    }
                }
            }))),
        ]);
        let sink = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(crate::trace::LlmCallTraceRegistry::new());
        assert!(registry.set(Arc::new(RecordingObserver(Arc::clone(&sink)))));
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                poll_interval: StdDuration::from_nanos(1),
                task_timeout: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            transport,
        )
        .with_trace_registry(registry);
        let request = ChatCompletionRequest {
            trace: Some(crate::trace::LlmCallTrace {
                tags: crate::trace::LlmCallTags {
                    provider: PROVIDER_AIFARM.to_owned(),
                    source: PROVIDER_AIFARM.to_owned(),
                    flow: "dialog".to_owned(),
                    request_kind: "openai.chat.completions".to_owned(),
                    iteration: 1,
                    ..crate::trace::LlmCallTags::default()
                },
                ..crate::trace::LlmCallTrace::default()
            }),
            ..ChatCompletionRequest::default()
        };

        let result = client.complete(request, &mut |_status| {}).await;

        assert!(result.is_ok(), "discovery completion: {result:?}");
        let records = sink.lock().expect("sink mutex");
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].artifact.transport,
            Some(json!({"job_id": "job-1"}))
        );
        assert!(records[0].artifact.error.is_empty());
    }

    #[tokio::test]
    async fn aifarm_complete_transport_error_emits_exactly_one_trace_record() {
        let transport = FakeTransport::new(vec![Err(Box::new(std::io::Error::other(
            "transport-secret-free-error",
        )) as CompletionError)]);
        let sink = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(crate::trace::LlmCallTraceRegistry::new());
        assert!(registry.set(Arc::new(RecordingObserver(Arc::clone(&sink)))));
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                ..AifarmClientConfig::default()
            },
            transport,
        )
        .with_trace_registry(registry);
        let request = ChatCompletionRequest {
            trace: Some(crate::trace::LlmCallTrace {
                tags: crate::trace::LlmCallTags {
                    provider: PROVIDER_AIFARM.to_owned(),
                    source: PROVIDER_AIFARM.to_owned(),
                    flow: "memory_extraction".to_owned(),
                    request_kind: "openai.chat.completions".to_owned(),
                    ..crate::trace::LlmCallTags::default()
                },
                ..crate::trace::LlmCallTrace::default()
            }),
            ..ChatCompletionRequest::default()
        };

        let result = client.complete(request, &mut |_status| {}).await;

        assert!(result.is_err());
        let records = sink.lock().expect("sink mutex");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].artifact.error, "transport-secret-free-error");
    }

    #[tokio::test]
    async fn aifarm_history_stages_send_the_prompt_budget_and_recap_schema()
    -> Result<(), Box<dyn Error>> {
        let answer = r#"{"events":[],"nothing_notable":true}"#;
        let response = json!({
            "choices": [{"message": {"role": "assistant", "content": answer}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 20}
        });
        let reply = || -> Result<AifarmHttpResponse, serde_json::Error> {
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&response)?,
                ..AifarmHttpResponse::default()
            })
        };
        let transport = FakeTransport::new(vec![Ok(reply()?), Ok(reply()?)]);
        let generator = AifarmHistorySummaryGenerator::with_transport(
            AifarmHistorySummaryConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    api_key: " token ".to_owned(),
                    ..AifarmClientConfig::default()
                },
                model: "qwen3.8-27b".to_owned(),
                ..AifarmHistorySummaryConfig::default()
            },
            transport.clone(),
        );

        let mut statuses = Vec::new();
        let text = generator
            .complete_stage(HistoryStage::Events, "payload-marker", &mut |status| {
                statuses.push(status)
            })
            .await?;

        assert_eq!(text, answer);
        assert_eq!(statuses.last().expect("status").status, STATUS_SUCCEEDED);
        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("Authorization").map(String::as_str),
            Some("Bearer token")
        );
        let body: Value = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(body["model"], "qwen3.8-27b");
        assert_eq!(body["max_tokens"], HistoryStage::Events.max_output_tokens());
        assert_eq!(body["temperature"], 0.7);
        assert_eq!(body["top_p"], 0.8);
        assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
        assert!(
            body["messages"][0]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("Ты выделяешь события")
        );
        assert_eq!(body["messages"][1]["content"], "payload-marker");
        assert!(body.get("response_format").is_none(), "{body}");

        generator
            .complete_stage(HistoryStage::Recap, "recap-marker", &mut |_| {})
            .await?;
        let requests = transport.requests();
        let body: Value = serde_json::from_slice(&requests[1].body)?;
        assert_eq!(body["max_tokens"], HistoryStage::Recap.max_output_tokens());
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "chat_history_recap"
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"],
            HistoryStage::Recap.response_schema()
        );
        Ok(())
    }

    #[tokio::test]
    async fn genkit_openai_compatible_history_summary_generator_matches_go_request()
    -> Result<(), Box<dyn Error>> {
        let content = serde_json::to_string(&json!({
            "summary_json": {
                "events": ["fallback"],
                "event_details": [],
                "actors": [],
                "recap": "fallback recap",
                "open_questions": [],
                "source_style": "log",
                "quality_score": 0.6,
                "quality_notes": "ok"
            }
        }))?;
        let response = json!({
            "choices": [{"message": {"role": "assistant", "content": content}}],
            "usage": {"prompt_tokens": 44, "completion_tokens": 11}
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response)?,
            ..AifarmHttpResponse::default()
        })]);
        let generator = GenkitOpenAiCompatibleHistorySummaryGenerator::with_transport(
            GenkitOpenAiCompatibleHistorySummaryConfig {
                direct_url: "https://openrouter.example/v1/chat/completions".to_owned(),
                api_key: " plugin-key ".to_owned(),
                model: "summary-plugin".to_owned(),
                request_timeout: StdDuration::from_secs(5),
                ..GenkitOpenAiCompatibleHistorySummaryConfig::default()
            },
            transport.clone(),
        );
        let text = generator
            .complete_stage(HistoryStage::Recap, "payload-marker")
            .await?;

        assert!(text.contains("fallback recap"), "{text}");
        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].url,
            "https://openrouter.example/v1/chat/completions"
        );
        assert_eq!(
            requests[0].headers.get("Authorization").map(String::as_str),
            Some("Bearer plugin-key")
        );
        let body: Value = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(body["model"], "summary-plugin");
        assert_eq!(body["max_tokens"], HistoryStage::Recap.max_output_tokens());
        assert_eq!(body["temperature"], 0.45);
        assert_eq!(body["top_p"], 0.9);
        assert!(body.get("response_format").is_none());
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(body["messages"][1]["role"], "user");
        Ok(())
    }

    #[test]
    fn subject_merge_request_carries_schema_and_penalties() {
        let extractor = AifarmMemoryExtractor::with_transport(
            AifarmMemoryExtractorConfig {
                frequency_penalty: Some(0.3),
                presence_penalty: Some(0.3),
                ..AifarmMemoryExtractorConfig::default()
            }
            .with_defaults(),
            FakeTransport::new(vec![]),
        );
        let request = extractor.subject_merge_request("system", "payload");
        let body = serde_json::to_value(&request).expect("serialize");
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "memory_subject_merge"
        );
        let schema = &body["response_format"]["json_schema"]["schema"];
        assert_eq!(schema["required"], json!(["decisions", "survivors"]));
        assert_eq!(
            schema["properties"]["decisions"]["items"]["properties"]["action"]["enum"],
            json!(["keep", "cluster_with", "demote"])
        );
        assert_eq!(body["frequency_penalty"], 0.0);
        assert_eq!(body["presence_penalty"], 0.0);
        assert_eq!(body["stream"], false);
        assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
    }

    #[test]
    fn with_defaults_clamps_penalties_to_openai_range() {
        let cfg = AifarmMemoryExtractorConfig {
            frequency_penalty: Some(7.5),
            presence_penalty: Some(-9.0),
            ..AifarmMemoryExtractorConfig::default()
        }
        .with_defaults();
        assert_eq!(cfg.frequency_penalty, Some(2.0));
        assert_eq!(cfg.presence_penalty, Some(-2.0));

        let non_finite = AifarmMemoryExtractorConfig {
            frequency_penalty: Some(f64::NAN),
            presence_penalty: Some(f64::INFINITY),
            ..AifarmMemoryExtractorConfig::default()
        }
        .with_defaults();
        assert_eq!(non_finite.frequency_penalty, Some(0.3));
        assert_eq!(non_finite.presence_penalty, Some(0.3));
    }

    #[tokio::test]
    async fn aifarm_memory_extractor_matches_go_request_and_decode() -> Result<(), Box<dyn Error>> {
        let content = serde_json::to_string(&json!({
            "episode_summary": "summary",
            "topics": ["infra"],
            "participants": [],
            "candidate_cards": [],
            "supersessions": [],
            "resolutions": [{
                "old_card_id": 10,
                "decision": "reinforce",
                "reason": "confirmed again"
            }],
            "links": []
        }))?;
        let completion_payload = serde_json::to_string(&json!({
            "usage": {"prompt_tokens": 111, "completion_tokens": 22},
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": content
                }
            }]
        }))?;
        let transport = FakeTransport::new(vec![
            Ok(json_response(
                json!({"job_id":"memory-job-1","state":"JOB_STATE_QUEUED"}),
            )),
            Ok(json_response(json!({
                "job": {
                    "job_id": "memory-job-1",
                    "state": "JOB_STATE_SUCCEEDED",
                    "result": {
                        "response": {
                            "status_code": 200,
                            "body": general_purpose::STANDARD.encode(completion_payload),
                            "content_type": "application/json"
                        }
                    }
                }
            }))),
        ]);
        let extractor = AifarmMemoryExtractor::with_transport(
            AifarmMemoryExtractorConfig {
                client: AifarmClientConfig {
                    base_url: "https://memory.example.test".to_owned(),
                    default_model: "default".to_owned(),
                    request_timeout: StdDuration::from_secs(1),
                    poll_interval: StdDuration::from_nanos(1),
                    task_timeout: StdDuration::from_secs(1),
                    capacity_wait: StdDuration::from_secs(60),
                    capacity_poll_interval: StdDuration::from_secs(1),
                    ..AifarmClientConfig::default()
                },
                model: "default".to_owned(),
                max_output_tokens: DEFAULT_MEMORY_MAX_OUTPUT_TOKENS,
                temperature: Some(0.2),
                enable_thinking: Some(false),
                ..AifarmMemoryExtractorConfig::default()
            },
            transport.clone(),
        );

        let mut statuses = Vec::new();
        let out = extractor
            .extract(
                &ExtractInput {
                    run: openplotva_memory::Run {
                        id: 10,
                        chat_id: -100,
                        message_count: 1,
                        ..openplotva_memory::Run::default()
                    },
                    messages: vec![openplotva_memory::Message {
                        entry_id: "m1".to_owned(),
                        message_id: 1,
                        text: "remember this".to_owned(),
                        ..openplotva_memory::Message::default()
                    }],
                    ..ExtractInput::default()
                },
                &mut |status| statuses.push(status),
            )
            .await?;

        assert_eq!(out.episode_summary, "summary");
        assert_eq!(out.topics, vec!["infra"]);
        assert_eq!(out.resolutions.len(), 1);
        assert_eq!(
            out.resolutions[0].decision,
            openplotva_memory::ResolutionDecision::Reinforce
        );
        assert_eq!(out.resolutions[0].new_fact_text, "");
        assert_eq!(out.input_tokens, 111);
        assert_eq!(out.output_tokens, 22);
        let requests = transport.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].url, "https://memory.example.test/v1/jobs/sync");
        let job: DiscoveryJobRequest = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(job.invocation.service_name, DEFAULT_SERVICE_NAME);
        assert_eq!(job.invocation.endpoint_name, DEFAULT_ENDPOINT_NAME);
        assert_eq!(job.invocation.headers["X-AIFarm-Workload"], "memory");
        assert_eq!(job.priority, DISCOVERY_PRIORITY_MEMORY);
        let payload = general_purpose::STANDARD.decode(&job.invocation.body)?;
        let body: Value = serde_json::from_slice(&payload)?;
        assert_eq!(body["model"], "default");
        assert_eq!(body["max_tokens"], DEFAULT_MEMORY_MAX_OUTPUT_TOKENS);
        assert_eq!(body["temperature"], 0.2);
        assert_eq!(body["frequency_penalty"], 0.3);
        assert_eq!(body["presence_penalty"], 0.3);
        assert_eq!(body["include_reasoning"], false);
        assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
        assert_eq!(
            body["extra_body"]["chat_template_kwargs"]["enable_thinking"],
            false
        );
        assert_eq!(body["response_format"]["type"], "json_schema");
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "memory_extraction"
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"]["required"],
            json!([
                "episode_summary",
                "topics",
                "participants",
                "candidate_cards",
                "resolutions",
                "links"
            ])
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"]["properties"]["resolutions"]["items"]
                ["required"],
            json!(["old_card_id", "reason", "decision"])
        );
        assert_eq!(body["messages"][0]["role"], "system");
        assert!(
            body["messages"][0]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("memory consolidation worker")
        );
        assert_eq!(body["messages"][1]["role"], "user");
        assert!(
            body["messages"][1]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("<m1 u1>remember this</m>")
        );
        Ok(())
    }

    #[test]
    fn eval_harness_memory_schemas_match_the_requests() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/prompt-eval/schemas");
        for (file, schema) in [
            (
                "memory_extraction.json",
                memory_extraction_response_schema(),
            ),
            ("memory_subject_merge.json", subject_merge_response_schema()),
            (
                "memory_resolution.json",
                candidate_resolution_response_schema(),
            ),
        ] {
            let text = std::fs::read_to_string(dir.join(file)).expect("harness schema file");
            let harness: Value = serde_json::from_str(&text).expect("harness schema json");
            assert_eq!(harness, schema, "{file} drifted from the request schema");
        }
    }

    #[test]
    fn resolution_request_uses_its_schema_without_penalties() {
        let extractor = AifarmMemoryExtractor::with_transport(
            AifarmMemoryExtractorConfig {
                model: "qwen3.8-27b".to_owned(),
                ..AifarmMemoryExtractorConfig::default()
            },
            FakeTransport::new(vec![]),
        );
        let mut request = extractor.subject_merge_request("system", "payload");
        request.response_format = Some(candidate_resolution_response_format());
        let body = serde_json::to_value(&request).expect("serialize");
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "memory_resolution"
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"]["properties"]["decisions"]["items"]["properties"]
                ["action"]["enum"],
            json!(["add", "reinforce", "update", "supersede", "competing"])
        );
        assert_eq!(body["presence_penalty"], 0.0);
        assert_eq!(body["temperature"], 0.7);
    }

    #[test]
    fn memory_schema_requires_evidence_and_closed_vocabularies() {
        let schema = memory_extraction_response_schema();
        let required = schema["required"].as_array().expect("required list");
        assert!(!required.contains(&json!("supersessions")));
        assert!(schema["properties"].get("supersessions").is_none());
        let card = &schema["properties"]["candidate_cards"]["items"];
        for field in ["evidence_quote", "why_durable", "durability", "card_type"] {
            assert!(
                card["required"]
                    .as_array()
                    .expect("card required")
                    .contains(&json!(field)),
                "{field} must be required"
            );
        }
        assert_eq!(
            card["properties"]["card_type"]["enum"]
                .as_array()
                .map(Vec::len),
            Some(10)
        );
        assert_eq!(
            card["properties"]["durability"]["enum"],
            json!(["permanent", "long", "short", "ephemeral"])
        );
        assert!(
            card["properties"]["evidence_quote"]["maxLength"].is_null(),
            "the quote bound is applied after decoding"
        );
    }

    #[test]
    fn extraction_request_uses_qwen_instruct_sampling() {
        let qwen = AifarmMemoryExtractorConfig {
            model: "qwen3.8-27b".to_owned(),
            ..AifarmMemoryExtractorConfig::default()
        }
        .with_defaults();
        assert_eq!(qwen.temperature, Some(0.7));
        assert_eq!(qwen.top_p, Some(0.8));
        assert_eq!(qwen.top_k, Some(20.0));
        assert_eq!(qwen.frequency_penalty, Some(0.0));
        assert_eq!(qwen.presence_penalty, Some(0.0));

        let overridden = AifarmMemoryExtractorConfig {
            model: "Qwen3.6-27B".to_owned(),
            temperature: Some(0.5),
            presence_penalty: Some(1.5),
            ..AifarmMemoryExtractorConfig::default()
        }
        .with_defaults();
        assert_eq!(overridden.temperature, Some(0.5));
        assert_eq!(overridden.presence_penalty, Some(1.5));
        assert_eq!(overridden.frequency_penalty, Some(0.0));

        let other = AifarmMemoryExtractorConfig {
            model: "some-other-model".to_owned(),
            ..AifarmMemoryExtractorConfig::default()
        }
        .with_defaults();
        assert_eq!(other.temperature, Some(0.2));
        assert_eq!(other.top_p, None);
        assert_eq!(other.presence_penalty, Some(0.3));

        let extractor = AifarmMemoryExtractor::with_transport(qwen, FakeTransport::new(vec![]));
        let body = serde_json::to_value(extractor.request("system", "payload")).expect("serialize");
        assert_eq!(body["temperature"], 0.7);
        assert_eq!(body["top_p"], 0.8);
        assert_eq!(body["top_k"], 20.0);
        assert_eq!(body["presence_penalty"], 0.0);
    }

    #[test]
    fn aifarm_memory_extractor_uses_provider_usage_tokens_before_estimates()
    -> Result<(), Box<dyn Error>> {
        let out = decode_memory_extraction_output(
            &json!({
                "usage": {"prompt_tokens": 13, "completion_tokens": 7},
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "{\"episode_summary\":\"summary\",\"topics\":[],\"participants\":[],\"candidate_cards\":[],\"supersessions\":[],\"links\":[]}"
                    }
                }]
            }),
            "tiny",
        )?;

        assert_eq!(out.input_tokens, 13);
        assert_eq!(out.output_tokens, 7);
        Ok(())
    }

    #[tokio::test]
    async fn aifarm_structured_json_generator_matches_go_request_shape()
    -> Result<(), Box<dyn Error>> {
        let response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "{\"input\":\"cat\",\"outputs\":[\"cat\"],\"nsfw_result\":\"safe\"}"
                }
            }]
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response)?,
            ..AifarmHttpResponse::default()
        })]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    api_key: " token ".to_owned(),
                    ..AifarmClientConfig::default()
                },
                model: "structured-model".to_owned(),
                ..AifarmStructuredJsonConfig::default()
            },
            transport.clone(),
        );

        let mut statuses = Vec::new();
        let content = generator
            .generate_json(
                AifarmStructuredJsonRequest {
                    messages: vec![
                        AifarmStructuredJsonMessage {
                            role: "system".to_owned(),
                            content: "optimize".to_owned(),
                        },
                        AifarmStructuredJsonMessage {
                            role: "user".to_owned(),
                            content: "cat".to_owned(),
                        },
                    ],
                    schema: json!({
                        "type": "object",
                        "properties": {
                            "outputs": {"type": "array"}
                        },
                    }),
                    temperature: 0.5,
                    ..AifarmStructuredJsonRequest::default()
                },
                &mut |status| statuses.push(status),
            )
            .await?;

        assert_eq!(
            content,
            "{\"input\":\"cat\",\"outputs\":[\"cat\"],\"nsfw_result\":\"safe\"}"
        );
        assert_eq!(statuses.last().expect("status").status, STATUS_SUCCEEDED);

        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url, "https://llm.example/v1/chat/completions");
        assert_eq!(
            requests[0].headers.get("Authorization").map(String::as_str),
            Some("Bearer token")
        );
        let body: Value = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(body["model"], "structured-model");
        assert_eq!(body["stream"], false);
        assert_eq!(body["max_tokens"], 1024);
        assert_eq!(body["temperature"], 0.5);
        assert_eq!(body["include_reasoning"], false);
        assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
        assert_eq!(
            body["extra_body"]["chat_template_kwargs"]["enable_thinking"],
            false
        );
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(
            body["messages"][0]["content"],
            cached_system_content("optimize")
        );
        assert_eq!(body["messages"][1]["role"], "user");
        assert_eq!(body["messages"][1]["content"], "cat");
        assert_eq!(body["response_format"]["type"], "json_schema");
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "structured_response"
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"]["properties"]["outputs"]["type"],
            "array"
        );

        let cfg = AifarmStructuredJsonConfig::default().with_defaults();
        assert_eq!(cfg.client.base_url, DEFAULT_AIFARM_BASE_URL);
        assert_eq!(cfg.client.service_name, DEFAULT_SERVICE_NAME);
        assert_eq!(cfg.client.endpoint_name, DEFAULT_ENDPOINT_NAME);
        assert_eq!(cfg.client.priority, DISCOVERY_PRIORITY_INTERACTIVE);
        assert_eq!(cfg.client.workload, AIFARM_WORKLOAD_STRUCTURED);
        assert_eq!(cfg.client.capacity_wait, StdDuration::from_secs(5));
        assert_eq!(cfg.client.task_timeout, StdDuration::from_secs(2 * 60));
        assert_eq!(cfg.client.request_timeout, StdDuration::from_secs(125));
        assert_eq!(cfg.max_tokens, 1024);
        Ok(())
    }

    #[tokio::test]
    async fn ninfer_structured_json_uses_function_tool_and_decodes_arguments()
    -> Result<(), Box<dyn Error>> {
        let response = json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_structured_response",
                        "type": "function",
                        "function": {
                            "name": "structured_response",
                            "arguments": "{\"input\":\"cat\",\"outputs\":[\"cat\"]}"
                        }
                    }]
                }
            }]
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response)?,
            ..AifarmHttpResponse::default()
        })]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://ninfer.example/v1/chat/completions".to_owned(),
                    runtime_hint: "ninfer".to_owned(),
                    supports_message_name: false,
                    ..AifarmClientConfig::default()
                },
                model: "qwen3.8-27b".to_owned(),
                ..AifarmStructuredJsonConfig::default()
            },
            transport.clone(),
        );

        let content = generator
            .generate_json(
                AifarmStructuredJsonRequest {
                    name: "structured_response".to_owned(),
                    messages: vec![AifarmStructuredJsonMessage {
                        role: "user".to_owned(),
                        content: "cat".to_owned(),
                    }],
                    schema: json!({
                        "type": "object",
                        "properties": {"outputs": {"type": "array"}},
                        "required": ["outputs"]
                    }),
                    temperature: 0.2,
                    ..AifarmStructuredJsonRequest::default()
                },
                &mut |_| {},
            )
            .await?;

        assert_eq!(content, r#"{"input":"cat","outputs":["cat"]}"#);
        let requests = transport.requests();
        let body: Value = serde_json::from_slice(&requests[0].body)?;
        assert!(body.get("response_format").is_none());
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["tools"][0]["function"]["name"], "structured_response");
        assert_eq!(
            body["tools"][0]["function"]["parameters"]["required"],
            json!(["outputs"])
        );
        assert_eq!(
            body["tool_choice"],
            json!({
                "type": "function",
                "function": {"name": "structured_response"}
            })
        );
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["enable_thinking"], false);
        assert!(body.get("include_reasoning").is_none());
        assert!(body.get("chat_template_kwargs").is_none());
        assert!(body.get("extra_body").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn aifarm_optimizers_cut_overlong_outputs_to_the_prompt_limit()
    -> Result<(), Box<dyn Error>> {
        let limit = openplotva_media::ImageTargets::default().prompt_max_chars();
        let overlong = "ж".repeat(limit + 50);
        let response = |extra: &str| {
            json!({"choices": [{"message": {"role": "assistant", "content": format!(
                r#"{{"input":"cat","outputs":["{overlong}"]{extra},"nsfw_result":"safe"}}"#
            )}}]})
        };
        let ok = |value: Value| -> Result<AifarmHttpResponse, CompletionError> {
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&value).expect("body"),
                ..AifarmHttpResponse::default()
            })
        };
        let transport = FakeTransport::new(vec![
            ok(response(r#","aspect_ratio":"1:1""#)),
            ok(response("")),
        ]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    ..AifarmClientConfig::default()
                },
                ..AifarmStructuredJsonConfig::default()
            },
            transport,
        );

        let image = generator
            .optimize_image_prompt("cat", Default::default(), &mut |_| {})
            .await?;
        assert_eq!(image.outputs[0].chars().count(), limit);
        let edit = generator
            .optimize_image_edit_prompt("cat", &[], Default::default(), &mut |_| {})
            .await?;
        assert_eq!(edit.outputs[0].chars().count(), limit);
        Ok(())
    }

    #[tokio::test]
    async fn album_video_optimizer_repairs_missing_picture_links_before_rendering()
    -> Result<(), Box<dyn Error>> {
        use openplotva_media::video::{VideoPictureRole, VideoPromptTarget};
        let response = |prompt: &str, verdict: &str| {
            Ok(json_response(json!({
                "choices": [{"message": {"role":"assistant","content":json!({
                    "nsfw_result": verdict, "prompt": prompt
                }).to_string()}}]
            })))
        };
        let partial = "<Subject 1> is the cat in <Picture 1>.";
        let complete = "<Subject 1> is the cat in <Picture 1> and <Picture 2>.";
        let transport = FakeTransport::new(vec![
            response(partial, "safe"),
            response(complete, "safe"),
            response(partial, "safe"),
            response(partial, "safe"),
            response("", "forbidden"),
        ]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    ..Default::default()
                },
                ..Default::default()
            },
            transport,
        );
        let target = VideoPromptTarget {
            sound: true,
            pictures: vec!["Cat in profile".into(), "Same cat facing forward".into()],
            picture_role: VideoPictureRole::References,
            ..Default::default()
        };
        let optimize = || async {
            generator
                .optimize_video_prompt("Cat running", "", target.clone(), &mut |_| {})
                .await
        };
        assert_eq!(optimize().await?.prompt, complete);
        assert!(matches!(
            optimize().await,
            Err(AifarmMediaOptimizerError::VideoPrompt { .. })
        ));
        assert_eq!(
            optimize().await?.nsfw_result,
            openplotva_media::NsfwResult::Forbidden
        );
        Ok(())
    }

    #[tokio::test]
    async fn aifarm_structured_json_generator_executes_media_optimizers()
    -> Result<(), Box<dyn Error>> {
        let image_response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": r#"{"input":"cat","outputs":[" plotva "," second "],"aspect_ratio":" 16:9 ","nsfw_result":"safe"}"#
                }
            }]
        });
        let edit_response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": r#"{"input":"","outputs":[" make it day "],"nsfw_result":"weird"}"#
                }
            }]
        });
        let transport = FakeTransport::new(vec![
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&image_response)?,
                ..AifarmHttpResponse::default()
            }),
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&edit_response)?,
                ..AifarmHttpResponse::default()
            }),
        ]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    ..AifarmClientConfig::default()
                },
                ..AifarmStructuredJsonConfig::default()
            },
            transport.clone(),
        )
        .with_prompt_store(prompt_store_with(&[
            (
                "image/optimizer.prompt",
                "custom image variants={{variant_count}}",
            ),
            (
                "image/edit_optimizer.prompt",
                "custom edit variants={{variant_count}}",
            ),
        ]));
        let mut statuses = Vec::new();

        let image = generator
            .optimize_image_prompt(
                " cat ",
                openplotva_media::OptimizePromptOptions {
                    variant_count: 2,
                    ..Default::default()
                },
                &mut |status| statuses.push(status),
            )
            .await?;
        assert_eq!(image.input, "cat");
        assert_eq!(image.outputs, vec!["plotva", "second"]);
        assert_eq!(image.aspect_ratio, "16:9");
        assert_eq!(image.nsfw_result, openplotva_media::NsfwResult::Safe);

        let edit = generator
            .optimize_image_edit_prompt(
                " edit it ",
                &[
                    "data:image/jpeg;base64,AAAA".to_owned(),
                    " ".to_owned(),
                    "data:image/jpeg;base64,BBBB".to_owned(),
                ],
                openplotva_media::OptimizePromptOptions {
                    variant_count: 2,
                    ..Default::default()
                },
                &mut |status| statuses.push(status),
            )
            .await?;
        assert_eq!(edit.input, "edit it");
        assert_eq!(edit.outputs, vec!["make it day", "make it day"]);
        assert_eq!(edit.nsfw_result, openplotva_media::NsfwResult::Adult);

        let requests = transport.requests();
        assert_eq!(requests.len(), 2);
        let image_body: Value = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(
            image_body["response_format"]["json_schema"]["name"],
            "optimize_prompt"
        );
        assert_eq!(
            image_body["response_format"]["json_schema"]["schema"]["properties"]["outputs"]["minItems"],
            2
        );
        assert_eq!(
            image_body["response_format"]["json_schema"]["schema"]["properties"]["aspect_ratio"]["type"],
            "string"
        );
        assert!(
            image_body["response_format"]["json_schema"]["schema"]["properties"]["outputs"]["items"]
                ["maxLength"]
                .is_null(),
            "a maxLength makes the engine's structured-output grammar slow"
        );
        assert_eq!(
            image_body["messages"][0]["content"],
            cached_system_content("custom image variants=2")
        );
        assert_eq!(image_body["messages"][1]["content"], "cat");
        assert_eq!(image_body["max_tokens"], 4096);
        assert_eq!(image_body["temperature"], 0.3);

        let edit_body: Value = serde_json::from_slice(&requests[1].body)?;
        assert_eq!(
            edit_body["response_format"]["json_schema"]["name"],
            "optimize_edit_prompt"
        );
        assert!(
            edit_body["response_format"]["json_schema"]["schema"]["properties"]["aspect_ratio"]
                .is_null()
        );
        assert!(
            edit_body["response_format"]["json_schema"]["schema"]["properties"]["outputs"]["items"]
                ["maxLength"]
                .is_null()
        );
        assert_eq!(
            edit_body["messages"][0]["content"],
            cached_system_content("custom edit variants=2")
        );
        assert_eq!(
            edit_body["messages"][1]["content"],
            json!([
                {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,AAAA", "detail": "auto"}},
                {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,BBBB", "detail": "auto"}},
                {"type": "text", "text": "The pictures above are <image_1>, <image_2>, ... in order.\nedit it"},
            ])
        );
        assert_eq!(edit_body["max_tokens"], 4096);
        assert_eq!(edit_body["temperature"], 0.3);
        Ok(())
    }

    #[tokio::test]
    async fn aifarm_structured_json_generator_executes_song_director() -> Result<(), Box<dyn Error>>
    {
        let lyrics = [
            "[Verse 1]",
            "Neon rain on the windshield glass,",
            "Every red light lets the night drive past,",
            "Radio hums a forgotten tune,",
            "Chrome and smoke under a paper moon.",
            "[Chorus]",
            "Night city, keep the engine warm,",
            "Night city, ride me through the storm,",
            "[Verse 2]",
            "Static voices on a dead-end street,",
            "Sodium halos and a steady beat,",
            "[Chorus]",
            "Night city, keep the engine warm,",
            "Night city, ride me through the storm,",
        ]
        .join("\n");
        let response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": serde_json::to_string(&json!({
                        "analysis": "Synthwave with clean female vocals.",
                        "title": "Night City",
                        "vocal_language": "en",
                        "vocals": "female",
                        "genre": "synthwave",
                        "bpm": 102,
                        "key": "",
                        "sound": ["synth bass", "gated reverb drums", "analog pads", "arpeggiated plucks", "bright lead synth"],
                        "character": ["neon mood", "nostalgic 80s", "driving"],
                        "structure": ["synth intro", "verse over a pulsing bass", "big chorus", "outro fades on the hook"],
                        "vocal_style": "clean vocals with light reverb",
                        "references": [],
                        "duration_seconds": 180,
                        "lyrics": lyrics,
                    }))?
                }
            }]
        });
        let transport = FakeTransport::new(vec![
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&response)?,
                ..AifarmHttpResponse::default()
            }),
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: serde_json::to_vec(&json!({"choices":[{"message":{
                    "role":"assistant", "content":json!({
                        "audit":"rain", "edits":[{"original":"Neon rain on the windshield glass,", "replacement":"Neon rain on the window glass,"}],
                        "language_ok":true,"verse_ok":true
                    }).to_string()
                }}]}))?,
                ..AifarmHttpResponse::default()
            }),
        ]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    ..AifarmClientConfig::default()
                },
                ..AifarmStructuredJsonConfig::default()
            },
            transport.clone(),
        )
        .with_prompt_store(prompt_store_with(&[(
            "music/song_director.prompt",
            "{{role \"system\"}}custom song system {{topic}}{{role \"user\"}}custom song user {{request}} {{languageHint}}",
        ), (
            "music/song_editor.prompt",
            "{{role \"system\"}}editor{{role \"user\"}}{{lyrics}}",
        )]));

        let result = generator
            .optimize_song_prompt(
                openplotva_media::acestep::SongPromptRequest {
                    topic: "night city".to_owned(),
                    request_text: "!song night city".to_owned(),
                    language_hint: "en-US".to_owned(),
                    ..openplotva_media::acestep::SongPromptRequest::default()
                },
                &mut |_status| {},
            )
            .await?;

        assert_eq!(result.title, "Night City");
        assert_eq!(result.vocal_language, "en");
        assert_eq!(result.vocals, "female");
        assert_eq!(result.duration_seconds, 180);
        assert!(
            result
                .style
                .starts_with("synthwave, female clean vocals with light reverb, synth bass"),
            "{}",
            result.style
        );
        assert!(result.style.ends_with(", 102 BPM"), "{}", result.style);
        assert!(result.lyrics.starts_with("[Verse 1]\nNeon rain"));

        let requests = transport.requests();
        assert_eq!(requests.len(), 2);
        let edit: Value = serde_json::from_slice(&requests[1].body)?;
        assert_eq!(
            edit["response_format"]["json_schema"]["name"],
            "song_editor"
        );
        assert_eq!(
            edit["messages"][0]["content"],
            cached_system_content("editor")
        );
        assert_eq!(edit["max_tokens"], 3072);
        assert!(result.lyrics.contains("window glass"));
        assert_eq!(result.brief["lyrics"], result.lyrics);
        let body: Value = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "song_director"
        );
        assert_eq!(
            body["response_format"]["json_schema"]["schema"]["required"],
            json!([
                "analysis",
                "title",
                "vocal_language",
                "vocals",
                "genre",
                "bpm",
                "key",
                "sound",
                "character",
                "structure",
                "vocal_style",
                "references",
                "duration_seconds",
                "lyrics"
            ])
        );
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(
            body["messages"][0]["content"],
            cached_system_content("custom song system night city")
        );
        assert_eq!(body["messages"][1]["role"], "user");
        assert_eq!(
            body["messages"][1]["content"],
            "custom song user !song night city en"
        );
        assert_eq!(body["max_tokens"], 8192);
        assert_eq!(body["temperature"], 0.7);
        Ok(())
    }

    #[derive(Clone, Debug)]
    struct FakeToolbox {
        state: Arc<Mutex<FakeToolboxState>>,
    }

    #[derive(Debug, Default)]
    struct FakeToolboxState {
        calls: Vec<String>,
        draw_requests: Vec<DrawRequest>,
        vision_requests: Vec<VisionRequest>,
        web_search_queries: Vec<String>,
        history_search_queries: Vec<String>,
        results: VecDeque<ToolResult>,
    }

    impl FakeToolbox {
        fn new(results: Vec<ToolResult>) -> Self {
            Self {
                state: Arc::new(Mutex::new(FakeToolboxState {
                    results: results.into(),
                    ..FakeToolboxState::default()
                })),
            }
        }

        fn web_search_queries(&self) -> Vec<String> {
            self.state().web_search_queries.clone()
        }

        fn record(
            &self,
            call: impl Into<String>,
        ) -> Result<ToolResult, openplotva_dialog::ToolboxError> {
            let mut state = self.state();
            state.calls.push(call.into());
            Ok(state.results.pop_front().unwrap_or_else(|| ToolResult {
                status: TOOL_RESULT_STATUS_OK.to_owned(),
                message: "ok".to_owned(),
                ..ToolResult::default()
            }))
        }

        fn state(&self) -> MutexGuard<'_, FakeToolboxState> {
            match self.state.lock() {
                Ok(state) => state,
                Err(err) => panic!("fake toolbox state poisoned: {err}"),
            }
        }
    }

    impl openplotva_dialog::DialogToolbox for FakeToolbox {
        fn currency_rates<'a>(
            &'a self,
            _meta: RatesRequest,
        ) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = self.record(STEP_CURRENCY_RATES);
            Box::pin(async move { result })
        }

        fn draw_image<'a>(&'a self, req: DrawRequest) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = {
                let mut state = self.state();
                state.calls.push(STEP_DRAW_IMAGE.to_owned());
                state.draw_requests.push(req);
                Ok(state.results.pop_front().unwrap_or_else(|| ToolResult {
                    status: TOOL_RESULT_STATUS_OK.to_owned(),
                    message: "ok".to_owned(),
                    ..ToolResult::default()
                }))
            };
            Box::pin(async move { result })
        }

        fn understand_media<'a>(
            &'a self,
            req: VisionRequest,
        ) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = {
                let mut state = self.state();
                state.calls.push(STEP_UNDERSTAND_MEDIA.to_owned());
                state.vision_requests.push(req);
                Ok(state.results.pop_front().unwrap_or_else(|| ToolResult {
                    status: TOOL_RESULT_STATUS_OK.to_owned(),
                    message: "ok".to_owned(),
                    ..ToolResult::default()
                }))
            };
            Box::pin(async move { result })
        }

        fn web_search<'a>(&'a self, query: String) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = {
                let mut state = self.state();
                state.calls.push(STEP_WEB_SEARCH.to_owned());
                state.web_search_queries.push(query);
                Ok(state.results.pop_front().unwrap_or_else(|| ToolResult {
                    status: TOOL_RESULT_STATUS_OK.to_owned(),
                    message: "ok".to_owned(),
                    ..ToolResult::default()
                }))
            };
            Box::pin(async move { result })
        }

        fn history_search<'a>(
            &'a self,
            req: HistorySearchRequest,
        ) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = {
                let mut state = self.state();
                state.calls.push(STEP_HISTORY_SEARCH.to_owned());
                state.history_search_queries.push(req.query);
                Ok(state.results.pop_front().unwrap_or_else(|| ToolResult {
                    status: TOOL_RESULT_STATUS_OK.to_owned(),
                    message: "ok".to_owned(),
                    ..ToolResult::default()
                }))
            };
            Box::pin(async move { result })
        }

        fn chat_history_summary<'a>(
            &'a self,
            _req: HistorySummaryRequest,
        ) -> openplotva_dialog::ToolboxFuture<'a> {
            let result = self.record(STEP_CHAT_HISTORY_SUMMARY);
            Box::pin(async move { result })
        }
    }

    fn json_response(value: Value) -> AifarmHttpResponse {
        AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&value).expect("json response"),
        }
    }

    #[test]
    fn direct_status_error_preserves_openrouter_retry_metadata() {
        let response = AifarmHttpResponse {
            status_code: 429,
            status_text: "Too Many Requests".to_owned(),
            headers: BTreeMap::from([("retry-after".to_owned(), "3600".to_owned())]),
            body: Vec::new(),
        };
        let raw_body = r#"{"error":{"code":429,"message":"Rate limited","metadata":{"error_type":"rate_limit_exceeded"}}}"#;

        let error = direct_http_status_error("direct dialog request", &response, raw_body)
            .expect_err("429 should be an upstream error");
        let message = error.to_string();

        assert!(message.contains("retry_after_seconds=3600"), "{message}");
        assert!(
            message.contains("openrouter_error_type=rate_limit_exceeded"),
            "{message}"
        );
    }

    fn native_tool_values(tool_names: &[&str]) -> Result<Vec<Value>, AifarmDialogError> {
        openplotva_dialog::chat_completion_tools_for_names(tool_names)
            .into_iter()
            .map(|tool| serde_json::to_value(tool).map_err(AifarmDialogError::ToolDefinition))
            .collect()
    }

    fn direct_dialog_provider(
        response: Value,
        cfg: AifarmDialogConfig,
    ) -> (
        AifarmDialogProvider<FakeTransport>,
        FakeTransport,
        FakeToolbox,
    ) {
        let transport = FakeTransport::new(vec![Ok(json_response(response))]);
        let mut cfg = cfg;
        cfg.client.direct_url = "https://direct.test/v1/chat/completions".to_owned();
        (
            AifarmDialogProvider::with_transport(cfg, transport.clone()),
            transport,
            FakeToolbox::new(Vec::new()),
        )
    }

    #[test]
    fn protocol_resample_note_keeps_native_tool_execution_available() {
        let mut input = base_input();
        input.resample_verdict = "protocol_only".to_owned();
        let note = render_resample_note(&input, None)
            .expect("render")
            .expect("note");
        assert!(note.contains("native tool_calls"));
        assert!(!note.contains("напиши ответ заново"));
    }

    #[test]
    fn resample_note_follows_the_last_message_and_leaves_the_prefix_alone() {
        let mut input = base_input();
        input.message.id = 11;
        input.message.text = "Плотва, напиши трек про то, как нас всех убьёт ИИ".to_owned();
        let history = build_session_history_with_limit(&input, 8);
        let plain =
            build_initial_messages_with_tool_prompt(&input, &history, ToolPromptMode::Native)
                .expect("messages");

        input.resample_verdict = "context_leak".to_owned();
        let hinted =
            build_initial_messages_with_tool_prompt(&input, &history, ToolPromptMode::Native)
                .expect("messages");

        assert_eq!(hinted.len(), plain.len());
        assert_eq!(
            hinted[..hinted.len() - 1]
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            plain[..plain.len() - 1]
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            "the cached prefix must not move"
        );

        let last_plain = &plain[plain.len() - 1].content;
        let last_hinted = &hinted[hinted.len() - 1].content;
        let note = last_hinted
            .strip_prefix(last_plain.as_str())
            .expect("the note is appended after the rendered last message")
            .trim();
        assert!(note.starts_with("Прошлый вариант"), "note: {note}");
        assert!(
            !note.contains('<'),
            "the note must not spell out the markup it exists to prevent: {note}"
        );
    }

    #[test]
    fn resample_note_reaches_the_text_part_of_a_multimodal_turn() {
        let mut input = base_input();
        input.message.id = 12;
        input.message.text = "что на картинке?".to_owned();
        input
            .multimodal_images
            .push(openplotva_dialog::MultimodalImage {
                data_url: "data:image/png;base64,AAAA".to_owned(),
                ..openplotva_dialog::MultimodalImage::default()
            });
        input.resample_verdict = "empty".to_owned();
        let history = build_session_history_with_limit(&input, 8);
        let messages =
            build_initial_messages_with_tool_prompt(&input, &history, ToolPromptMode::Native)
                .expect("messages");

        let last = messages.last().expect("last message");
        let text_part = last
            .content_parts
            .iter()
            .rev()
            .find(|part| part.part_type == "text")
            .expect("multimodal turn carries its text in a part");
        assert!(
            text_part.text.contains("Прошлый вариант"),
            "the note must reach the part that sits at the generation point: {}",
            text_part.text
        );
        // Parts replace the string on the wire, so the note belongs to exactly one of them.
        let wire: Value = serde_json::to_value(last).expect("wire message");
        assert_eq!(
            wire["content"]
                .to_string()
                .matches("Прошлый вариант")
                .count(),
            1,
            "the request must carry the note once: {}",
            wire["content"]
        );
    }

    #[test]
    fn last_message_note_lists_recent_reply_openings_except_for_a_custom_persona() {
        let mut input = base_input();
        input.message.id = 11;
        input.message.text = "ну что там".into();
        input.history.extend([
            bot_history_reply(7, "Моська, ну ты и мастер! 😂"),
            bot_history_reply(9, "Да ты что, серьёзно? Поезд в шесть."),
            bot_history_reply(10, "Ха-ха, ну ты и выдала!"),
            HistoryMessage {
                role: ROLE_USER.into(),
                kind: MESSAGE_KIND_TEXT.into(),
                name: input.user.full_name.clone(),
                text: input.message.text.clone(),
                message_id: input.message.id,
                ..Default::default()
            },
        ]);
        let packet = |input: &DialogInput| {
            build_initial_messages_with_tool_prompt(input, &input.history, ToolPromptMode::Native)
                .expect("messages")
                .last()
                .expect("packet")
                .content
                .clone()
        };
        assert!(
            packet(&input).contains("(Не начинай ответ так же, как недавно: ну ты и; да ты что)")
        );
        input.persona.custom_persona = "Ученица".into();
        let custom = packet(&input);
        assert!(custom.contains("Ответь на последнее сообщение:"));
        assert!(!custom.contains("как недавно:"));
        assert!(!custom.contains("Формат ответа в чате обязателен"));
    }

    #[test]
    fn reply_leak_guard_allows_one_quote_from_the_current_history_message() {
        let mut input = base_input();
        input.message.id = 11;
        input.message.text =
            "Our team decided to move the weekly meeting from Tuesday to Thursday morning".into();
        input.history.push(HistoryMessage {
            role: ROLE_USER.into(),
            kind: MESSAGE_KIND_TEXT.into(),
            name: input.user.full_name.clone(),
            text: input.message.text.clone(),
            message_id: input.message.id,
            ..Default::default()
        });
        let messages =
            build_initial_messages_with_tool_prompt(&input, &input.history, ToolPromptMode::Native)
                .expect("messages");
        let guard = reply_leak_guard(&messages, &input);
        let answer = "‘move the weekly meeting from Tuesday to Thursday morning’ describes a schedule change.";
        let completion = |content: &str| json!({"choices":[{"message":{"content":content}}]});
        assert_eq!(
            extract_final_answer_for_provider(&completion(answer), PROVIDER_AIFARM, &guard)
                .expect("a quote is allowed"),
            answer
        );
        assert!(
            extract_final_answer_for_provider(
                &completion(&input.message.text),
                PROVIDER_AIFARM,
                &guard
            )
            .is_err()
        );
    }

    #[test]
    fn reply_leak_guard_rejects_prompt_and_transcript_copies() {
        let mut input = base_input();
        input.persona.custom_persona =
            "Ты — Акбар Хашеми Рафсанджани. Ты любишь фисташки и используешь их в качестве всего."
                .to_owned();
        input.message.id = 11;
        input.message.text = "Плотва, когда будет дождь у Ленки на даче, ты не в курсе?".to_owned();
        input.history.push(HistoryMessage {
            role: ROLE_USER.to_owned(),
            kind: MESSAGE_KIND_TEXT.to_owned(),
            name: "Вася".to_owned(),
            text: "Слушай, а ты вообще помнишь, что я тебе вчера писал про наш поход в горы?"
                .to_owned(),
            message_id: 10,
            ..HistoryMessage::default()
        });
        let history = build_session_history_with_limit(&input, 8);
        let messages =
            build_initial_messages_with_tool_prompt(&input, &history, ToolPromptMode::Native)
                .expect("messages");
        let guard = reply_leak_guard(&messages, &input);

        let completion =
            |content: &str| json!({ "choices": [{ "message": { "content": content } }] });
        let failure = |content: &str| {
            let err =
                extract_final_answer_for_provider(&completion(content), PROVIDER_AIFARM, &guard)
                    .expect_err("leaked reply must not pass");
            assert_eq!(
                retryable_reason(err.as_ref()),
                Some(FailureReason::ModelOutputRejected),
                "{content}"
            );
            err.to_string()
        };

        // The rendered contract, tag-less as the Telegram sanitizer would send it.
        assert!(
            failure("Ты — Плотва (женский род, если роль не задаёт иное), своя в этом Telegram-чате, а не бот-помощник и не википедия.")
                .contains("copied prompt context text")
        );
        // The custom persona from the runtime context message.
        assert!(
            failure(
                "Ну и что. Ты любишь фисташки и используешь их в качестве всего, вот и весь секрет."
            )
            .contains("copied prompt context text")
        );
        // A verbatim transcript entry and a narrated exchange.
        assert!(
            failure("Плотва, когда будет дождь у Ленки на даче, ты не в курсе?")
                .contains("copied context messages")
        );
        assert!(
            failure("Вася: помнишь поход?\nPlotva: помню.\nВот и весь разговор.")
                .contains("copied context messages")
        );

        assert_eq!(
            extract_final_answer_for_provider(
                &completion("Дождь у Ленки будет тогда, когда синоптики перестанут врать."),
                PROVIDER_AIFARM,
                &guard,
            )
            .expect("ordinary reply"),
            "Дождь у Ленки будет тогда, когда синоптики перестанут врать."
        );

        // Text beside tool calls and send_message bodies obey the same rules.
        let send = |text: &str| PendingToolStep {
            step: ToolStep {
                step: STEP_SEND_MESSAGE.to_owned(),
                text: text.to_owned(),
                ..ToolStep::default()
            },
            decision: ToolParseDecision::default(),
            native_ref: None,
        };
        let check = |text: &str, body: &str| {
            sanitize_tool_step_text(&guard, &mut text.to_owned(), &mut [send(body)])
        };
        let leak = check("", "Ты любишь фисташки и используешь их в качестве всего.")
            .expect("send_message leak");
        assert_eq!(
            retryable_reason(leak.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(
            check(
                "Ты — Плотва (женский род, если роль не задаёт иное), своя в этом Telegram-чате, а не бот-помощник и не википедия.",
                ""
            )
            .is_some()
        );
        assert!(check("щас гляну", "минутку").is_none());
        assert!(
            check(
                "Wait, looking at the system rules, I need to execute the tool properly.",
                ""
            )
            .is_some()
        );
        assert!(check("<analysis>internal deliberation", "").is_some());
        assert!(
            check(
                r#"{"output":{"data":{}},"ref":"call-1","tool":"memory_search"}
Готово."#,
                ""
            )
            .is_some()
        );
        assert!(
            check(
                r#"{"tool":"external_api","ref":"example","output":{"data":{}}}"#,
                ""
            )
            .is_none()
        );
        let mut announcement = "<think>internal deliberation</think>Секунду.".to_owned();
        assert!(sanitize_tool_step_text(&guard, &mut announcement, &mut []).is_none());
        assert_eq!(announcement, "Секунду.");
    }

    #[test]
    fn final_answer_context_leak_is_retryable_provider_failure() {
        // Copied context, not an answer wearing the transcript element: two entries in a
        // row are the transcript itself, which no re-render of a single reply produces.
        let err = extract_final_answer_for_provider(
            &json!({
                "choices": [{
                    "message": {
                        "content": "<message id=\"1\"><text>old</text></message>\n<message id=\"2\"><text>older</text></message>"
                    }
                }]
            }),
            PROVIDER_AIFARM,
            &ReplyLeakGuard::default(),
        )
        .expect_err("context leak");

        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
    }

    #[test]
    fn duplicated_final_block_is_retryable_provider_failure() {
        let block = "Плотва объясняет:\n\nПроблема P против NP остаётся главным нерешённым вопросом теории сложности. Учёные пытаются понять, можно ли каждую задачу с быстро проверяемым решением так же быстро решить, но доказательства пока нет ни для одного из двух вариантов.";
        let content = format!("Краткое введение.\n\n{block}\n\n{block}");
        let err = extract_final_answer_for_provider(
            &json!({
                "choices": [{
                    "message": { "content": content }
                }]
            }),
            PROVIDER_AIFARM,
            &ReplyLeakGuard::default(),
        )
        .expect_err("duplicated block");

        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(
            err.to_string().contains("repeated block"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn step_error_stamps_the_trace_artifact() {
        let error = aifarm_step_error_with_trace(
            Box::new(std::io::Error::other("transport failed")),
            DialogTraceArtifacts::default(),
        );
        let traced = error
            .downcast_ref::<DialogTraceError>()
            .expect("trace wrapper");

        assert_eq!(traced.trace_events()[0].error, "transport failed");
    }

    #[test]
    fn reasoning_only_completion_is_retryable_budget_exhausted() {
        let err = extract_final_answer_for_provider(
            &json!({
                "choices": [{
                    "finish_reason": "length",
                    "message": {
                        "content": "\n\n",
                        "reasoning_content": "The user wants an image. Let me think about the prompt..."
                    }
                }]
            }),
            PROVIDER_AIFARM,
            &ReplyLeakGuard::default(),
        )
        .expect_err("reasoning budget exhausted");

        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(
            err.to_string().contains("reasoning without final content"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn length_truncated_empty_completion_is_retryable_budget_exhausted() {
        // Some backends drop reasoning_content from the final payload; an empty
        // content with finish_reason="length" is still a burnt budget, not a
        // protocol violation.
        let err = extract_final_answer(
            &json!({
                "choices": [{
                    "finish_reason": "length",
                    "message": { "content": "" }
                }]
            }),
            &ReplyLeakGuard::default(),
        )
        .expect_err("length truncation");

        assert!(matches!(
            err,
            AifarmDialogError::ReasoningBudgetExhausted { reasoning_chars: 0 }
        ));
    }

    #[test]
    fn length_truncated_completion_retries_instead_of_using_partial_content() {
        let err = extract_final_answer_for_provider(
            &json!({
            "choices": [{
                "finish_reason": "length",
                "message": {
                    "content": "A partial answer that reached the output limit.",
                    "reasoning_content": "internal reasoning"
                }
            }]
            }),
            PROVIDER_AIFARM,
            &ReplyLeakGuard::default(),
        )
        .expect_err("length-truncated content must not be consumed");

        assert_eq!(
            retryable_reason(err.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(
            err.to_string().contains("output token budget exhausted"),
            "unexpected error: {err}"
        );
        // String-typed paths (the song reprompt turns errors into Material
        // strings) rely on this predicate matching both Display texts.
        assert!(crate::retry::is_truncated_model_output_message(
            &err.to_string()
        ));
        assert!(crate::retry::is_truncated_model_output_message(
            &AifarmDialogError::ReasoningBudgetExhausted { reasoning_chars: 7 }.to_string()
        ));
    }

    #[test]
    fn aifarm_trace_usage_extracts_reasoning_tokens() {
        let usage = aifarm_trace_usage(&json!({
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 1024,
                "total_tokens": 1034,
                "completion_tokens_details": { "reasoning_tokens": 1000 }
            }
        }))
        .expect("usage");

        assert_eq!(usage.thoughts_tokens, 1000);
        assert_eq!(usage.output_tokens, 1024);
    }

    #[test]
    fn final_answer_salvages_malformed_legacy_json_envelope() -> Result<(), AifarmDialogError> {
        let answer = extract_final_answer(
            &json!({
                "choices": [{
                    "message": {
                        "content": r#"{"step":"final_response","answer":"Он сказал "Привет" и ушел"}"#
                    }
                }]
            }),
            &ReplyLeakGuard::default(),
        )?;

        assert_eq!(answer, r#"Он сказал "Привет" и ушел"#);
        Ok(())
    }

    #[test]
    fn last_message_wrapper_embeds_prerendered_block_without_re_escaping() {
        // `message` is a pre-rendered, already-single-escaped XML block, exactly
        // as format_message_body produces for the current turn. The wrapper must
        // embed it verbatim, never HTML-escape it a second time.
        let block = "<message id=\"7\">\n  <original>A &amp; B &lt; C</original>\n</message>";
        let rendered =
            openplotva_prompts::render("aifarm/last_message_wrapper", &json!({ "message": block }))
                .expect("render last_message_wrapper");
        assert!(
            !rendered.contains("&amp;amp;"),
            "ampersand was re-escaped: {rendered}"
        );
        assert!(
            !rendered.contains("&amp;lt;"),
            "&lt; was re-escaped: {rendered}"
        );
        assert!(
            !rendered.contains("&lt;message"),
            "structural <message> tag was escaped: {rendered}"
        );
        assert!(
            rendered.contains(block),
            "wrapper must embed the pre-rendered block verbatim: {rendered}"
        );
    }

    #[test]
    fn native_system_prompt_does_not_duplicate_function_schemas() -> Result<(), AifarmMessageError>
    {
        let prompt = build_system_prompt_with_tool_prompt(&base_input(), ToolPromptMode::Native)?;
        assert!(prompt.contains("своя в этом Telegram-чате"));
        assert!(prompt.contains("native tool_calls по JSON-схемам"));
        assert!(prompt.contains("YouTube → youtube_summary; любая другая ссылка → crawl_url"));
        assert!(!prompt.contains("<tools>"));
        assert!(!prompt.contains("<arg name="));
        assert!(!prompt.contains("<search_citations>"));
        Ok(())
    }

    #[test]
    fn runtime_context_follows_history_and_precedes_current_media_and_message()
    -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.message.id = 11;
        input.message.text = "current question".into();
        input.history.push(HistoryMessage {
            role: ROLE_USER.into(),
            text: "earlier text".into(),
            message_id: 10,
            ..Default::default()
        });
        input
            .multimodal_images
            .push(openplotva_dialog::MultimodalImage {
                data_url: "data:image/png;base64,abc".into(),
                ..Default::default()
            });
        let messages = build_default_initial_messages(&input)?;
        let packet = &messages[1];
        let (history, tail) = packet
            .content
            .split_once("<chat_context>")
            .expect("runtime context");
        assert!(history.contains("earlier text"));
        assert!(tail.contains("Ответь на последнее сообщение:"));
        assert!(tail.contains("current question"));
        assert_eq!(packet.content.matches("<chat_context>").count(), 1);
        assert_eq!(packet.content_parts.len(), 4);
        assert!(packet.content_parts[0].text.contains("earlier text"));
        assert!(packet.content_parts[1].text.starts_with("<chat_context>"));
        assert_eq!(packet.content_parts[2].part_type, "image_url");
        assert!(
            packet.content_parts[3]
                .text
                .contains("Ответь на последнее сообщение:")
        );
        input.timestamp = Some(at(13, 5));
        input.user.full_name = "Another user".into();
        input.reference_context = vec!["new memory".into()];
        let next = build_default_initial_messages(&input)?;
        assert_eq!(messages[0].content, next[0].content);
        assert_eq!(
            history,
            next[1]
                .content
                .split_once("<chat_context>")
                .expect("context")
                .0
        );
        Ok(())
    }

    #[test]
    fn initial_dynamic_user_context_includes_current_datetime() -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.timestamp = Some(at(12, 0));

        let messages = build_initial_messages_with_options(&input, &[], true)?;

        assert_eq!(messages[1].role, "user");
        assert!(messages[1].content.starts_with("<chat_context>"));
        assert!(
            messages[1]
                .content
                .contains("<current_datetime_utc>2026-05-01T12:00:00Z</current_datetime_utc>")
        );
        Ok(())
    }

    #[test]
    fn system_prompt_defines_base_voice_and_daily_persona_layers() -> Result<(), AifarmMessageError>
    {
        let prompt = build_system_prompt_with_tool_prompt(&base_input(), ToolPromptMode::Native)?;

        assert!(prompt.contains("<base_voice>"));
        assert!(prompt.contains("<persona_layers>"));
        assert!(prompt.contains("Никакой услужливости"));
        assert!(prompt.contains("имени собеседника в начале"));
        assert!(prompt.contains("custom_persona"));
        assert!(prompt.contains("daily_persona_accent"));
        assert!(prompt.contains("Пиши строго от первого лица во всех сообщениях чата"));
        assert!(prompt.contains("В коде и дословных цитатах точно сохраняй все знаки"));
        Ok(())
    }

    #[test]
    fn explicit_image_intent_is_in_the_runtime_context() -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.message.meta.requested_tool = "draw_image".into();
        input.message.text = "Плотва, нарисуй рыбу".into();
        let messages = build_default_initial_messages(&input)?;
        assert_eq!(messages[0].role, "system");
        assert!(!messages[0].content.contains("<explicit_tool_request>"));
        assert_eq!(messages[1].role, "user");
        assert!(
            messages[1].content.contains(
                "<explicit_tool_request>The current user explicitly requested draw_image."
            )
        );
        let explicit_system = messages[0].content.clone();
        input.message.meta.requested_tool.clear();
        let ordinary = build_default_initial_messages(&input)?;
        assert_eq!(ordinary[0].content, explicit_system);
        assert!(!ordinary[1].content.contains("<explicit_tool_request>"));
        Ok(())
    }

    #[test]
    fn runtime_context_uses_names_custom_persona_and_raw_shield() {
        let input = DialogInput {
            context: DialogContext {
                chat_id: -100,
                thread_id: Some(777),
                bot_name: "Plotva".to_owned(),
                chat_title: "Main <Chat>".to_owned(),
                locale: "ru".to_owned(),
            },
            user: DialogUser {
                id: 42,
                full_name: "Alice & Bob".to_owned(),
            },
            persona: Persona {
                mood: "focused".to_owned(),
                custom_persona: "Warm but precise".to_owned(),
                persona: Some(DailyPersona {
                    name: "Daily".to_owned(),
                    background: "hidden".to_owned(),
                    ..DailyPersona::default()
                }),
                ..Persona::default()
            },
            reference_context: vec!["alpha <one>".to_owned(), "beta & two".to_owned()],
            shield_context: "<shield_context><document>support</document></shield_context>"
                .to_owned(),
            ..DialogInput::default()
        };

        let context = build_runtime_context(&input);

        assert!(context.contains("<current_user>Alice &amp; Bob</current_user>"));
        assert!(context.contains("<chat_title>Main &lt;Chat&gt;</chat_title>"));
        assert!(context.contains("<thread_id>777</thread_id>"));
        assert!(context.contains("<custom_persona>Warm but precise</custom_persona>"));
        assert!(!context.contains("<persona_name>"));
        assert!(!context.contains("<persona_tone>"));
        assert!(!context.contains("<persona_background>"));
        assert!(!context.contains("<persona_boundaries>"));
        assert!(context.contains("<shield_context><document>support</document></shield_context>"));
        assert!(context.contains(r#"<chunk index="1">alpha &lt;one&gt;</chunk>"#));
        assert!(
            context.find("<custom_persona>").expect("custom persona")
                < context.find("<shield_context>").expect("shield context")
        );
        assert!(context.contains("<current_user_id>"));
        assert!(!context.contains("chat_id"));
    }

    #[test]
    fn runtime_context_demotes_daily_persona_without_custom() {
        let mut input = base_input();
        input.persona.persona = Some(DailyPersona {
            name: "Daily Persona".to_owned(),
            tone: "Daily tone".to_owned(),
            background: "Daily background".to_owned(),
            boundaries: "Daily boundaries".to_owned(),
        });
        input.reference_context = vec!["reference".to_owned()];
        input.shield_context =
            "<shield_context><document>support</document></shield_context>".to_owned();

        let context = build_runtime_context(&input);

        assert!(context.contains("<daily_persona_accent>"));
        assert!(context.contains("<name>Daily Persona</name>"));
        // The accent is the speech-style `tone`, not the behavioural `boundaries`.
        assert!(context.contains("<accent>Daily tone</accent>"));
        assert!(context.contains("Лёгкий оттенок интонации"));
        assert!(!context.contains("Daily boundaries"));
        assert!(!context.contains("Daily background"));
        assert!(!context.contains("<hint>"));
        assert!(!context.contains("<persona_name>"));
        assert!(!context.contains("<persona_tone>"));
        assert!(!context.contains("<persona_background>"));
        assert!(!context.contains("<persona_boundaries>"));
        assert!(!context.contains("<custom_persona>"));
        assert!(
            context
                .find("<daily_persona_accent>")
                .expect("daily persona")
                < context.find("<shield_context>").expect("shield context")
        );
        assert!(
            context
                .find("<daily_persona_accent>")
                .expect("daily persona")
                < context
                    .find("<reference_context>")
                    .expect("reference context")
        );
    }

    #[test]
    fn current_turn_serializes_as_multimodal() -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.message = DialogMessage {
            id: 100,
            text: "что на картинке?".to_owned(),
            meta: ChatMessageMeta {
                attachments: vec![ChatAttachment {
                    kind: "image".to_owned(),
                    source: "message".to_owned(),
                    file_unique_id: "file-1".to_owned(),
                    ..ChatAttachment::default()
                }],
                ..ChatMessageMeta::default()
            },
            ..DialogMessage::default()
        };
        input.multimodal_images = vec![openplotva_dialog::MultimodalImage {
            file_unique_id: "file-1".to_owned(),
            data_url: "data:image/png;base64,AAAA".to_owned(),
            ..openplotva_dialog::MultimodalImage::default()
        }];
        let history = build_session_history_with_limit(&input, DEFAULT_CONTEXT_HISTORY_LIMIT);

        let messages = build_initial_messages_with_options(&input, &history, true)?;
        let current = messages.last().expect("current");
        assert!(current.content.contains("что на картинке?"));
        assert_eq!(current.content_parts.len(), 3);

        let body = serde_json::to_string(current)?;
        assert!(body.contains(r#""type":"text""#));
        assert!(body.contains(r#""type":"image_url""#));
        assert!(body.contains("data:image/png;base64,AAAA"));
        Ok(())
    }

    #[test]
    fn normalizes_openai_base_urls() {
        assert_eq!(
            normalize_chat_completions_url("http://127.0.0.1:32777/v1"),
            "http://127.0.0.1:32777/v1/chat/completions"
        );
        assert_eq!(
            normalize_chat_completions_url("http://127.0.0.1:32779/v1/"),
            "http://127.0.0.1:32779/v1/chat/completions"
        );
        assert_eq!(
            normalize_chat_completions_url("http://127.0.0.1:32777/v1/chat/completions"),
            "http://127.0.0.1:32777/v1/chat/completions"
        );
    }

    #[test]
    fn direct_request_id_body_accepts_go_shapes() {
        assert_eq!(parse_direct_request_id_body("accepted"), "");
        assert_eq!(
            parse_direct_request_id_body(r#"" req-string ""#),
            "req-string"
        );
        assert_eq!(
            parse_direct_request_id_body(r#"{"request_id":" req-object "}"#),
            "req-object"
        );
        assert_eq!(
            parse_direct_request_id_body(r#"{"requestId":" req-camel "}"#),
            "req-camel"
        );
        assert_eq!(
            parse_direct_request_id_body(r#"{"id":" req-id "}"#),
            "req-id"
        );
    }

    #[test]
    fn direct_headers_follow_go_accept_and_authorization_rules() {
        let cfg = AifarmClientConfig {
            api_key: " direct-secret ".to_owned(),
            ..AifarmClientConfig::default()
        }
        .with_defaults();

        let json_headers = direct_completion_headers(
            &cfg,
            &ChatCompletionRequest {
                stream: false,
                ..ChatCompletionRequest::default()
            },
        );
        assert_eq!(json_headers["Content-Type"], "application/json");
        assert_eq!(json_headers["Accept"], "application/json");
        assert_eq!(json_headers["Authorization"], "Bearer direct-secret");

        let sse_headers = direct_completion_headers(
            &cfg,
            &ChatCompletionRequest {
                stream: true,
                ..ChatCompletionRequest::default()
            },
        );
        assert_eq!(sse_headers["Accept"], "text/event-stream");

        let status_headers = direct_status_headers(&cfg);
        assert_eq!(status_headers["Accept"], "application/json");
        assert_eq!(status_headers["Authorization"], "Bearer direct-secret");
    }

    #[test]
    fn gemma_structured_requests_carry_nucleus_defaults() {
        assert_eq!(
            worker_nucleus_for_model("Gemma 4 26B Heretic"),
            (Some(0.95), Some(64.0))
        );
        assert_eq!(
            worker_nucleus_for_model("google/gemma-4-26b-a4b-it"),
            (Some(0.95), Some(64.0))
        );
        assert_eq!(worker_nucleus_for_model("qwen3.8-27b"), (None, None));
    }

    #[test]
    fn direct_body_serializes_openai_request_shape() {
        let body = direct_chat_completion_body(&ChatCompletionRequest {
            model: "model".to_owned(),
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content: "ping".to_owned(),
                content_parts: Vec::new(),
                ..ChatMessage::default()
            }],
            stream: false,
            ..ChatCompletionRequest::default()
        })
        .expect("direct request body");
        let value: Value = serde_json::from_slice(&body).expect("direct request json");

        assert_eq!(value["model"], "model");
        assert_eq!(value["messages"][0]["role"], "user");
        assert_eq!(value["stream"], false);
    }

    #[test]
    fn gateway_fields_reach_the_wire_only_when_configured() {
        let wire = |cfg: &AifarmClientConfig| {
            let mut request = ChatCompletionRequest {
                model: "model".to_owned(),
                ..ChatCompletionRequest::default()
            };
            normalize_request_for_client(&mut request, cfg);
            let body = direct_chat_completion_body(&request).expect("direct request body");
            serde_json::from_slice::<Value>(&body).expect("direct request json")
        };

        let plain = wire(&AifarmClientConfig::default());
        assert!(plain.get("provider").is_none());
        assert!(plain.get("reasoning").is_none());

        let configured = wire(&AifarmClientConfig {
            gateway_fields: GatewayRequestFields::from_overrides(&json!({
                "provider": {"require_parameters": true},
                "reasoning": {"enabled": false},
                "enable_thinking": false
            })),
            ..AifarmClientConfig::default()
        });
        assert_eq!(configured["provider"], json!({"require_parameters": true}));
        assert_eq!(configured["reasoning"], json!({"enabled": false}));
        assert!(configured.get("enable_thinking").is_none());
    }

    #[test]
    fn gateway_fields_ignore_non_object_overrides() {
        assert_eq!(
            GatewayRequestFields::from_overrides(&json!({"provider": "fp8", "reasoning": false})),
            GatewayRequestFields::default()
        );
    }

    #[test]
    fn resolves_direct_request_id_from_headers_before_body() {
        let mut headers = BTreeMap::new();
        headers.insert("X-Request-ID".to_owned(), " req-header ".to_owned());

        assert_eq!(
            resolve_direct_request_id(&headers, r#"{"request_id":"req-body"}"#)
                .expect("request id"),
            "req-header"
        );

        headers.clear();
        assert_eq!(
            resolve_direct_request_id(&headers, r#"{"requestId":" req-camel "}"#)
                .expect("request id"),
            "req-camel"
        );
        assert_eq!(
            resolve_direct_request_id(&headers, "accepted")
                .expect_err("missing request id")
                .to_string(),
            "direct dialog request accepted but request ID is missing"
        );
    }

    #[test]
    fn detects_capacity_errors_from_plain_or_json_bodies() {
        assert!(is_capacity_unavailable(503, "SERVICE CAPACITY UNAVAILABLE"));
        assert!(is_capacity_unavailable(
            429,
            r#"{"detail":"no slot available"}"#
        ));
        assert!(is_capacity_unavailable(
            503,
            r#"{"error":{"message":"service capacity unavailable"}}"#
        ));
        assert!(!is_capacity_unavailable(
            500,
            "service capacity unavailable"
        ));
        assert!(!is_capacity_unavailable(503, "upstream unavailable"));
    }

    #[test]
    fn direct_compatible_request_strips_llama_only_controls() {
        let request = ChatCompletionRequest {
            model: "primary".to_owned(),
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content: "ping".to_owned(),
                content_parts: Vec::new(),
                ..ChatMessage::default()
            }],
            max_tokens: 2048,
            temperature: Some(0.2),
            top_p: Some(0.95),
            repeat_penalty: Some(1.1),
            repetition_penalty: Some(1.9),
            frequency_penalty: Some(0.2),
            presence_penalty: Some(0.3),
            dry_multiplier: Some(1.4),
            dry_base: Some(1.5),
            dry_allowed_length: 2,
            include_reasoning: Some(false),
            chat_template_kwargs: Some(json!({"enable_thinking": false})),
            extra_body: Some(json!({
                "chat_template_kwargs": {"enable_thinking": false},
            })),
            ..ChatCompletionRequest::default()
        };

        let direct = direct_compatible_request(&request, " second-model ");

        assert_eq!(direct.model, "second-model");
        assert_eq!(direct.max_tokens, DEFAULT_VRAM_CLOUD_MAX_TOKENS);
        assert_eq!(direct.temperature, Some(DEFAULT_VRAM_CLOUD_TEMPERATURE));
        assert_eq!(direct.top_p, Some(DEFAULT_VRAM_CLOUD_TOP_P));
        assert_eq!(direct.top_k, Some(DEFAULT_VRAM_CLOUD_TOP_K));
        assert_eq!(direct.frequency_penalty, None);
        assert_eq!(
            direct.presence_penalty,
            Some(DEFAULT_VRAM_CLOUD_PRESENCE_PENALTY)
        );
        assert_eq!(direct.repeat_penalty, None);
        assert_eq!(
            direct.repetition_penalty,
            Some(DEFAULT_VRAM_CLOUD_REPETITION_PENALTY)
        );
        assert_eq!(direct.dry_multiplier, None);
        assert_eq!(direct.dry_base, None);
        assert_eq!(direct.dry_allowed_length, 0);
        assert_eq!(direct.include_reasoning, None);
        assert_eq!(
            direct.chat_template_kwargs,
            Some(json!({ "enable_thinking": false }))
        );
        assert_eq!(
            direct.extra_body,
            Some(json!({ "chat_template_kwargs": {"enable_thinking": false} }))
        );
        let body = serde_json::to_value(&direct).expect("direct request JSON");
        assert_eq!(body["top_k"], json!(20));
        assert_eq!(body["repetition_penalty"], json!(1.0));
        assert!(body.get("repeat_penalty").is_none());
        assert!(body.get("frequency_penalty").is_none());
    }

    #[test]
    fn direct_status_endpoint_uses_go_status_path() {
        assert_eq!(
            direct_status_endpoint("https://example.test/v1/chat/completions?x=1", " req-1 "),
            "https://example.test/v1/status/req-1"
        );
        assert_eq!(
            direct_status_endpoint("direct/base/", "req-2"),
            "direct/base/status/req-2"
        );
    }

    #[test]
    fn status_helpers_follow_go_known_statuses() {
        assert_eq!(normalize_status(" job_state_succeeded "), STATUS_SUCCEEDED);
        assert_eq!(normalize_status("queued"), "QUEUED");
        assert_eq!(normalize_status(" strange state "), "STRANGE STATE");
        assert!(is_queued_status("pending"));
        assert!(is_running_status("processing"));
        assert!(is_success_status("success"));
        assert!(is_failure_status("cancelled"));
        assert!(!is_failure_status("running"));
    }

    #[test]
    fn client_config_defaults_follow_go_values() {
        let cfg = AifarmClientConfig {
            priority: -10,
            ..AifarmClientConfig::default()
        }
        .with_defaults();

        assert_eq!(cfg.base_url, DEFAULT_AIFARM_BASE_URL);
        assert_eq!(cfg.service_name, DEFAULT_SERVICE_NAME);
        assert_eq!(cfg.endpoint_name, DEFAULT_ENDPOINT_NAME);
        assert_eq!(cfg.request_timeout, StdDuration::from_secs(120));
        assert_eq!(cfg.poll_interval, StdDuration::from_secs(1));
        assert_eq!(cfg.task_timeout, StdDuration::from_secs(12 * 60));
        assert_eq!(cfg.capacity_wait, StdDuration::from_secs(60));
        assert_eq!(cfg.capacity_poll_interval, StdDuration::from_secs(1));
        assert_eq!(cfg.default_model, DEFAULT_MODEL_NAME);
        assert_eq!(cfg.workload, AIFARM_WORKLOAD_DIALOG);
        assert_eq!(cfg.priority, 0);
        assert_eq!(
            cfg.endpoint("/v1/jobs/blocking"),
            format!("{DEFAULT_AIFARM_BASE_URL}/v1/jobs/blocking")
        );
    }

    #[test]
    fn discovery_job_request_forwards_headers_timeouts_and_default_model() {
        let cfg = AifarmClientConfig {
            api_key: " secret-token ".to_owned(),
            base_url: "https://discovery.example.test/".to_owned(),
            request_timeout: StdDuration::from_secs(1),
            task_timeout: StdDuration::from_secs(1),
            default_model: "default".to_owned(),
            workload: AIFARM_WORKLOAD_MEMORY.to_owned(),
            priority: DISCOVERY_PRIORITY_MEMORY,
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let job = build_discovery_job_request(
            &cfg,
            "dialog-1",
            &ChatCompletionRequest {
                messages: vec![ChatMessage {
                    role: "system".to_owned(),
                    content: "test".to_owned(),
                    content_parts: Vec::new(),
                    ..ChatMessage::default()
                }],
                response_format: Some(json!({
                    "type": "json_schema",
                    "json_schema": {"name": "plotva_step", "schema": {"type": "object"}}
                })),
                ..ChatCompletionRequest::default()
            },
        )
        .expect("discovery job request");

        assert_eq!(job.invocation.service_name, DEFAULT_SERVICE_NAME);
        assert_eq!(job.invocation.endpoint_name, DEFAULT_ENDPOINT_NAME);
        assert_eq!(job.invocation.headers["X-Request-Id"], "dialog-1");
        assert_eq!(job.invocation.headers["X-AIFarm-Workload"], "memory");
        assert_eq!(
            job.invocation.headers["Authorization"],
            "Bearer secret-token"
        );
        assert!(job.invocation.query.is_empty());
        assert_eq!(job.invocation.content_type, "application/json");
        assert_eq!(job.invocation.timeout_ms, 1000);
        assert_eq!(job.idempotency_key, "dialog-1");
        assert_eq!(job.priority, DISCOVERY_PRIORITY_MEMORY);
        assert_eq!(job.wait_for_capacity_ms, 60000);
        assert_eq!(job.capacity_poll_ms, 1000);

        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("chat completion request");
        assert_eq!(body["model"], "default");
        assert_eq!(body["stream"], false);
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(
            body["response_format"]["json_schema"]["name"],
            "plotva_step"
        );
    }

    #[test]
    fn whole_top_k_goes_on_the_wire_as_an_integer() {
        let request = ChatCompletionRequest {
            top_k: Some(20.0),
            ..ChatCompletionRequest::default()
        };
        let job = build_discovery_job_request(
            &AifarmClientConfig::default().with_defaults(),
            "top-k",
            &request,
        )
        .expect("Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("request JSON");
        assert_eq!(body["top_k"].as_i64(), Some(20));

        let traced = serde_json::to_value(RedactedChatCompletionRequest(&request)).expect("trace");
        assert_eq!(traced["top_k"].as_i64(), Some(20));

        let fractional = ChatCompletionRequest {
            top_k: Some(0.5),
            ..ChatCompletionRequest::default()
        };
        assert_eq!(
            serde_json::to_value(&fractional).expect("wire")["top_k"].as_f64(),
            Some(0.5)
        );
    }

    #[test]
    fn discovery_job_omits_message_name_only_for_incompatible_providers() {
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "tool".to_owned(),
                content: r#"{"ok":true}"#.to_owned(),
                tool_call_id: Some("call-1".to_owned()),
                name: Some("web_search".to_owned()),
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };

        for (supports_message_name, expected_name) in [(true, Some("web_search")), (false, None)] {
            let cfg = AifarmClientConfig {
                supports_message_name,
                ..AifarmClientConfig::default()
            }
            .with_defaults();
            let job = build_discovery_job_request(&cfg, "dialog-name", &request)
                .expect("Discovery job request");
            let payload = general_purpose::STANDARD
                .decode(&job.invocation.body)
                .expect("base64 body");
            let body: Value = serde_json::from_slice(&payload).expect("request JSON");

            assert_eq!(
                body["messages"][0].get("name").and_then(Value::as_str),
                expected_name
            );
            assert_eq!(body["messages"][0]["tool_call_id"], "call-1");
            assert_eq!(body["messages"][0]["content"], r#"{"ok":true}"#);
        }
    }

    fn cached_system_content(text: &str) -> Value {
        json!([{"type": "text", "text": text, "cache_control": {"type": "ephemeral"}}])
    }

    fn discovery_job_body(cfg: &AifarmClientConfig, request: &ChatCompletionRequest) -> Value {
        let job = build_discovery_job_request(cfg, "dialog-cache", request)
            .expect("Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        serde_json::from_slice(&payload).expect("request JSON")
    }

    #[test]
    fn discovery_job_marks_every_system_message_as_a_cache_breakpoint() {
        let request = ChatCompletionRequest {
            messages: vec![
                ChatMessage {
                    role: "system".to_owned(),
                    content: "Stable instructions.".to_owned(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "user".to_owned(),
                    content: "hi".to_owned(),
                    ..ChatMessage::default()
                },
                ChatMessage {
                    role: "system".to_owned(),
                    content: "Late instructions.".to_owned(),
                    ..ChatMessage::default()
                },
            ],
            ..ChatCompletionRequest::default()
        };

        let body = discovery_job_body(&AifarmClientConfig::default().with_defaults(), &request);

        assert_eq!(
            body["messages"][0]["content"],
            json!([{
                "type": "text",
                "text": "Stable instructions.",
                "cache_control": {"type": "ephemeral"},
            }])
        );
        assert_eq!(body["messages"][1]["content"], "hi");
        assert_eq!(
            body["messages"][2]["content"],
            json!([{
                "type": "text",
                "text": "Late instructions.",
                "cache_control": {"type": "ephemeral"},
            }])
        );
    }

    #[test]
    fn providers_without_cache_control_keep_plain_system_strings() {
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "system".to_owned(),
                content: "Stable instructions.".to_owned(),
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };
        let cfg = AifarmClientConfig {
            supports_cache_control: false,
            ..AifarmClientConfig::default()
        }
        .with_defaults();

        let body = discovery_job_body(&cfg, &request);

        assert_eq!(body["messages"][0]["content"], "Stable instructions.");
    }

    #[test]
    fn repeated_normalization_keeps_one_cache_breakpoint_per_system_message() {
        let cfg = AifarmClientConfig::default().with_defaults();
        let mut request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "system".to_owned(),
                content: "Stable instructions.".to_owned(),
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };

        normalize_request_for_client(&mut request, &cfg);
        normalize_request_for_client(&mut request, &cfg);

        let parts = &request.messages[0].content_parts;
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].text, "Stable instructions.");
        assert_eq!(parts[0].cache_control, Some(ephemeral_cache_control()));
    }

    #[test]
    fn the_traced_request_shows_the_cache_breakpoint_sent_on_the_wire() {
        let mut request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "system".to_owned(),
                content: "Stable instructions.".to_owned(),
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };
        normalize_request_for_client(&mut request, &AifarmClientConfig::default().with_defaults());

        let traced =
            serde_json::to_value(RedactedChatCompletionRequest(&request)).expect("traced request");

        assert_eq!(
            traced["messages"][0]["content"],
            serde_json::to_value(&request).expect("wire request")["messages"][0]["content"]
        );
        assert_eq!(
            traced["messages"][0]["content"][0]["cache_control"],
            json!({"type": "ephemeral"})
        );
    }

    #[test]
    fn system_content_parts_carry_the_cache_breakpoint_on_their_last_text_part() {
        let text_part = |text: &str| ChatContentPart {
            part_type: "text".to_owned(),
            text: text.to_owned(),
            image_url: None,
            video_url: None,
            cache_control: None,
        };
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "system".to_owned(),
                content: "first\n\nsecond".to_owned(),
                content_parts: vec![text_part("first"), text_part("second")],
                ..ChatMessage::default()
            }],
            ..ChatCompletionRequest::default()
        };

        let body = discovery_job_body(&AifarmClientConfig::default().with_defaults(), &request);

        assert_eq!(
            body["messages"][0]["content"],
            json!([
                {"type": "text", "text": "first"},
                {"type": "text", "text": "second", "cache_control": {"type": "ephemeral"}},
            ])
        );
    }

    #[test]
    fn maple_discovery_body_omits_dry_but_keeps_supported_normalization_inputs() {
        let cfg = AifarmClientConfig {
            service_name: "llm-openai-maple".to_owned(),
            endpoint_name: "chat_completions".to_owned(),
            default_model: "maple-preview-2bit-mlx".to_owned(),
            runtime_hint: "mlx".to_owned(),
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content: "ping".to_owned(),
                ..ChatMessage::default()
            }],
            max_tokens: 256,
            top_k: Some(40.0),
            repeat_penalty: Some(1.1),
            dry_multiplier: Some(0.8),
            dry_base: Some(1.75),
            dry_allowed_length: 2,
            ..ChatCompletionRequest::default()
        };

        let job = build_discovery_job_request(&cfg, "maple-1", &request)
            .expect("Maple Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("Maple request JSON");

        assert_eq!(job.invocation.service_name, "llm-openai-maple");
        assert_eq!(
            body,
            json!({
                "model": "maple-preview-2bit-mlx",
                "messages": [{"role": "user", "content": "ping"}],
                "stream": false,
                "max_tokens": 256,
                "top_k": 40,
                "repeat_penalty": 1.1
            })
        );
        assert!(body.get("dry_multiplier").is_none());
        assert!(body.get("dry_base").is_none());
        assert!(body.get("dry_allowed_length").is_none());
    }

    #[test]
    fn maple_discovery_body_scrubs_dry_from_nested_extra_body() {
        let cfg = AifarmClientConfig {
            runtime_hint: "mlx".to_owned(),
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let request = ChatCompletionRequest {
            extra_body: Some(json!({
                "dry_multiplier": 0.8,
                "dry_base": 1.75,
                "dry_allowed_length": 2,
                "dry_penalty_last_n": 4096,
                "keep": "outer",
                "extra_body": {
                    "dry_multiplier": 0.9,
                    "dry_base": 2.0,
                    "dry_allowed_length": 3,
                    "dry_penalty_last_n": 2048,
                    "keep": "nested",
                    "extra_body": {
                        "dry_multiplier": 1.0,
                        "keep": "deep"
                    }
                }
            })),
            ..ChatCompletionRequest::default()
        };

        let job = build_discovery_job_request(&cfg, "maple-extra-body", &request)
            .expect("Maple Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("Maple request JSON");

        assert_eq!(
            body["extra_body"],
            json!({
                "keep": "outer",
                "extra_body": {
                    "keep": "nested",
                    "extra_body": {"keep": "deep"}
                }
            })
        );
    }

    #[test]
    fn ninfer_discovery_body_rewrites_schema_and_legacy_controls() {
        let cfg = AifarmClientConfig {
            service_name: "llm-openai-qwen38-ninfer".to_owned(),
            endpoint_name: "chat_completions".to_owned(),
            default_model: "qwen3.8-27b".to_owned(),
            runtime_hint: "ninfer".to_owned(),
            supports_message_name: false,
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let request = ChatCompletionRequest {
            messages: vec![ChatMessage {
                role: "user".to_owned(),
                content: "ping".to_owned(),
                name: Some("operator".to_owned()),
                ..ChatMessage::default()
            }],
            response_format: Some(json!({
                "type": "json_schema",
                "json_schema": {
                    "name": "answer",
                    "schema": {
                        "type": "object",
                        "properties": {"value": {"type": "string"}},
                        "required": ["value"]
                    }
                }
            })),
            max_tokens: 256,
            temperature: Some(0.4),
            top_p: Some(0.9),
            top_k: Some(40.0),
            repeat_penalty: Some(1.1),
            repetition_penalty: Some(1.05),
            frequency_penalty: Some(0.2),
            presence_penalty: Some(0.3),
            dry_multiplier: Some(0.8),
            dry_base: Some(1.75),
            dry_allowed_length: 2,
            include_reasoning: Some(false),
            chat_template_kwargs: Some(json!({"enable_thinking": false})),
            extra_body: Some(json!({"unsupported": true})),
            ..ChatCompletionRequest::default()
        };

        let job = build_discovery_job_request(&cfg, "ninfer-1", &request)
            .expect("NInfer Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("NInfer request JSON");

        assert_eq!(job.invocation.service_name, "llm-openai-qwen38-ninfer");
        assert_eq!(body["model"], "qwen3.8-27b");
        assert_eq!(body["temperature"], 0.4);
        assert_eq!(body["top_p"], 0.9);
        assert_eq!(body["frequency_penalty"], 0.2);
        assert_eq!(body["presence_penalty"], 0.3);
        assert_eq!(body["enable_thinking"], false);
        assert_eq!(body["messages"][0].get("name"), None);
        assert!(body.get("response_format").is_none());
        assert_eq!(body["tools"][0]["function"]["name"], "answer");
        assert_eq!(
            body["tool_choice"],
            json!({"type": "function", "function": {"name": "answer"}})
        );
        assert_eq!(body["parallel_tool_calls"], false);
        for unsupported in [
            "top_k",
            "repeat_penalty",
            "repetition_penalty",
            "dry_multiplier",
            "dry_base",
            "dry_allowed_length",
            "include_reasoning",
            "chat_template_kwargs",
            "extra_body",
        ] {
            assert!(
                body.get(unsupported).is_none(),
                "unexpected NInfer field {unsupported}"
            );
        }
    }

    #[test]
    fn non_mlx_discovery_body_preserves_typed_and_extra_body_dry_controls() {
        let cfg = AifarmClientConfig {
            runtime_hint: "llama_cpp".to_owned(),
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let request = ChatCompletionRequest {
            dry_multiplier: Some(0.8),
            dry_base: Some(1.75),
            dry_allowed_length: 2,
            extra_body: Some(json!({
                "dry_multiplier": 0.9,
                "dry_penalty_last_n": 4096,
                "extra_body": {"dry_base": 2.0}
            })),
            ..ChatCompletionRequest::default()
        };

        let job = build_discovery_job_request(&cfg, "llama-extra-body", &request)
            .expect("llama.cpp Discovery job request");
        let payload = general_purpose::STANDARD
            .decode(&job.invocation.body)
            .expect("base64 body");
        let body: Value = serde_json::from_slice(&payload).expect("llama.cpp request JSON");

        assert_eq!(body["dry_multiplier"], json!(0.8));
        assert_eq!(body["dry_base"], json!(1.75));
        assert_eq!(body["dry_allowed_length"], json!(2));
        assert_eq!(
            body["extra_body"],
            request.extra_body.expect("test request has extra_body")
        );
    }

    #[test]
    fn discovery_job_request_preserves_capacity_millisecond_edges() {
        let cfg = AifarmClientConfig {
            capacity_wait: StdDuration::from_nanos(1),
            capacity_poll_interval: StdDuration::from_millis(25),
            task_timeout: StdDuration::from_nanos(1),
            ..AifarmClientConfig::default()
        }
        .with_defaults();
        let job = build_discovery_job_request(&cfg, "dialog-2", &ChatCompletionRequest::default())
            .expect("discovery job request");

        assert_eq!(job.wait_for_capacity_ms, 1);
        assert_eq!(job.capacity_poll_ms, 25);
        assert_eq!(job.invocation.timeout_ms, DEFAULT_TIMEOUT_MS);
    }

    #[tokio::test]
    async fn song_director_accepts_short_lyrics_copied_from_the_request()
    -> Result<(), Box<dyn Error>> {
        let lyrics = "[Verse]\nMorning. Новый day.\nAt home ждёт семья.";
        let response = json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": serde_json::to_string(&json!({
                        "analysis": "Synthwave with clean female vocals.",
                        "title": "Night City",
                        "vocal_language": "ru",
                        "vocals": "female",
                        "genre": "synthwave",
                        "bpm": 102,
                        "key": "",
                        "sound": ["synth bass", "gated reverb drums", "analog pads", "arpeggiated plucks", "bright lead synth"],
                        "character": ["neon mood", "nostalgic 80s", "driving"],
                        "structure": ["synth intro", "verse over a pulsing bass", "big chorus", "outro fades on the hook"],
                        "vocal_style": "clean vocals with light reverb",
                        "references": [],
                        "duration_seconds": 180,
                        "lyrics": lyrics,
                    }))?
                }
            }]
        });
        let transport = FakeTransport::new(vec![Ok(AifarmHttpResponse {
            status_code: 200,
            status_text: "OK".to_owned(),
            body: serde_json::to_vec(&response)?,
            ..AifarmHttpResponse::default()
        })]);
        let generator = AifarmStructuredJsonGenerator::with_transport(
            AifarmStructuredJsonConfig {
                client: AifarmClientConfig {
                    direct_url: "https://llm.example/v1/chat/completions".to_owned(),
                    ..AifarmClientConfig::default()
                },
                ..AifarmStructuredJsonConfig::default()
            },
            transport.clone(),
        )
        .with_prompt_store(prompt_store_with(&[(
            "music/song_director.prompt",
            "{{role \"system\"}}custom song system {{topic}}{{role \"user\"}}custom song user {{request}} {{languageHint}}",
        )]));

        let result = generator
            .optimize_song_prompt(
                openplotva_media::acestep::SongPromptRequest {
                    topic: "night city".to_owned(),
                    request_text:
                        "Спой ровно этот текст:\nMorning. Новый day.\nAt home ждёт семья."
                            .to_owned(),
                    language_hint: "en-US".to_owned(),
                    ..openplotva_media::acestep::SongPromptRequest::default()
                },
                &mut |_status| {},
            )
            .await?;

        assert_eq!(result.title, "Night City");
        assert_eq!(result.vocal_language, "ru");
        assert_eq!(result.vocals, "female");
        assert_eq!(result.duration_seconds, 180);
        assert!(
            result
                .style
                .starts_with("synthwave, female clean vocals with light reverb, synth bass"),
            "{}",
            result.style
        );
        assert!(result.style.ends_with(", 102 BPM"), "{}", result.style);
        assert_eq!(result.lyrics, lyrics);

        Ok(())
    }

    #[tokio::test]
    async fn http_client_takes_the_result_from_the_sync_submit() -> Result<(), CompletionError> {
        let completion_payload =
            r#"{"id":"cmpl-1","choices":[{"message":{"role":"assistant","content":"ok"}}]}"#;
        let transport = FakeTransport::new(vec![Ok(json_response(json!({
            "job": {
                "job_id": "job-1",
                "state": "JOB_STATE_SUCCEEDED",
                "result": {
                    "response": {
                        "status_code": 200,
                        "body": general_purpose::STANDARD.encode(completion_payload),
                        "content_type": "application/json"
                    }
                }
            }
        })))]);
        let probe = transport.clone();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                task_timeout: StdDuration::from_secs(45),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        let mut statuses = Vec::new();

        let result = client
            .complete_discovery_with_job_id(
                ChatCompletionRequest::default(),
                "dialog-1",
                &mut |status| statuses.push(status),
            )
            .await?;

        assert_eq!(completion_text(&result), Some("ok"));
        assert_eq!(
            statuses
                .iter()
                .map(|status| status.status.as_str())
                .collect::<Vec<_>>(),
            vec![STATUS_SUBMITTED, STATUS_SUCCEEDED]
        );
        let requests = probe.requests();
        assert_eq!(
            requests.len(),
            1,
            "no status poll after a finished sync submit"
        );
        let job: DiscoveryJobRequest = serde_json::from_slice(&requests[0].body)?;
        assert_eq!(job.wait_for_result_ms, 45_000);
        Ok(())
    }

    #[tokio::test]
    async fn http_client_reports_a_failed_sync_job_as_an_upstream_error() {
        let transport = FakeTransport::new(vec![Ok(json_response(json!({
            "job": {
                "job_id": "job-1",
                "state": "JOB_STATE_FAILED",
                "error": {"code": "UPSTREAM_TIMEOUT", "message": "upstream timed out"}
            }
        })))]);
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        let mut on_status = |_: StatusUpdate| {};
        let err = client
            .complete_discovery_with_job_id(
                ChatCompletionRequest::default(),
                "dialog-1",
                &mut on_status,
            )
            .await
            .expect_err("failed job must surface as an error");
        assert!(
            matches!(
                err.downcast_ref::<AifarmClientError>(),
                Some(AifarmClientError::Upstream(_))
            ),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn http_client_completes_discovery_submit_poll_flow() -> Result<(), CompletionError> {
        let completion_payload =
            r#"{"id":"cmpl-1","choices":[{"message":{"role":"assistant","content":"ok"}}]}"#;
        let transport = FakeTransport::new(vec![
            Ok(json_response(
                json!({"job_id":"job-1","state":"JOB_STATE_QUEUED"}),
            )),
            Ok(json_response(
                json!({"job":{"job_id":"job-1","state":"JOB_STATE_RUNNING"}}),
            )),
            Ok(json_response(json!({
                "job": {
                    "job_id": "job-1",
                    "state": "JOB_STATE_SUCCEEDED",
                    "result": {
                        "response": {
                            "status_code": 200,
                            "body": general_purpose::STANDARD.encode(completion_payload),
                            "content_type": "application/json"
                        }
                    }
                }
            }))),
        ]);
        let probe = transport.clone();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                poll_interval: StdDuration::from_nanos(1),
                task_timeout: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        let mut statuses = Vec::new();

        let result = client
            .complete_discovery_with_job_id(
                ChatCompletionRequest {
                    messages: vec![ChatMessage {
                        role: "system".to_owned(),
                        content: "test".to_owned(),
                        content_parts: Vec::new(),
                        ..ChatMessage::default()
                    }],
                    ..ChatCompletionRequest::default()
                },
                "dialog-1",
                &mut |status| statuses.push(status),
            )
            .await?;

        assert_eq!(result.job_id, "job-1");
        assert_eq!(result.status_code, 200);
        assert_eq!(completion_text(&result), Some("ok"));
        assert_eq!(
            statuses
                .iter()
                .map(|status| status.status.as_str())
                .collect::<Vec<_>>(),
            vec![
                STATUS_SUBMITTED,
                STATUS_QUEUED,
                STATUS_RUNNING,
                STATUS_SUCCEEDED
            ]
        );
        let requests = probe.requests();
        assert_eq!(requests[0].method, AifarmHttpMethod::Post);
        assert_eq!(
            requests[0].url,
            "https://discovery.example.test/v1/jobs/sync"
        );
        assert_eq!(requests[0].headers["Content-Type"], "application/json");
        assert_eq!(requests[1].method, AifarmHttpMethod::Get);
        assert!(
            requests[1]
                .url
                .starts_with("https://discovery.example.test/v1/jobs/job-1?wait_ms="),
            "{}",
            requests[1].url
        );
        Ok(())
    }

    #[tokio::test]
    async fn http_client_retries_discovery_capacity_before_submit() -> Result<(), CompletionError> {
        let completion_payload =
            r#"{"id":"cmpl-1","choices":[{"message":{"role":"assistant","content":"ok"}}]}"#;
        let transport = FakeTransport::new(vec![
            Ok(AifarmHttpResponse {
                status_code: 429,
                status_text: "Too Many Requests".to_owned(),
                body: br#"{"detail":"service capacity unavailable"}"#.to_vec(),
                ..AifarmHttpResponse::default()
            }),
            Ok(json_response(
                json!({"job_id":"job-1","state":"JOB_STATE_QUEUED"}),
            )),
            Ok(json_response(json!({
                "job": {
                    "job_id": "job-1",
                    "state": "JOB_STATE_SUCCEEDED",
                    "result": {
                        "response": {
                            "status_code": 200,
                            "body": general_purpose::STANDARD.encode(completion_payload)
                        }
                    }
                }
            }))),
        ]);
        let probe = transport.clone();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                poll_interval: StdDuration::from_nanos(1),
                capacity_poll_interval: StdDuration::from_nanos(1),
                task_timeout: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        let mut statuses = Vec::new();

        let result = client
            .complete_discovery_with_job_id(
                ChatCompletionRequest::default(),
                "dialog-1",
                &mut |status| {
                    statuses.push(status);
                },
            )
            .await?;

        assert_eq!(completion_text(&result), Some("ok"));
        assert_eq!(
            statuses.first().map(|status| status.message.as_str()),
            Some("waiting for Discovery service capacity")
        );
        assert_eq!(probe.requests().len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn http_client_completes_direct_accepted_poll_flow() -> Result<(), CompletionError> {
        let mut accepted_headers = BTreeMap::new();
        accepted_headers.insert("NVCF-REQID".to_owned(), "req-1".to_owned());
        let transport = FakeTransport::new(vec![
            Ok(AifarmHttpResponse {
                status_code: 202,
                status_text: "Accepted".to_owned(),
                headers: accepted_headers,
                ..AifarmHttpResponse::default()
            }),
            Ok(AifarmHttpResponse {
                status_code: 202,
                status_text: "Accepted".to_owned(),
                ..AifarmHttpResponse::default()
            }),
            Ok(AifarmHttpResponse {
                status_code: 200,
                status_text: "OK".to_owned(),
                body: br#"{"id":"cmpl-1","choices":[{"message":{"role":"assistant","content":"ok"}}]}"#.to_vec(),
                ..AifarmHttpResponse::default()
            }),
        ]);
        let probe = transport.clone();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                direct_url: "https://direct.example.test/v1/chat/completions".to_owned(),
                api_key: "secret".to_owned(),
                poll_interval: StdDuration::from_nanos(1),
                task_timeout: StdDuration::from_secs(1),
                ..AifarmClientConfig::default()
            },
            transport,
        );
        let mut statuses = Vec::new();

        let result = client
            .complete_direct_with_job_id(
                ChatCompletionRequest::default(),
                "dialog-1",
                &mut |status| {
                    statuses.push(status);
                },
            )
            .await?;

        assert_eq!(result.job_id, "req-1");
        assert_eq!(completion_text(&result), Some("ok"));
        assert_eq!(
            statuses
                .iter()
                .map(|status| status.status.as_str())
                .collect::<Vec<_>>(),
            vec![STATUS_SUBMITTED, STATUS_QUEUED, STATUS_SUCCEEDED]
        );
        let requests = probe.requests();
        assert_eq!(requests[0].method, AifarmHttpMethod::Post);
        assert_eq!(
            requests[0].url,
            "https://direct.example.test/v1/chat/completions"
        );
        assert_eq!(requests[0].headers["Authorization"], "Bearer secret");
        assert_eq!(requests[1].method, AifarmHttpMethod::Get);
        assert_eq!(
            requests[1].url,
            "https://direct.example.test/v1/status/req-1"
        );
        assert_eq!(requests[1].headers["Accept"], "application/json");
        Ok(())
    }

    #[test]
    fn discovery_envelope_resolves_nested_job_with_top_level_fallbacks() {
        let envelope = DiscoveryJobEnvelope {
            id: "top-id".to_owned(),
            job_id: "top-job".to_owned(),
            status: "top-status".to_owned(),
            state: "top-state".to_owned(),
            error: Some(json!(" top-error ")),
            result: Some(DiscoveryJobResult {
                error: None,
                response: Some(DiscoveryJobResponse {
                    status_code: 202,
                    ..DiscoveryJobResponse::default()
                }),
            }),
            job: Some(DiscoveryJob {
                id: "nested-id".to_owned(),
                ..DiscoveryJob::default()
            }),
        };

        let job = envelope.resolve_job();

        assert_eq!(job.resolved_id(), "top-job");
        assert_eq!(job.resolved_status(), "top-state");
        assert_eq!(parse_job_error(job.error.as_ref()), "top-error");
        assert_eq!(
            job.result
                .and_then(|result| result.response)
                .map(|response| response.status_code),
            Some(202)
        );
    }

    #[test]
    fn parse_job_error_accepts_go_shapes() {
        assert_eq!(parse_job_error(Some(&json!(" bad "))), "bad");
        assert_eq!(
            parse_job_error(Some(&json!({"message":" message error "}))),
            "message error"
        );
        assert_eq!(
            parse_job_error(Some(&json!({"error":" error value "}))),
            "error value"
        );
        assert_eq!(
            parse_job_error(Some(&json!({"nested":{"message":"ignored"}}))),
            r#"{"nested":{"message":"ignored"}}"#
        );
        assert_eq!(parse_job_error(None), "");
    }

    #[test]
    fn decodes_discovery_chat_completion_response_with_timings() -> Result<(), AifarmDecodeError> {
        let payload = r#"{
            "id":"cmpl-1",
            "model":"default",
            "usage":{
                "prompt_tokens":12,
                "completion_tokens":8,
                "total_tokens":20,
                "prompt_tokens_details":{"cached_tokens":4}
            },
            "timings":{
                "cache_n":4,
                "prompt_n":12,
                "prompt_ms":120,
                "prompt_per_second":100,
                "predicted_n":8,
                "predicted_ms":200,
                "predicted_per_second":40
            },
            "choices":[{"message":{"role":"assistant","content":"ok"}}]
        }"#;
        let body = general_purpose::STANDARD.encode(payload);

        let result = decode_chat_completion_response(Some(&DiscoveryJobResult {
            error: None,
            response: Some(DiscoveryJobResponse {
                status_code: 200,
                body,
                ..DiscoveryJobResponse::default()
            }),
        }))?;

        assert_eq!(result.status_code, 200);
        assert_eq!(result.raw_body, payload);
        let response = result.response.as_ref().expect("decoded response");
        assert_eq!(response["usage"]["prompt_tokens"], 12);
        assert_eq!(
            response["usage"]["prompt_tokens_details"]["cached_tokens"],
            4
        );
        assert_eq!(response["timings"]["predicted_per_second"], 40.0);
        assert_eq!(response["choices"][0]["message"]["content"], "ok");
        Ok(())
    }

    #[test]
    fn decodes_url_safe_discovery_body() -> Result<(), AifarmDecodeError> {
        let payload = r#"{"id":"cmpl-1","choices":[{"message":{"role":"assistant","content":"Процесс биологической экспансии завершён."}}]}"#;
        let body = general_purpose::URL_SAFE.encode(payload);

        let result = decode_chat_completion_response(Some(&DiscoveryJobResult {
            error: None,
            response: Some(DiscoveryJobResponse {
                status_code: 200,
                body,
                ..DiscoveryJobResponse::default()
            }),
        }))?;

        assert_eq!(result.status_code, 200);
        assert_eq!(result.raw_body, payload);
        assert!(
            result
                .response
                .as_ref()
                .and_then(|response| response["choices"][0]["message"]["content"].as_str())
                .is_some_and(|text| text.contains("Процесс"))
        );
        Ok(())
    }

    #[test]
    fn bad_discovery_status_keeps_raw_body_without_json_decode() -> Result<(), AifarmDecodeError> {
        let payload = r#"{"detail":"upstream unavailable"}"#;
        let body = general_purpose::STANDARD.encode(payload);

        let result = decode_chat_completion_response(Some(&DiscoveryJobResult {
            error: None,
            response: Some(DiscoveryJobResponse {
                status_code: 503,
                body,
                ..DiscoveryJobResponse::default()
            }),
        }))?;

        assert_eq!(result.status_code, 503);
        assert_eq!(result.raw_body, payload);
        assert_eq!(result.response, None);
        Ok(())
    }

    #[test]
    fn job_status_from_envelope_fills_error_message_from_bad_body() -> Result<(), AifarmDecodeError>
    {
        let body = general_purpose::STANDARD.encode(r#"{"detail":"upstream unavailable"}"#);
        let envelope = DiscoveryJobEnvelope {
            job: Some(DiscoveryJob {
                job_id: "job-1".to_owned(),
                state: "JOB_STATE_FAILED".to_owned(),
                result: Some(DiscoveryJobResult {
                    error: None,
                    response: Some(DiscoveryJobResponse {
                        status_code: 503,
                        body,
                        ..DiscoveryJobResponse::default()
                    }),
                }),
                ..DiscoveryJob::default()
            }),
            ..DiscoveryJobEnvelope::default()
        };

        let status = job_status_from_envelope("fallback", &envelope)?;

        assert_eq!(status.job_id, "job-1");
        assert_eq!(status.status, STATUS_FAILED);
        assert_eq!(status.http_status, 503);
        assert_eq!(status.message, "upstream unavailable");
        Ok(())
    }

    fn failed_discovery_envelope(code: &str, message: &str) -> DiscoveryJobEnvelope {
        let raw = json!({
            "job": {
                "job_id": "job-1",
                "state": "JOB_STATE_FAILED",
                "result": {"response": null, "error": {"code": code, "message": message}},
            }
        });
        serde_json::from_value(raw).expect("Discovery failed-job envelope decodes")
    }

    #[test]
    fn failed_discovery_job_reports_result_error_instead_of_a_generic_failure()
    -> Result<(), AifarmDecodeError> {
        let envelope = failed_discovery_envelope(
            "UPSTREAM_ERROR",
            "[Errno -3] Temporary failure in name resolution",
        );

        let status = discovery_status_from_envelope("fallback", &envelope)?;
        let update = job_status_from_envelope("fallback", &envelope)?;

        assert_eq!(status.error_code, "UPSTREAM_ERROR");
        assert_eq!(
            status.message,
            "UPSTREAM_ERROR: [Errno -3] Temporary failure in name resolution"
        );
        assert_eq!(update.message, status.message);
        Ok(())
    }

    #[test]
    fn unreachable_discovery_backend_is_a_typed_unavailable_error() -> Result<(), AifarmDecodeError>
    {
        for code in [
            "UPSTREAM_ERROR",
            "SERVICE_NOT_FOUND",
            "SERVICE_DISABLED",
            "ENDPOINT_NOT_FOUND",
        ] {
            let status =
                discovery_status_from_envelope("job-1", &failed_discovery_envelope(code, "down"))?;
            let error = discovery_result_from_status("job-1", &status, STATUS_FAILED)
                .expect_err("a failed job is an error");
            assert!(
                matches!(
                    error.downcast_ref::<AifarmClientError>(),
                    Some(AifarmClientError::BackendUnavailable(message)) if message == &format!("{code}: down")
                ),
                "{code} must mean the backend is unavailable, got {error:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn discovery_timeout_and_unknown_failures_stay_upstream_errors() -> Result<(), AifarmDecodeError>
    {
        for (code, expected) in [
            ("UPSTREAM_TIMEOUT", "UPSTREAM_TIMEOUT: read timed out"),
            ("INTERNAL_ERROR", "INTERNAL_ERROR: read timed out"),
        ] {
            let status = discovery_status_from_envelope(
                "job-1",
                &failed_discovery_envelope(code, "read timed out"),
            )?;
            let error = discovery_result_from_status("job-1", &status, STATUS_FAILED)
                .expect_err("a failed job is an error");
            assert!(
                matches!(
                    error.downcast_ref::<AifarmClientError>(),
                    Some(AifarmClientError::Upstream(message)) if message == expected
                ),
                "{code} got {error:?}"
            );
        }

        let bare = DiscoveryJobStatus {
            status: STATUS_FAILED.to_owned(),
            ..DiscoveryJobStatus::default()
        };
        let error = discovery_result_from_status("job-1", &bare, STATUS_FAILED)
            .expect_err("a failed job is an error");
        assert_eq!(error.to_string(), "dialog job failed");
        Ok(())
    }

    #[test]
    fn message_body_uses_conversation_graph_metadata() {
        let body = format_message_body(&HistoryMessage {
            role: ROLE_USER.to_owned(),
            kind: MESSAGE_KIND_TEXT.to_owned(),
            name: "Bob".to_owned(),
            text: "Я отвечал на сообщение Алисы".to_owned(),
            timestamp: Some(at(11, 59)),
            message_id: 10,
            thread_id: 7,
            user_id: 77,
            reply_to_id: 9,
            reply_to_name: "Alice".to_owned(),
            meta: ChatMessageMeta {
                sender_username: "bob".to_owned(),
                sender_type: SENDER_TYPE_USER.to_owned(),
                ..ChatMessageMeta::default()
            },
            ..HistoryMessage::default()
        });

        assert!(body.contains("[#10 thread:7 2026-05-01 11:59 ↩ #9 Alice]"));
        assert!(body.contains("Bob (@bob, uid:77): Я отвечал на сообщение Алисы"));
        assert!(!body.contains("sender_id"));
    }

    #[test]
    fn message_body_uses_stable_vision_attachment_handle() {
        let body = format_message_body(&HistoryMessage {
            kind: MESSAGE_KIND_TEXT.to_owned(),
            message_id: 11951604,
            text: "Что тут?".to_owned(),
            meta: ChatMessageMeta {
                message_type: "image".to_owned(),
                attachments: vec![
                    ChatAttachment {
                        kind: "image".to_owned(),
                        source: "quoted".to_owned(),
                        file_unique_id: "AQADexampleImg1".to_owned(),
                        media_group_id: "album-1".to_owned(),
                        ..ChatAttachment::default()
                    },
                    ChatAttachment {
                        kind: "video".to_owned(),
                        source: "message".to_owned(),
                        file_unique_id: "video-unique".to_owned(),
                        ..ChatAttachment::default()
                    },
                ],
                ..ChatMessageMeta::default()
            },
            ..HistoryMessage::default()
        });

        assert!(body.contains("file_id=message_11951604_image_1"));
        assert!(body.contains("file_id=message_11951604_video_2"));
        assert!(body.contains("file_unique_id=AQADexampleImg1"));
        assert!(body.contains("source=quoted media_group_id=album-1"));
    }

    #[test]
    fn runtime_context_expands_mood_alignment_and_profanity() {
        let mut input = base_input();
        input.persona.mood = "explicit_raw".to_owned();
        input.persona.profanity = true;
        let rude_prof = build_runtime_context(&input);
        assert!(rude_prof.contains("Дерзкий режим:"));
        assert!(rude_prof.contains("<profanity>Мат и жёсткие выражения разрешены"));

        input.persona.profanity = false;
        let rude_clean = build_runtime_context(&input);
        assert!(rude_clean.contains("<profanity>Без мата и грубых ругательств"));

        input.persona.mood = "friendly".to_owned();
        let friendly = build_runtime_context(&input);
        assert!(friendly.contains("Тёплый режим:"));
        assert!(friendly.contains("<profanity>Без мата и грубых ругательств"));

        input.persona.mood = "neutral".to_owned();
        input.persona.profanity = true;
        let neutral = build_runtime_context(&input);
        assert!(neutral.contains("Обычный живой режим:"));
        assert!(neutral.contains("<profanity>Допустимы разговорная резкость и мат к месту."));
    }

    #[test]
    fn initial_messages_use_tool_results_without_synthetic_assistant_tool_requests()
    -> Result<(), AifarmMessageError> {
        let now = at(12, 0);
        let mut input = base_input();
        input.user.full_name = "User".to_owned();
        input.message = DialogMessage {
            id: 10,
            text: "а теперь напиши рассказ".to_owned(),
            timestamp: Some(now),
            ..DialogMessage::default()
        };
        input.history = vec![
            HistoryMessage {
                role: ROLE_MODEL.to_owned(),
                kind: MESSAGE_KIND_TEXT.to_owned(),
                name: "Plotva".to_owned(),
                text: "делаю".to_owned(),
                timestamp: Some(now - Duration::minutes(1)),
                message_id: 9,
                ..HistoryMessage::default()
            },
            HistoryMessage {
                role: ROLE_TOOL.to_owned(),
                kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
                name: "draw_image".to_owned(),
                timestamp: Some(now - Duration::minutes(2)),
                message_id: 9,
                tool_call: Some(ToolCall {
                    name: "draw_image".to_owned(),
                    r#ref: "req-1".to_owned(),
                    output: Some(json!({"status": "queued"})),
                    ..ToolCall::default()
                }),
                ..HistoryMessage::default()
            },
            HistoryMessage {
                role: ROLE_TOOL.to_owned(),
                kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
                name: "translate_text".to_owned(),
                message_id: 8,
                tool_call: Some(ToolCall {
                    name: "translate_text".to_owned(),
                    output: Some(json!("Translation result")),
                    ..ToolCall::default()
                }),
                ..HistoryMessage::default()
            },
            HistoryMessage {
                role: ROLE_MODEL.to_owned(),
                kind: MESSAGE_KIND_TOOL_REQUEST.to_owned(),
                name: "Plotva".to_owned(),
                timestamp: Some(now - Duration::minutes(3)),
                message_id: 9,
                tool_call: Some(ToolCall {
                    name: "draw_image".to_owned(),
                    r#ref: "req-1".to_owned(),
                    input: Some(json!({"prompt":"кот"})),
                    ..ToolCall::default()
                }),
                ..HistoryMessage::default()
            },
        ];

        let history = build_session_history_with_limit(&input, DEFAULT_CONTEXT_HISTORY_LIMIT);
        let messages = build_initial_messages_with_options(&input, &history, true)?;
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].role, "user");
        assert!(messages[1].content.contains("<tool_result"));
        assert!(messages[1].content.contains("(ты):"));
        assert!(messages[1].content.contains("делаю"));
        assert!(messages[1].content.contains("а теперь напиши рассказ"));

        let rendered = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let history_and_current = messages[1..]
            .iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!rendered.contains("TOOL_REQUEST"));
        assert!(!rendered.contains("tool_calls:"));
        assert!(!history_and_current.contains("translate_text"));
        Ok(())
    }

    #[test]
    fn stored_run_python_results_carry_the_script_for_follow_up_edits()
    -> Result<(), AifarmMessageError> {
        let response = |name: &str| HistoryMessage {
            role: ROLE_TOOL.to_owned(),
            kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
            message_id: 9,
            tool_call: Some(ToolCall {
                name: name.to_owned(),
                r#ref: "call-1".to_owned(),
                input: Some(
                    json!({"step": name, "code": "plt.bar([1], [2])\nplt.savefig('a.png')"}),
                ),
                output: Some(json!({"status": "ok", "data": {"files": ["a.png"]}})),
                ..ToolCall::default()
            }),
            ..HistoryMessage::default()
        };

        let rendered = format_stored_tool_response_message(&response("run_python"))?;
        assert!(rendered.contains(r#""code":"plt.bar([1], [2])\nplt.savefig('a.png')""#));
        assert!(rendered.find("\"code\"") < rendered.find("\"output\""));

        let other = format_stored_tool_response_message(&response("web_search"))?;
        assert!(!other.contains("plt.bar"));
        Ok(())
    }

    #[test]
    fn initial_messages_skip_protocol_only_assistant_history() -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.user.full_name = "User".to_owned();
        input.message = DialogMessage {
            id: 10,
            text: "привет".to_owned(),
            ..DialogMessage::default()
        };
        input.history = vec![HistoryMessage {
            role: ROLE_MODEL.to_owned(),
            kind: MESSAGE_KIND_TEXT.to_owned(),
            name: "Plotva".to_owned(),
            text: r#"<|channel>thought<channel|><|tool_call>call:final_response{answer:<|"|>сломанный протокол<|"|>}<tool_call|>"#.to_owned(),
            ..HistoryMessage::default()
        }];

        let history = build_session_history_with_limit(&input, DEFAULT_CONTEXT_HISTORY_LIMIT);
        let messages = build_initial_messages_with_options(&input, &history, true)?;
        assert_eq!(messages.len(), 2);
        let rendered = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!rendered.contains("<|tool_call"));
        assert!(!rendered.contains("<|channel>"));
        assert!(!rendered.contains("сломанный протокол"));
        Ok(())
    }

    #[test]
    fn stored_tool_outputs_share_a_budget_newest_first() -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.message = DialogMessage {
            id: 6,
            text: "плотва нарисуй свинью".to_owned(),
            ..DialogMessage::default()
        };
        let search = |call: usize| HistoryMessage {
            role: ROLE_TOOL.to_owned(),
            kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
            message_id: 5,
            tool_call: Some(ToolCall {
                name: "web_search".to_owned(),
                r#ref: format!("call-1-{call}"),
                output: Some(json!({
                    "data": {"query": format!("query {call}"), "results": "р".repeat(20_000)},
                    "status": "ok",
                })),
                ..ToolCall::default()
            }),
            ..HistoryMessage::default()
        };
        let mut history = (0..12).rev().map(search).collect::<Vec<_>>();
        history.push(HistoryMessage {
            role: ROLE_USER.to_owned(),
            kind: MESSAGE_KIND_TEXT.to_owned(),
            name: "User".to_owned(),
            text: "найди всё про неё".to_owned(),
            message_id: 5,
            ..HistoryMessage::default()
        });
        input.history = history;

        let history = build_session_history_with_limit(&input, DEFAULT_CONTEXT_HISTORY_LIMIT);
        let outputs = history
            .iter()
            .filter_map(|turn| turn.tool_call.as_ref())
            .map(|call| (call.r#ref.as_str(), call.output.clone()))
            .collect::<Vec<_>>();
        assert_eq!(outputs.len(), 12);
        let kept = outputs
            .iter()
            .filter(|(_, output)| output.is_some())
            .map(|(call_ref, _)| *call_ref)
            .collect::<Vec<_>>();
        assert_eq!(kept, ["call-1-8", "call-1-9", "call-1-10", "call-1-11"]);
        let newest = outputs[11].1.as_ref().expect("newest output kept");
        assert_eq!(newest["status"], "ok");
        let results = newest["data"]["results"].as_str().unwrap_or_default();
        assert!(results.ends_with('…'));
        assert!(results.chars().count() < STORED_TOOL_OUTPUT_MAX_CHARS);

        let messages = build_initial_messages_with_options(&input, &history, true)?;
        let history_chars = messages[1..]
            .iter()
            .map(|message| message.content.chars().count())
            .sum::<usize>();
        assert!(
            history_chars < 20_000,
            "history rendered {history_chars} chars"
        );
        Ok(())
    }

    #[test]
    fn small_stored_tool_outputs_stay_whole() {
        let mut turns = vec![HistoryMessage {
            role: ROLE_TOOL.to_owned(),
            kind: MESSAGE_KIND_TOOL_RESPONSE.to_owned(),
            message_id: 3,
            tool_call: Some(ToolCall {
                name: "draw_image".to_owned(),
                output: Some(json!({"data": {"status": "scheduled", "queue": [1, 2]}})),
                ..ToolCall::default()
            }),
            ..HistoryMessage::default()
        }];
        let before = turns.clone();
        cap_stored_tool_outputs(&mut turns);
        assert_eq!(turns, before);
    }

    #[test]
    fn a_recognised_video_reaches_the_prompt_of_the_first_reply_to_it()
    -> Result<(), AifarmMessageError> {
        let mut input = base_input();
        input.context.thread_id = Some(40);
        input.message.id = 42;
        input.message.reply_to_id = 40;
        input.history = vec![
            HistoryMessage {
                message_id: 42,
                thread_id: 40,
                reply_to_id: 40,
                text: "make a new video from this one".to_owned(),
                ..HistoryMessage::default()
            },
            HistoryMessage {
                message_id: 40,
                text: "look".to_owned(),
                meta: ChatMessageMeta {
                    vision_description: "message_40_video_1: a heron steals a sandwich".to_owned(),
                    attachments: vec![ChatAttachment {
                        kind: "video".to_owned(),
                        source: "message".to_owned(),
                        file_unique_id: "heron".to_owned(),
                        ..ChatAttachment::default()
                    }],
                    ..ChatMessageMeta::default()
                },
                ..HistoryMessage::default()
            },
        ];

        let messages = super::build_default_initial_messages(&input)?;
        let prompt = &messages.last().expect("user message").content;

        assert!(prompt.contains("a heron steals a sandwich"), "{prompt}");
        assert!(prompt.contains("file_id=message_40_video_1"), "{prompt}");
        Ok(())
    }

    #[test]
    fn session_history_uses_shared_context_limit() {
        let now = at(12, 0);
        let mut input = base_input();
        input.message = DialogMessage {
            id: 101,
            text: "current".to_owned(),
            timestamp: Some(now + Duration::minutes(1)),
            ..DialogMessage::default()
        };
        input.history = (0..100)
            .map(|i| HistoryMessage {
                role: ROLE_USER.to_owned(),
                kind: MESSAGE_KIND_TEXT.to_owned(),
                name: "User".to_owned(),
                text: "message".to_owned(),
                timestamp: Some(now - Duration::minutes(i)),
                message_id: 100 - i as i32,
                ..HistoryMessage::default()
            })
            .collect();

        let history = build_session_history_with_limit(&input, DEFAULT_CONTEXT_HISTORY_LIMIT);
        assert_eq!(history.len(), DEFAULT_CONTEXT_HISTORY_LIMIT);
        assert_eq!(history[0].message_id, 70);
        assert_eq!(history[history.len() - 2].message_id, 100);
        assert_eq!(history[history.len() - 1].message_id, 101);
    }

    #[tokio::test]
    async fn chat_step_forces_only_an_available_native_tool_for_an_explicit_action()
    -> Result<(), CompletionError> {
        for (required, disabled, final_step, forced) in [
            ("draw_image", false, false, true),
            ("draw_image", true, false, false),
            ("draw_image", false, true, false),
            ("not_advertised", false, false, false),
        ] {
            let (provider, transport, _) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": "answer"}}]}),
                AifarmDialogConfig::default(),
            );
            let mut input = base_input();
            input.disable_tools = disabled;
            crate::ChatStepProvider::run_chat_step(
                &provider,
                ChatStepRequest {
                    required_tool: Some(required.into()),
                    preferred_target: None,
                    input,
                    transcript: Vec::new(),
                    tools: if final_step {
                        ToolsMode::FinalOnly
                    } else {
                        ToolsMode::Native(native_tool_values(&["draw_image"]).expect("draw tool"))
                    },
                    iteration: 2,
                },
            )
            .await?;
            let requests = transport.requests();
            let body: Value = serde_json::from_slice(&requests[0].body).expect("request JSON");
            assert_eq!(
                body["tool_choice"].is_object(),
                forced,
                "{required}, disabled={disabled}, final={final_step}: {body}"
            );
            if forced {
                assert_eq!(
                    body["tool_choice"],
                    json!({"type": "function", "function": {"name": "draw_image"}})
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_parses_native_tool_calls_without_publishing_adjacent_text()
    -> Result<(), CompletionError> {
        let (provider, transport, toolbox) = direct_dialog_provider(
            json!({
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "щас гляну",
                        "tool_calls": [{
                            "id": "call-abc",
                            "type": "function",
                            "function": {
                                "name": "web_search",
                                "arguments": "{\"query\": \"когда солнцестояние\"}"
                            }
                        }]
                    }
                }]
            }),
            AifarmDialogConfig::default(),
        );
        let request = openplotva_dialog::ChatStepRequest {
            required_tool: None,
            preferred_target: None,
            input: base_input(),
            transcript: Vec::new(),
            tools: openplotva_dialog::ToolsMode::Native(
                native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
            ),
            iteration: 1,
        };

        let output = crate::ChatStepProvider::run_chat_step(&provider, request).await?;

        assert_eq!(output.text, "");
        assert_eq!(output.tool_calls.len(), 1);
        assert_eq!(output.tool_calls[0].id, "call-abc");
        assert_eq!(output.tool_calls[0].step.step, STEP_WEB_SEARCH);
        assert_eq!(output.tool_calls[0].step.query, "когда солнцестояние");
        assert!(!output.tool_calls[0].salvaged);
        assert!(output.trace.is_some());
        // The step never executes tools — the loop belongs to the session engine.
        assert!(toolbox.web_search_queries().is_empty());
        let sent = transport.requests();
        assert_eq!(sent.len(), 1);
        let body: Value = serde_json::from_slice(&sent[0].body).expect("request json");
        assert!(
            body.get("tools")
                .and_then(Value::as_array)
                .is_some_and(|tools| !tools.is_empty()),
            "native step carries the tools array"
        );
        Ok(())
    }

    fn bot_history_reply(message_id: i32, text: &str) -> HistoryMessage {
        HistoryMessage {
            role: ROLE_MODEL.to_owned(),
            kind: MESSAGE_KIND_TEXT.to_owned(),
            name: "Плотва".to_owned(),
            text: text.to_owned(),
            message_id,
            ..HistoryMessage::default()
        }
    }

    #[tokio::test]
    async fn chat_step_resamples_once_a_reply_that_opens_like_a_recent_one() {
        let reply = "Ха-ха, Моська, ну ты и философ!";
        for (resample_verdict, rejected) in [("", true), ("repeated_opening", false)] {
            let (provider, _, _) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": reply}}]}),
                AifarmDialogConfig::default(),
            );
            let mut input = base_input();
            input.history.push(bot_history_reply(
                10,
                "Моська, ну ты и мастер подколоть! 😂",
            ));
            input.resample_verdict = resample_verdict.to_owned();
            let result = crate::ChatStepProvider::run_chat_step(
                &provider,
                ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input,
                    transcript: Vec::new(),
                    tools: ToolsMode::Native(
                        native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                    ),
                    iteration: 1,
                },
            )
            .await;
            match result {
                Err(error) => {
                    assert!(rejected, "re-sample {resample_verdict:?} must be delivered");
                    assert_eq!(
                        retryable_reason(error.as_ref()),
                        Some(FailureReason::ModelOutputRejected)
                    );
                    assert_eq!(rejection_verdict_for(error.as_ref()), "repeated_opening");
                }
                Ok(output) => {
                    assert!(!rejected, "first sample must be rejected");
                    assert_eq!(output.text, reply);
                }
            }
        }
    }

    #[tokio::test]
    async fn chat_step_delivers_the_reply_as_the_model_wrote_it() -> Result<(), CompletionError> {
        let reply = "Моська, ну ты и философ! 😂 Песок там твёрдый, верблюдам нормально.";
        let (provider, _, _) = direct_dialog_provider(
            json!({"choices": [{"message": {"role": "assistant", "content": reply}}]}),
            AifarmDialogConfig::default(),
        );
        let output = crate::ChatStepProvider::run_chat_step(
            &provider,
            ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: ToolsMode::Native(
                    native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await?;
        assert_eq!(output.text, reply);
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_never_resamples_a_custom_persona_reply() -> Result<(), CompletionError> {
        let reply = "(я чувствую, как дождь стучит по крыше)";
        let (provider, _, _) = direct_dialog_provider(
            json!({"choices": [{"message": {"role": "assistant", "content": reply}}]}),
            AifarmDialogConfig::default(),
        );
        let mut input = base_input();
        input.persona.custom_persona = "Ученица и помощник".to_owned();
        input
            .history
            .push(bot_history_reply(10, "(я чувствую, как ветер шумит)"));
        let output = crate::ChatStepProvider::run_chat_step(
            &provider,
            ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input,
                transcript: Vec::new(),
                tools: ToolsMode::Native(
                    native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await?;
        assert_eq!(output.text, reply);
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_resamples_a_generation_announced_without_a_call() {
        let reply = "Рисую твою радужную пещеру! 🎨";
        let draw_call = vec![
            SessionMessage::Assistant {
                text: String::new(),
                tool_calls: vec![openplotva_dialog::SessionToolCall {
                    id: "call-1".to_owned(),
                    name: "draw_image".to_owned(),
                    arguments: json!({"caption": "Пещера", "prompt": "rainbow cave"}),
                }],
            },
            SessionMessage::ToolResult {
                tool_call_id: "call-1".to_owned(),
                name: "draw_image".to_owned(),
                content: json!({"status": "queued"}).to_string(),
            },
        ];
        for (transcript, rejected) in [(Vec::new(), true), (draw_call, false)] {
            let (provider, _, _) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": reply}}]}),
                AifarmDialogConfig::default(),
            );
            let iteration = if transcript.is_empty() { 1 } else { 2 };
            let result = crate::ChatStepProvider::run_chat_step(
                &provider,
                ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input: base_input(),
                    transcript,
                    tools: ToolsMode::Native(
                        native_tool_values(&["draw_image"]).expect("draw tool"),
                    ),
                    iteration,
                },
            )
            .await;
            match result {
                Err(error) => {
                    assert!(rejected, "a started generation may be announced");
                    assert_eq!(rejection_verdict_for(error.as_ref()), "unexecuted_action");
                }
                Ok(output) => {
                    assert!(!rejected, "an unstarted generation must be re-sampled");
                    assert_eq!(output.text, reply);
                }
            }
        }
    }

    #[tokio::test]
    async fn chat_step_keeps_native_tool_and_drops_reasoning_only_intermediate()
    -> Result<(), CompletionError> {
        let (provider, _transport, _toolbox) = direct_dialog_provider(
            json!({
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "thought\n<channel|>",
                        "tool_calls": [{
                            "id": "call-react",
                            "type": "function",
                            "function": {
                                "name": "react_to_message",
                                "arguments": "{\"emoji\": \"😂\", \"message_id\": 6877}"
                            }
                        }]
                    }
                }]
            }),
            AifarmDialogConfig::default(),
        );
        let output = crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Native(
                    openplotva_dialog::chat_completion_tools_for_specs(&[
                        SESSION_REACT_TO_MESSAGE_SPEC,
                    ])
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<Vec<_>, _>>()
                    .expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await?;

        assert_eq!(output.text, "");
        assert_eq!(output.tool_calls.len(), 1);
        assert_eq!(output.tool_calls[0].id, "call-react");
        assert_eq!(output.tool_calls[0].step.step, STEP_REACT_TO_MESSAGE);
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_returns_the_reply_written_beside_a_lone_reaction()
    -> Result<(), CompletionError> {
        let react = json!({
            "id": "call-react",
            "type": "function",
            "function": {
                "name": "react_to_message",
                "arguments": "{\"emoji\": \"👍\", \"message_id\": 6877}"
            }
        });
        let search = json!({
            "id": "call-search",
            "type": "function",
            "function": {"name": "web_search", "arguments": "{\"query\": \"поезд\"}"}
        });
        for (calls, expected) in [
            (vec![react.clone()], "Поезд в шесть, успеешь."),
            (vec![react, search], ""),
        ] {
            let (provider, _transport, _toolbox) = direct_dialog_provider(
                json!({"choices": [{"message": {
                    "role": "assistant",
                    "content": "Поезд в шесть, успеешь.",
                    "tool_calls": calls,
                }}]}),
                AifarmDialogConfig::default(),
            );
            let output = crate::ChatStepProvider::run_chat_step(
                &provider,
                ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input: base_input(),
                    transcript: Vec::new(),
                    tools: ToolsMode::Native(
                        native_tool_values(&[STEP_WEB_SEARCH, STEP_REACT_TO_MESSAGE])
                            .expect("tool defs"),
                    ),
                    iteration: 1,
                },
            )
            .await?;
            assert_eq!(output.text, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_synthesizes_duplicate_native_call_ids_deterministically()
    -> Result<(), CompletionError> {
        let (provider, _transport, _toolbox) = direct_dialog_provider(
            json!({
                "choices": [{"message": {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {"id": "dup", "type": "function", "function": {
                            "name": "web_search", "arguments": "{\"query\":\"one\"}"
                        }},
                        {"id": "dup", "type": "function", "function": {
                            "name": "web_search", "arguments": "{\"query\":\"two\"}"
                        }}
                    ]
                }}]
            }),
            AifarmDialogConfig::default(),
        );
        let output = crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Native(
                    native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                ),
                iteration: 2,
            },
        )
        .await?;

        assert_eq!(output.tool_calls.len(), 2);
        assert_eq!(output.tool_calls[0].id, "dup");
        assert_eq!(output.tool_calls[1].id, "call-2-1");
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_native_tool_parse_errors_are_retryable_protocol_failures() {
        let (provider, _transport, _toolbox) = direct_dialog_provider(
            json!({
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": "call-bad",
                            "type": "function",
                            "function": {
                                "name": "history_search (retry with shorter query)",
                                "arguments": "{\"query\": \"cherry_example\"}"
                            }
                        }]
                    }
                }]
            }),
            AifarmDialogConfig::default(),
        );

        let error = crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Native(
                    native_tool_values(&[STEP_HISTORY_SEARCH]).expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await
        .expect_err("a malformed native tool call must be re-sampled on the same model");

        assert_eq!(
            crate::retry::retryable_reason(error.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(error.to_string().contains("tool protocol error"), "{error}");
    }

    #[tokio::test]
    async fn chat_step_final_only_never_yields_tool_calls_or_empty_text()
    -> Result<(), CompletionError> {
        // The forced-final pass must not interpret tool-call markup: the
        // session engine reads only `text` there, so salvaged calls with an
        // emptied text would look like an empty provider answer.
        let response = json!({
            "choices": [{"message": {
                "role": "assistant",
                "content": "почти забыла <tool_call>{\"name\": \"web_search\", \"arguments\": {\"query\": \"солнцестояние\"}}</tool_call>"
            }}]
        });
        let (provider, _transport, _) =
            direct_dialog_provider(response, AifarmDialogConfig::default());

        let output = crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::FinalOnly,
                iteration: 3,
            },
        )
        .await?;

        assert!(output.tool_calls.is_empty(), "{:?}", output.tool_calls);
        assert_eq!(output.text, "почти забыла");
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_final_only_keeps_the_system_prompt_and_drops_the_tools_array()
    -> Result<(), CompletionError> {
        let transcript = vec![
            openplotva_dialog::SessionMessage::Assistant {
                text: "щас гляну".to_owned(),
                tool_calls: vec![openplotva_dialog::SessionToolCall {
                    id: "call-abc".to_owned(),
                    name: STEP_WEB_SEARCH.to_owned(),
                    arguments: json!({"query": "солнцестояние"}),
                }],
            },
            openplotva_dialog::SessionMessage::ToolResult {
                tool_call_id: "call-abc".to_owned(),
                name: STEP_WEB_SEARCH.to_owned(),
                content: "{\"status\":\"ok\"}".to_owned(),
            },
            openplotva_dialog::SessionMessage::InjectedUser {
                rendered: "<message id=\"7\">ну что там?</message>".to_owned(),
            },
        ];
        let text_response = json!({
            "choices": [{"message": {"role": "assistant", "content": "готово"}}]
        });

        let (native_provider, native_transport, _) =
            direct_dialog_provider(text_response.clone(), AifarmDialogConfig::default());
        crate::ChatStepProvider::run_chat_step(
            &native_provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: transcript.clone(),
                tools: openplotva_dialog::ToolsMode::Native(
                    native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                ),
                iteration: 2,
            },
        )
        .await?;

        let (final_provider, final_transport, _) =
            direct_dialog_provider(text_response, AifarmDialogConfig::default());
        let output = crate::ChatStepProvider::run_chat_step(
            &final_provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript,
                tools: openplotva_dialog::ToolsMode::FinalOnly,
                iteration: 3,
            },
        )
        .await?;
        assert_eq!(output.text, "готово");
        assert!(output.tool_calls.is_empty());

        let native_body: Value =
            serde_json::from_slice(&native_transport.requests()[0].body).expect("native json");
        let final_body: Value =
            serde_json::from_slice(&final_transport.requests()[0].body).expect("final json");
        // Forced-final keeps the tool-aware system prompt byte-identical so the
        // prompt-cache prefix survives; only the request-level tools differ.
        assert_eq!(
            native_body["messages"][0], final_body["messages"][0],
            "system prompt must not change between native and final-only steps"
        );
        assert!(
            final_body
                .get("tools")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty),
            "final-only step omits the tools array"
        );

        // Native transcript tail: assistant tool_calls with preserved ids and
        // string-encoded arguments, tool-role result, injected user message.
        let native_messages = native_body["messages"].as_array().expect("messages");
        let tail = &native_messages[native_messages.len() - 3..];
        assert_eq!(tail[0]["role"], "assistant");
        assert_eq!(tail[0]["content"], "щас гляну");
        assert_eq!(tail[0]["tool_calls"][0]["id"], "call-abc");
        assert_eq!(
            tail[0]["tool_calls"][0]["function"]["arguments"],
            "{\"query\":\"солнцестояние\"}"
        );
        assert_eq!(tail[1]["role"], "tool");
        assert_eq!(tail[1]["tool_call_id"], "call-abc");
        assert_eq!(tail[2]["role"], "user");

        // Final-only transcript renders as plain-text context blocks instead.
        let final_messages = final_body["messages"].as_array().expect("messages");
        let rendered = final_messages
            .iter()
            .map(|message| message["content"].as_str().unwrap_or_default().to_owned())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(rendered.contains("<tool_result name=\"web_search\" ref=\"call-abc\">"));
        assert!(
            final_messages
                .iter()
                .all(|message| message.get("tool_call_id").is_none()),
            "no native tool roles without a tools array"
        );
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_rejects_textual_tool_calls_without_executing_them() {
        for content in [
            "<tool_call>draw_image{prompt:\"cat\"}</tool_call>",
            "<react_to_message emoji=\"🤣\" message_id=\"42\" />",
            "<react_to_message emoji=\"🤣\" message_id=\"42\" />\n<send_message text=\"Проверяю.\" />",
            "<call><tool_name>react_to_message</tool_name><arguments><emoji>🤣</emoji><message_id>42</message_id></arguments></call>",
            "<send_message><text>Сейчас гляну</text></send_message><understand_media><file_id>message_42_video_1</file_id></understand_media>",
        ] {
            let (provider, _, toolbox) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": content}}]}),
                AifarmDialogConfig::default(),
            );
            let error = crate::ChatStepProvider::run_chat_step(
                &provider,
                openplotva_dialog::ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input: base_input(),
                    transcript: Vec::new(),
                    tools: openplotva_dialog::ToolsMode::Native(
                        native_tool_values(&[STEP_WEB_SEARCH]).expect("tool defs"),
                    ),
                    iteration: 1,
                },
            )
            .await
            .expect_err("text cannot execute a tool");
            assert_eq!(
                crate::retry::retryable_reason(error.as_ref()),
                Some(FailureReason::ModelOutputRejected)
            );
            assert!(toolbox.web_search_queries().is_empty());
        }
    }

    #[tokio::test]
    async fn transport_retries_once_when_the_connection_drops_before_a_response() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let server = std::thread::spawn(move || {
            let (mut dropped, _) = listener.accept().expect("first connection");
            let mut buffer = [0_u8; 4096];
            let _ = dropped.read(&mut buffer);
            drop(dropped);
            let (mut served, _) = listener.accept().expect("retried connection");
            let _ = served.read(&mut buffer);
            served
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                .expect("respond");
        });

        let response = ReqwestAifarmTransport::default()
            .send(AifarmHttpRequest {
                method: AifarmHttpMethod::Post,
                url: format!("http://{address}/v1/jobs/sync"),
                headers: BTreeMap::new(),
                body: b"{}".to_vec(),
                retry_on_connection_drop: true,
            })
            .await
            .expect("the retried request succeeds");
        server.join().expect("server thread");

        assert_eq!(response.status_code, 200);
        assert_eq!(response.body, b"ok".to_vec());
    }

    #[tokio::test]
    async fn transport_leaves_requests_without_the_retry_flag_to_the_caller() {
        use std::io::Read;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let server = std::thread::spawn(move || {
            let (mut dropped, _) = listener.accept().expect("only connection");
            let mut buffer = [0_u8; 4096];
            let _ = dropped.read(&mut buffer);
        });

        let result = ReqwestAifarmTransport::default()
            .send(AifarmHttpRequest {
                method: AifarmHttpMethod::Post,
                url: format!("http://{address}/v1/chat/completions"),
                headers: BTreeMap::new(),
                body: b"{}".to_vec(),
                retry_on_connection_drop: false,
            })
            .await;
        server.join().expect("server thread");

        assert!(result.is_err(), "a direct completion is not sent twice");
    }

    async fn forced_draw_step(
        content: &str,
        textual_tool_calls: bool,
    ) -> Result<ChatStepOutput, CompletionError> {
        let (provider, _, _) = direct_dialog_provider(
            json!({"choices": [{"message": {"role": "assistant", "content": content}}]}),
            AifarmDialogConfig::default(),
        );
        let mut input = base_input();
        input.textual_tool_calls = textual_tool_calls;
        crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: Some(STEP_DRAW_IMAGE.to_owned()),
                preferred_target: None,
                input,
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Native(
                    native_tool_values(&[STEP_WEB_SEARCH, STEP_DRAW_IMAGE]).expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await
    }

    #[tokio::test]
    async fn forced_tool_arguments_written_as_markup_become_that_tool_call() {
        let output = forced_draw_step(
            "<caption>Золотая кошка</caption>\n<prompt>A golden cat with a heart pattern</prompt>",
            true,
        )
        .await
        .expect("forced call executes");

        assert_eq!(output.tool_calls.len(), 1);
        let call = &output.tool_calls[0];
        assert_eq!(call.step.step, STEP_DRAW_IMAGE);
        assert_eq!(call.step.prompt, "A golden cat with a heart pattern");
        assert_eq!(call.step.caption, "Золотая кошка");
        assert!(call.salvaged);
        assert_eq!(output.text, "");

        let wrapped = forced_draw_step(
            "<caption>Хеллоуинский персонаж</caption>\n<file_ids>[\"message_42_image_1\"]</file_ids>\n<prompt>Make it spooky</prompt>\n</function>\n</tool_call>",
            true,
        )
        .await
        .expect("the engine's call closers do not hide the call");
        assert_eq!(wrapped.tool_calls.len(), 1);
        assert_eq!(wrapped.tool_calls[0].step.prompt, "Make it spooky");
        assert_eq!(
            wrapped.tool_calls[0].step.file_ids,
            vec!["message_42_image_1".to_owned()]
        );

        let commented = forced_draw_step(
            "<caption>Кот</caption>\n<prompt>A cat on a roof</prompt></function></tool_call>\nДержи кота на крыше.",
            true,
        )
        .await
        .expect("text after the closed call accompanies it");
        assert_eq!(commented.tool_calls.len(), 1);
        assert_eq!(commented.tool_calls[0].step.prompt, "A cat on a roof");
        assert_eq!(commented.text, "Держи кота на крыше.");

        for named in [
            "<arg name=\"caption\">Кот</arg>\n<arg name=\"prompt\">A cat on a roof</arg></function></tool_call>",
            "<parameter=caption>Кот</parameter>\n<parameter=prompt>A cat on a roof</parameter>",
            "<parameter name='caption'>Кот</parameter><parameter name='prompt'>A cat on a roof</parameter>",
        ] {
            let output = forced_draw_step(named, true)
                .await
                .expect("named argument elements are that tool's arguments");
            assert_eq!(output.tool_calls.len(), 1, "{named}");
            assert_eq!(output.tool_calls[0].step.caption, "Кот");
            assert_eq!(output.tool_calls[0].step.prompt, "A cat on a roof");
        }
    }

    #[tokio::test]
    async fn forced_tool_argument_markup_needs_the_model_flag_and_only_its_parameters() {
        let without_flag = forced_draw_step(
            "<caption>Золотая кошка</caption>\n<prompt>A golden cat</prompt>",
            false,
        )
        .await
        .map(|output| output.tool_calls.len())
        .unwrap_or_default();
        assert_eq!(without_flag, 0);

        let foreign_tag =
            forced_draw_step("<caption>Золотая кошка</caption>\n<mood>happy</mood>", true)
                .await
                .map(|output| output.tool_calls.len())
                .unwrap_or_default();
        assert_eq!(foreign_tag, 0);

        let prose = forced_draw_step("Сейчас нарисую <prompt>a cat</prompt>", true)
            .await
            .map(|output| output.tool_calls.len())
            .unwrap_or_default();
        assert_eq!(prose, 0);

        let unclosed_prose = forced_draw_step("<prompt>a cat</prompt>\nВот кот", true)
            .await
            .map(|output| output.tool_calls.len())
            .unwrap_or_default();
        assert_eq!(
            unclosed_prose, 0,
            "text after an unclosed call stays ambiguous"
        );
    }

    #[tokio::test]
    async fn gemma_call_syntax_runs_as_a_tool_or_is_resampled_but_never_delivered() {
        let content = "<think>\n</think>draw_image{caption:<|\"|>Мигающие мельницы<|\"|>,prompt:<|\"|>Surreal windmills flashing like strobe lights.<|\"|>}";
        let step = |textual_tool_calls: bool, tools: openplotva_dialog::ToolsMode| async move {
            let (provider, _, _) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": content}}]}),
                AifarmDialogConfig::default(),
            );
            let mut input = base_input();
            input.textual_tool_calls = textual_tool_calls;
            crate::ChatStepProvider::run_chat_step(
                &provider,
                openplotva_dialog::ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input,
                    transcript: Vec::new(),
                    tools,
                    iteration: 1,
                },
            )
            .await
        };
        let native = || {
            openplotva_dialog::ToolsMode::Native(
                native_tool_values(&[STEP_WEB_SEARCH, STEP_DRAW_IMAGE]).expect("tool defs"),
            )
        };

        let executed = step(true, native()).await.expect("the call runs");
        assert_eq!(executed.tool_calls.len(), 1);
        assert_eq!(executed.tool_calls[0].step.step, STEP_DRAW_IMAGE);
        assert_eq!(executed.text, "");

        for (textual, tools) in [
            (false, native()),
            (true, openplotva_dialog::ToolsMode::FinalOnly),
        ] {
            let error = step(textual, tools).await.expect_err("never a reply");
            assert_eq!(
                crate::retry::retryable_reason(error.as_ref()),
                Some(FailureReason::ModelOutputRejected)
            );
        }
    }

    #[tokio::test]
    async fn chat_step_executes_textual_tool_calls_for_models_that_write_them() {
        for content in [
            "<react_to_message emoji=\"🤣\" message_id=\"42\" />",
            "<call><tool_name>react_to_message</tool_name><arguments><emoji>🤣</emoji><message_id>42</message_id></arguments></call>",
        ] {
            let (provider, _, _) = direct_dialog_provider(
                json!({"choices": [{"message": {"role": "assistant", "content": content}}]}),
                AifarmDialogConfig::default(),
            );
            let mut input = base_input();
            input.textual_tool_calls = true;
            let output = crate::ChatStepProvider::run_chat_step(
                &provider,
                openplotva_dialog::ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input,
                    transcript: Vec::new(),
                    tools: openplotva_dialog::ToolsMode::Native(
                        native_tool_values(&[STEP_WEB_SEARCH, STEP_REACT_TO_MESSAGE])
                            .expect("tool defs"),
                    ),
                    iteration: 1,
                },
            )
            .await
            .expect("textual call executes");

            assert_eq!(output.tool_calls.len(), 1, "{content}");
            assert_eq!(output.tool_calls[0].step.step, STEP_REACT_TO_MESSAGE);
            assert!(output.tool_calls[0].salvaged);
            assert!(!output.tool_calls[0].id.trim().is_empty());
            assert_eq!(
                output.trace.as_ref().map(|trace| trace.error.as_str()),
                Some(""),
                "an executed textual call is not a rejected sample"
            );
        }
    }

    #[test]
    fn native_calls_ignore_textual_preamble_calls_and_drafts() {
        let response = json!({"choices": [{"message": {
            "content": "<send_message text=\"Do not publish this draft\" />",
            "tool_calls": [{"id": "native-search", "type": "function", "function": {
                "name": "web_search", "arguments": "{\"query\":\"facts\"}"
            }}]
        }}]});
        let ToolStepSelection::Steps { steps, text } =
            first_choice_tool_steps(&response, false).expect("native calls")
        else {
            panic!("expected native call");
        };
        assert!(text.is_empty());
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step.step, STEP_WEB_SEARCH);
        assert_eq!(steps[0].native_ref.as_deref(), Some("native-search"));
    }

    #[test]
    fn the_verdict_comes_from_the_error_variant_not_from_quoted_model_text() {
        let leak: Box<dyn std::error::Error + Send + Sync> =
            Box::new(AifarmDialogError::FinalAnswerContextLeak);
        assert_eq!(rejection_verdict_for(leak.as_ref()), "context_leak");

        let pathological: Box<dyn std::error::Error + Send + Sync> = Box::new(
            AifarmDialogError::FinalAnswerPathological("repeated block".to_owned()),
        );
        assert_eq!(rejection_verdict_for(pathological.as_ref()), "pathological");

        // The tail of a protocol error quotes what the model wrote; that text must not
        // choose the verdict.
        let quoted: Box<dyn std::error::Error + Send + Sync> =
            Box::new(AifarmDialogError::Response(
                "tool protocol error: returned only copied context messages".to_owned(),
            ));
        assert_eq!(rejection_verdict_for(quoted.as_ref()), "protocol_only");

        let budget: Box<dyn std::error::Error + Send + Sync> =
            Box::new(AifarmDialogError::OutputBudgetExhausted { output_chars: 12 });
        assert_eq!(rejection_verdict_for(budget.as_ref()), "budget_exhausted");
    }

    #[test]
    fn bad_words_come_from_a_named_preset_or_an_explicit_list() {
        let preset = resolve_bad_words(Some(&json!("dialog_scaffolding")));
        assert_eq!(preset.len(), DIALOG_SCAFFOLDING_BAD_WORDS.len());
        assert!(preset.iter().any(|word| word == "<message"));
        assert!(
            !preset.iter().any(|word| word.starts_with("<tool_call")),
            "native tool parsers consume delimiters before our response boundary"
        );

        assert_eq!(
            resolve_bad_words(Some(&json!(["<message", "", "<text"]))),
            vec!["<message".to_owned(), "<text".to_owned()]
        );
        assert!(resolve_bad_words(Some(&json!("unknown_preset"))).is_empty());
        assert!(resolve_bad_words(None).is_empty());
    }

    #[tokio::test]
    async fn dialog_request_sends_the_configured_bad_words() -> Result<(), CompletionError> {
        let (provider, transport, _) = direct_dialog_provider(
            json!({ "choices": [{ "message": { "role": "assistant", "content": "ага" } }] }),
            AifarmDialogConfig::default(),
        );
        let mut input = base_input();
        input.bad_words = resolve_bad_words(Some(&json!(DIALOG_SCAFFOLDING_PRESET)));

        crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input,
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Disabled,
                iteration: 1,
            },
        )
        .await
        .expect("dialog step");

        let sent = transport.requests();
        let body: Value = serde_json::from_slice(&sent[0].body).expect("wire request");
        let words = body["bad_words"]
            .as_array()
            .expect("bad_words reach the engine");
        assert!(words.iter().any(|word| word == "<message"));
        Ok(())
    }

    #[tokio::test]
    async fn dialog_request_takes_the_turn_sampling_field_by_field() -> Result<(), CompletionError>
    {
        let cfg = AifarmDialogConfig {
            temperature: Some(0.2),
            top_p: Some(0.95),
            frequency_penalty: Some(0.3),
            presence_penalty: Some(0.2),
            ..AifarmDialogConfig::default()
        };
        let mut bodies = Vec::new();
        for sampling in [
            DialogSampling::default(),
            DialogSampling {
                temperature: Some(0.6),
                top_p: Some(0.9),
                top_k: Some(64.0),
                min_p: Some(0.05),
                repeat_penalty: Some(1.1),
                ..DialogSampling::default()
            },
        ] {
            let (provider, transport, _) = direct_dialog_provider(
                json!({ "choices": [{ "message": { "role": "assistant", "content": "ага" } }] }),
                cfg.clone(),
            );
            let mut input = base_input();
            input.sampling = sampling;
            crate::ChatStepProvider::run_chat_step(
                &provider,
                openplotva_dialog::ChatStepRequest {
                    required_tool: None,
                    preferred_target: None,
                    input,
                    transcript: Vec::new(),
                    tools: openplotva_dialog::ToolsMode::Disabled,
                    iteration: 1,
                },
            )
            .await
            .expect("dialog step");
            let sent = transport.requests();
            bodies.push(serde_json::from_slice::<Value>(&sent[0].body).expect("wire request"));
        }

        let [configured, routed] = &bodies[..] else {
            unreachable!("two requests were sent");
        };
        assert_eq!(configured["temperature"], json!(0.2));
        assert_eq!(configured["top_p"], json!(0.95));
        assert!(configured.get("min_p").is_none());
        assert!(configured.get("top_k").is_none());
        assert_eq!(routed["temperature"], json!(0.6));
        assert_eq!(routed["top_p"], json!(0.9));
        assert_eq!(routed["top_k"], json!(64));
        assert_eq!(routed["min_p"], json!(0.05));
        assert_eq!(routed["repeat_penalty"], json!(1.1));
        assert_eq!(
            routed["frequency_penalty"],
            json!(0.3),
            "unset fields keep the configured value"
        );
        assert_eq!(routed["presence_penalty"], json!(0.2));
        Ok(())
    }

    #[tokio::test]
    async fn dialog_request_omits_bad_words_when_the_model_has_none() -> Result<(), CompletionError>
    {
        let (provider, transport, _) = direct_dialog_provider(
            json!({ "choices": [{ "message": { "role": "assistant", "content": "ага" } }] }),
            AifarmDialogConfig::default(),
        );

        crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Disabled,
                iteration: 1,
            },
        )
        .await
        .expect("dialog step");

        let sent = transport.requests();
        let body: Value = serde_json::from_slice(&sent[0].body).expect("wire request");
        assert!(
            body.get("bad_words").is_none(),
            "an engine without the control must not see the key: {body}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn chat_step_malformed_named_call_is_retryable_protocol_failure() {
        let (provider, _transport, _) = direct_dialog_provider(
            json!({
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "<call><tool_name>react_to_message</tool_name><arguments><emoji>😂</emoji>"
                    }
                }]
            }),
            AifarmDialogConfig::default(),
        );

        let error = crate::ChatStepProvider::run_chat_step(
            &provider,
            openplotva_dialog::ChatStepRequest {
                required_tool: None,
                preferred_target: None,
                input: base_input(),
                transcript: Vec::new(),
                tools: openplotva_dialog::ToolsMode::Native(
                    openplotva_dialog::chat_completion_tools_for_specs(&[
                        SESSION_REACT_TO_MESSAGE_SPEC,
                    ])
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<Vec<_>, _>>()
                    .expect("tool defs"),
                ),
                iteration: 1,
            },
        )
        .await
        .expect_err("a malformed named call must be re-sampled on the same model");

        assert_eq!(
            crate::retry::retryable_reason(error.as_ref()),
            Some(FailureReason::ModelOutputRejected)
        );
        assert!(error.to_string().contains("tool protocol error"), "{error}");
    }

    #[test]
    fn dialog_context_diagnostics_count_selected_history_without_storing_content()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = AifarmDialogProvider::with_transport(
            AifarmDialogConfig::default(),
            FakeTransport::new(Vec::new()),
        );
        let mut input = base_input();
        input.message.text = "привет".to_owned();
        input.reference_context = vec!["private-reference".repeat(100)];
        input.shield_context = "shield".to_owned();
        input.history = vec![HistoryMessage::default(); 50];
        let history = vec![
            HistoryMessage {
                text: "secret-history".to_owned(),
                ..HistoryMessage::default()
            };
            3
        ];
        let request = provider.step_request_with_history(
            &input,
            &history,
            &[],
            &openplotva_dialog::ToolsMode::FinalOnly,
            1,
        )?;
        let params = super::aifarm_trace_inference_params(&request).expect("inference parameters");
        let shape = &params["dialog_context"];
        assert_eq!(shape["history_messages"], 3);
        assert_eq!(shape["history_text_chars"], 42);
        assert_eq!(shape["current_text_chars"], 6);
        assert_eq!(shape["reference_blocks"], 1);
        assert_eq!(shape["reference_text_chars"], 1700);
        assert_eq!(shape["shield_text_chars"], 6);
        assert_eq!(shape["transcript_messages"], 0);
        assert!(!params.to_string().contains("secret-history"));
        assert!(!params.to_string().contains("private-reference"));
        assert!(
            serde_json::to_value(&request)?
                .get("dialog_context")
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn dialog_request_prefers_input_enable_thinking_over_config() -> Result<(), AifarmDialogError> {
        let provider = AifarmDialogProvider::with_transport(
            AifarmDialogConfig::default(),
            FakeTransport::new(Vec::new()),
        );
        let mut input = base_input();
        input.enable_thinking = Some(true);

        let history = build_session_history_with_limit(&input, provider.cfg.max_history);
        let request = provider.step_request_with_history(
            &input,
            &history,
            &[],
            &openplotva_dialog::ToolsMode::FinalOnly,
            1,
        )?;

        assert_eq!(
            request.chat_template_kwargs,
            Some(json!({ "enable_thinking": true }))
        );
        Ok(())
    }

    #[test]
    fn dialog_provider_uses_injected_prompt_store() -> Result<(), AifarmDialogError> {
        let prompts = prompt_store_with(&[
            (
                "aifarm/system.prompt",
                "custom system locale={{locale}} mode={{toolMode}}",
            ),
            (
                "aifarm/last_message_wrapper.prompt",
                "custom wrapper {{{message}}}",
            ),
        ]);
        let provider = AifarmDialogProvider::with_transport(
            AifarmDialogConfig::default(),
            FakeTransport::new(Vec::new()),
        )
        .with_prompt_store(prompts);
        let mut input = base_input();
        input.message = DialogMessage {
            id: 17,
            text: "hello".to_owned(),
            original_text: "hello".to_owned(),
            ..DialogMessage::default()
        };

        let history = build_session_history_with_limit(&input, provider.cfg.max_history);
        let request = provider.step_request_with_history(
            &input,
            &history,
            &[],
            &openplotva_dialog::ToolsMode::FinalOnly,
            1,
        )?;

        assert_eq!(
            request.messages[0].content,
            "custom system locale=ru mode=native"
        );
        assert!(
            request
                .messages
                .last()
                .expect("current user message")
                .content
                .contains("custom wrapper ")
        );
        Ok(())
    }
}
