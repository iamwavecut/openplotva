//! In-session transcript types for the dialog session engine.
//!
//! One dialog turn is becoming an agent session that issues several
//! single-shot chat steps. The transcript carries what happened inside the
//! session so far — assistant messages with their tool calls, tool results
//! keyed by call id, and chat messages injected mid-session — in a
//! provider-neutral shape. Providers map it onto their wire format (native
//! assistant/tool roles for OpenAI-compatible endpoints, plain-text context
//! blocks for tool-less echelons).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{DialogInput, DialogTraceArtifacts, ToolContext, ToolStep};

/// Tool execution context of one dialog turn.
#[must_use]
pub fn dialog_tool_context(input: &DialogInput) -> ToolContext {
    let mut context = ToolContext {
        invocation_id: None,
        chat_id: input.context.chat_id,
        thread_id: input.context.thread_id,
        message_id: input.message.id,
        user_id: input.user.id,
        user_full_name: input.user.full_name.clone(),
        message_text: if input.message.original_text.trim().is_empty() {
            input.message.text.clone()
        } else {
            input.message.original_text.clone()
        },
        message_meta: input.message.meta.clone(),
        ..ToolContext::default()
    };
    let mut messages = input
        .history
        .iter()
        .map(|message| (message.message_id, &message.meta))
        .chain(std::iter::once((input.message.id, &input.message.meta)))
        .collect::<Vec<_>>();
    messages.sort_by_key(|(id, _)| *id);
    for (id, meta) in messages {
        context.remember_media(id, &meta.attachments);
    }
    context
}

impl ToolContext {
    /// A photo can reappear in another album, even in a different position.
    /// Keep each album's order while refreshing its Telegram file handles.
    pub fn remember_media(
        &mut self,
        message_id: i32,
        attachments: &[openplotva_core::ChatAttachment],
    ) {
        self.image_reference_ids
            .extend(media_reference_ids(message_id, attachments));
        for attachment in attachments {
            if attachment.kind.trim() != "image" || attachment.file_unique_id.trim().is_empty() {
                continue;
            }
            if let Some(existing) = self.image_attachments.iter_mut().find(|image| {
                image.file_unique_id == attachment.file_unique_id
                    && image.media_group_id == attachment.media_group_id
            }) {
                existing.clone_from(attachment);
            } else {
                self.image_attachments.push(attachment.clone());
            }
        }
    }
}

/// Resolve message-scoped handles without changing existing visual indexes.
pub fn media_reference_ids(
    message_id: i32,
    attachments: &[openplotva_core::ChatAttachment],
) -> std::collections::BTreeMap<String, String> {
    let mut references = std::collections::BTreeMap::new();
    let mut visual_index = 0;
    let mut other_indexes = std::collections::BTreeMap::<String, usize>::new();
    for attachment in attachments {
        let kind = attachment.kind.trim().to_ascii_lowercase();
        let id = attachment.file_unique_id.trim();
        if message_id <= 0 || id.is_empty() {
            continue;
        }
        let index = if matches!(
            kind.as_str(),
            "image" | "video" | "animation" | "video_note"
        ) {
            visual_index += 1;
            visual_index
        } else if matches!(kind.as_str(), "voice" | "audio" | "sticker" | "document") {
            let index = other_indexes.entry(kind.clone()).or_default();
            *index += 1;
            *index
        } else {
            continue;
        };
        references.insert(
            format!("message_{message_id}_{kind}_{index}"),
            id.to_owned(),
        );
    }
    references
}

/// One tool call as recorded in the session transcript. `arguments` is the
/// JSON value the model produced (object or encoded string) so the call
/// round-trips into the next request byte-comparably.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SessionToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// One in-session message. Ordering in the transcript is chronological.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SessionMessage {
    /// A completed assistant step: optional visible text plus the tool calls
    /// it issued (empty for a text-only intermediate recorded mid-session).
    Assistant {
        text: String,
        tool_calls: Vec<SessionToolCall>,
    },
    /// The result of one executed tool call, linked by `tool_call_id`.
    ToolResult {
        tool_call_id: String,
        name: String,
        /// JSON-encoded `ToolResult` body the model reads.
        content: String,
    },
    /// A chat message injected into the running session, pre-rendered with the
    /// same body format as history user turns (sender attribution included).
    InjectedUser { rendered: String },
}

/// Tool exposure for one chat step.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum ToolsMode {
    /// Full native tool calling: pre-encoded OpenAI tool definitions.
    Native(Vec<Value>),
    /// The session is tool-capable but THIS step must produce text only
    /// (forced-final pass, tool-less fallback echelon). The tool-aware system
    /// prompt stays unchanged — swapping it would invalidate the prompt-cache
    /// prefix — only the request-level tool list is omitted.
    FinalOnly,
    /// No tools at all for the whole session (guest mode, `disable_tools`);
    /// the system prompt renders without the tool contract.
    #[default]
    Disabled,
}

/// Inputs of one single-shot chat step.
#[derive(Clone, Debug)]
pub struct ChatStepRequest {
    /// Materialized dialog input (context, persona, history, shield, memory).
    pub input: DialogInput,
    /// In-session messages so far; empty on the first iteration.
    pub transcript: Vec<SessionMessage>,
    pub tools: ToolsMode,
    /// Require this native function for an explicit action that has not been attempted.
    pub required_tool: Option<String>,
    /// Continue with this provider/model pair when it remains eligible and live.
    pub preferred_target: Option<(String, String)>,
    /// 1-based session iteration, used for trace/telemetry tagging.
    pub iteration: usize,
}

/// One tool call decoded from a step response, ready for dispatch: the parsed
/// [`ToolStep`] plus the wire-level id that links its result back into the
/// transcript. `salvaged` marks calls recovered from assistant text by the
/// content parsers rather than the native `tool_calls` array.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChatStepToolCall {
    pub id: String,
    pub step: ToolStep,
    pub salvaged: bool,
}

/// Output of one single-shot chat step.
#[derive(Clone, Debug, Default)]
pub struct ChatStepOutput {
    pub provider: String,
    pub model: String,
    /// Assistant text content; may be empty when the step only calls tools.
    pub text: String,
    pub tool_calls: Vec<ChatStepToolCall>,
    pub trace: Option<DialogTraceArtifacts>,
}
