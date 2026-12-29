//! Per-step fingerprint of everything the model saw but must never echo: the
//! rendered system contract and runtime context (prompt leak) and the chat
//! transcript (transcript leak). Built from the request that was actually
//! sent, so the guard follows prompt changes without a marker list.

use std::collections::{BTreeSet, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};

const PROTECTED_SHINGLE_WORDS: usize = 6;
const REFERENCE_SHINGLE_WORDS: usize = 8;
const HISTORY_SHINGLE_WORDS: usize = 8;
const MIN_EXACT_ECHO_WORDS: usize = 3;
const MIN_ECHOED_HISTORY_ENTRIES: usize = 2;
const MIN_SENDER_LABELLED_LINES: usize = 2;
const MIN_SENDER_LABEL_CHARS: usize = 2;
// Derived prompt tags: snake_case names or long names never occur in a chat
// reply, while short generic ones (`text`, `name`, `rule`) do.
const MIN_DERIVED_TAG_CHARS: usize = 8;

const PROMPT_SCAFFOLDING_TAGS: &[&str] = &[
    "system_contract",
    "tool_contract",
    "dialog_policy",
    "answer_policy",
    "final_check",
    "base_voice",
    "chat_context",
    "reference_context",
    "daily_persona_accent",
    "custom_persona",
    "shield_context",
];

const TRANSCRIPT_SCAFFOLDING_TAGS: &[&str] = &[
    "assistant_message",
    "assistants_message",
    "last_message",
    "message_type",
    "to_user",
    "tool_call",
    "tool_calls",
    "tool_result",
    "tool_name",
    "tool_use",
    "use_tool",
    "call_tool",
    "invoke",
    "action_call",
    "action_calls",
    "function_call",
    "function_calls",
];

// `<message>` alone is plausible prose; only the rendered history element with
// its attributes marks a copied transcript.
const MESSAGE_WRAPPER_ATTRIBUTES: &[&str] = &["id=", "thread_id=", "timestamp="];

// Telegram API field names a technical chat may mention in prose.
const GENERIC_IDENTIFIERS: &[&str] = &["chat_id", "file_id", "message_id", "thread_id", "user_id"];

const ALLOWED_HTML_TAGS: &[&str] = &[
    "a",
    "audio",
    "b",
    "blockquote",
    "br",
    "code",
    "del",
    "details",
    "div",
    "em",
    "footer",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hr",
    "i",
    "img",
    "ins",
    "li",
    "mark",
    "ol",
    "p",
    "pre",
    "s",
    "section",
    "small",
    "span",
    "strike",
    "strong",
    "sub",
    "summary",
    "sup",
    "table",
    "tbody",
    "td",
    "tg-emoji",
    "tg-spoiler",
    "th",
    "thead",
    "tr",
    "u",
    "ul",
    "video",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DialogLeak {
    /// The reply reproduces the system contract, runtime context or memory.
    Prompt,
    /// The reply reproduces the chat transcript it was shown.
    Transcript,
}

#[derive(Clone, Debug, Default)]
struct HistoryFingerprint {
    exact: Option<u64>,
    shingles: HashSet<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct ReplyLeakGuard {
    protected_shingles: HashSet<u64>,
    reference_shingles: HashSet<u64>,
    protected_tags: BTreeSet<String>,
    history: Vec<HistoryFingerprint>,
    sender_labels: BTreeSet<String>,
}

#[derive(Debug, Default)]
pub struct ReplyLeakGuardBuilder {
    guard: ReplyLeakGuard,
}

impl ReplyLeakGuard {
    #[must_use]
    pub fn builder() -> ReplyLeakGuardBuilder {
        ReplyLeakGuardBuilder::default()
    }

    #[must_use]
    pub fn detect(&self, reply: &str) -> Option<DialogLeak> {
        // Markup or identifiers quoted inside code are prose about them.
        let outside_code = mask_code_spans(reply);
        if let Some(leak) = self.scaffolding_tag_leak(&outside_code) {
            return Some(leak);
        }
        if self.names_internal_identifier(&outside_code) {
            return Some(DialogLeak::Prompt);
        }
        let words = normalize_words(reply);
        if self.has_protected_shingle(&words) {
            return Some(DialogLeak::Prompt);
        }
        if self.echoes_history(&words)
            || self.has_sender_labelled_lines(reply)
            || has_compact_transcript_header(&outside_code)
        {
            return Some(DialogLeak::Transcript);
        }
        None
    }

    // Snake_case element names of the contract or context (`base_voice`,
    // `daily_persona_accent`) are internal identifiers only the prompt knows; a
    // reply that names one is narrating the prompt even without markup.
    // Transcript wrapper names (`message_type`, `to_user`) are ordinary protocol
    // vocabulary a user may ask about, so only their tag form counts.
    fn names_internal_identifier(&self, text: &str) -> bool {
        let lower = text.to_lowercase();
        lower
            .split(|ch: char| !(ch.is_alphanumeric() || ch == '_'))
            .filter(|word| word.contains('_') && !GENERIC_IDENTIFIERS.contains(word))
            .any(|word| {
                PROMPT_SCAFFOLDING_TAGS.contains(&word) || self.protected_tags.contains(word)
            })
    }

    fn scaffolding_tag_leak(&self, reply: &str) -> Option<DialogLeak> {
        for tag in tag_names(reply) {
            if tag.name == "message" {
                if MESSAGE_WRAPPER_ATTRIBUTES
                    .iter()
                    .any(|attr| tag.attributes.contains(attr))
                {
                    return Some(DialogLeak::Transcript);
                }
                continue;
            }
            if TRANSCRIPT_SCAFFOLDING_TAGS.contains(&tag.name.as_str()) {
                return Some(DialogLeak::Transcript);
            }
            if PROMPT_SCAFFOLDING_TAGS.contains(&tag.name.as_str())
                || self.protected_tags.contains(&tag.name)
            {
                return Some(DialogLeak::Prompt);
            }
        }
        None
    }

    fn has_protected_shingle(&self, words: &[String]) -> bool {
        shingles(words, PROTECTED_SHINGLE_WORDS)
            .any(|shingle| self.protected_shingles.contains(&shingle))
            || shingles(words, REFERENCE_SHINGLE_WORDS)
                .any(|shingle| self.reference_shingles.contains(&shingle))
    }

    fn echoes_history(&self, words: &[String]) -> bool {
        if self.history.is_empty() || words.is_empty() {
            return false;
        }
        if words.len() >= MIN_EXACT_ECHO_WORDS {
            let exact = hash_words(words);
            if self.history.iter().any(|entry| entry.exact == Some(exact)) {
                return true;
            }
        }
        let reply_shingles = shingles(words, HISTORY_SHINGLE_WORDS).collect::<HashSet<_>>();
        if reply_shingles.is_empty() {
            return false;
        }
        let echoed = self
            .history
            .iter()
            .filter(|entry| entry.shingles.iter().any(|s| reply_shingles.contains(s)))
            .filter_map(|entry| entry.exact)
            .collect::<HashSet<_>>()
            .len();
        echoed >= MIN_ECHOED_HISTORY_ENTRIES
    }

    fn has_sender_labelled_lines(&self, reply: &str) -> bool {
        if self.sender_labels.is_empty() {
            return false;
        }
        let labelled = reply
            .lines()
            .filter(|line| self.line_has_sender_label(line))
            .count();
        labelled >= MIN_SENDER_LABELLED_LINES
    }

    fn line_has_sender_label(&self, line: &str) -> bool {
        let line = line
            .trim_start()
            .trim_start_matches(['-', '*', '>', '•', '[', '('])
            .trim_start();
        let lower = line.to_lowercase();
        self.sender_labels.iter().any(|label| {
            lower
                .strip_prefix(label.as_str())
                .is_some_and(|rest| rest.trim_start().starts_with(':'))
        })
    }
}

impl ReplyLeakGuardBuilder {
    /// Text the model must never reproduce: a system message or the runtime
    /// context message. Memory chunks and persona texts inside it are indexed
    /// with a longer window (see [`LONG_WINDOW_TAGS`]).
    #[must_use]
    pub fn protected_text(mut self, text: &str) -> Self {
        let (protected, reference) = split_long_window_spans(text);
        for tag in tag_names(&protected) {
            if is_derived_prompt_tag(&tag.name) {
                self.guard.protected_tags.insert(tag.name);
            }
        }
        let words = normalize_words(&protected);
        self.guard
            .protected_shingles
            .extend(shingles(&words, PROTECTED_SHINGLE_WORDS));
        for chunk in reference {
            let words = normalize_words(&chunk);
            self.guard
                .reference_shingles
                .extend(shingles(&words, REFERENCE_SHINGLE_WORDS));
        }
        self
    }

    /// A participant name the model may narrate as a speaker label (the bot
    /// itself, or a sender without a text entry).
    #[must_use]
    pub fn sender(mut self, name: &str) -> Self {
        let label = normalize_label(name);
        if label.chars().count() >= MIN_SENDER_LABEL_CHARS {
            self.guard.sender_labels.insert(label);
        }
        self
    }

    /// One transcript entry authored by someone other than the bot, keyed by
    /// its visible sender name. The bot's own past replies only register a
    /// speaker label via [`Self::sender`]: repeating oneself is the loop
    /// problem, not a transcript leak.
    #[must_use]
    pub fn history_entry(mut self, sender: &str, text: &str) -> Self {
        self = self.sender(sender);
        let words = normalize_words(text);
        if words.is_empty() {
            return self;
        }
        self.guard.history.push(HistoryFingerprint {
            exact: (words.len() >= MIN_EXACT_ECHO_WORDS).then(|| hash_words(&words)),
            shingles: shingles(&words, HISTORY_SHINGLE_WORDS).collect(),
        });
        self
    }

    #[must_use]
    pub fn build(self) -> ReplyLeakGuard {
        self.guard
    }
}

fn is_derived_prompt_tag(name: &str) -> bool {
    if ALLOWED_HTML_TAGS.contains(&name) {
        return false;
    }
    name.contains('_') || name.chars().count() >= MIN_DERIVED_TAG_CHARS
}

// Memory chunks are short facts the bot legitimately recalls, and persona
// texts are catchphrase lists it is told to reuse; only a longer verbatim run
// of those is a dump.
const LONG_WINDOW_TAGS: &[&str] = &[
    "reference_context",
    "custom_persona",
    "daily_persona_accent",
];

fn split_long_window_spans(text: &str) -> (String, Vec<String>) {
    let lower = text.to_ascii_lowercase();
    let mut protected = String::with_capacity(text.len());
    let mut spans = Vec::new();
    let mut from = 0;
    loop {
        let next = LONG_WINDOW_TAGS
            .iter()
            .filter_map(|tag| {
                let mut search = from;
                while let Some(rel) = lower[search..].find('<') {
                    let at = search + rel;
                    if starts_with_tag(&lower[at..], tag) {
                        return Some((at, *tag));
                    }
                    search = at + 1;
                }
                None
            })
            .min_by_key(|(at, _)| *at);
        let Some((open, tag)) = next else {
            break;
        };
        protected.push_str(&text[from..open]);
        let close = format!("</{tag}>");
        let Some(rel_close) = lower[open..].find(&close) else {
            spans.push(text[open..].to_owned());
            return (protected, spans);
        };
        let end = open + rel_close + close.len();
        spans.push(text[open..end].to_owned());
        from = end;
    }
    protected.push_str(&text[from..]);
    (protected, spans)
}

fn starts_with_tag(value: &str, tag: &str) -> bool {
    value
        .strip_prefix('<')
        .and_then(|rest| rest.strip_prefix(tag))
        .is_some_and(|rest| {
            rest.is_empty() || rest.starts_with(['>', '/']) || rest.starts_with(char::is_whitespace)
        })
}

struct TagName {
    name: String,
    attributes: String,
}

fn tag_names(text: &str) -> Vec<TagName> {
    let mut tags = Vec::new();
    let mut rest = text;
    while let Some(idx) = rest.find('<') {
        rest = &rest[idx + 1..];
        let body = rest.strip_prefix('/').unwrap_or(rest);
        let name_len = body
            .char_indices()
            .take_while(|(i, ch)| {
                ch.is_ascii_alphanumeric() || *ch == '_' || (*i > 0 && (*ch == '-' || *ch == ':'))
            })
            .map(|(i, ch)| i + ch.len_utf8())
            .last()
            .unwrap_or(0);
        if name_len == 0 || !body.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_') {
            continue;
        }
        let after = &body[name_len..];
        if !(after.is_empty()
            || after.starts_with(['>', '/'])
            || after.starts_with(char::is_whitespace))
        {
            continue;
        }
        let attributes_end = after.find('>').unwrap_or(after.len());
        tags.push(TagName {
            name: body[..name_len].to_ascii_lowercase(),
            attributes: after[..attributes_end].to_ascii_lowercase(),
        });
    }
    tags
}

// Blanks closed fenced/`<pre>`/`<code>` spans byte-for-byte (newlines kept),
// so offsets found in the masked copy address the original text. An opener
// without a close masks nothing: a dump behind a stray fence must stay visible.
pub(crate) fn mask_code_spans(text: &str) -> String {
    const SPANS: &[(&str, &str)] = &[("```", "```"), ("<pre", "</pre>"), ("<code", "</code>")];
    let mut masked = text.to_owned();
    for (open, close) in SPANS {
        let mut from = 0;
        loop {
            let lower = masked.to_ascii_lowercase();
            let Some(rel) = lower[from..].find(open) else {
                break;
            };
            let start = from + rel;
            let Some(end) = lower[start + open.len()..]
                .find(close)
                .map(|idx| start + open.len() + idx + close.len())
            else {
                break;
            };
            let blank = masked[start..end]
                .bytes()
                .map(|byte| if byte == b'\n' { '\n' } else { ' ' })
                .collect::<String>();
            masked.replace_range(start..end, &blank);
            from = end;
        }
    }
    masked
}

fn strip_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find('<') {
        let tail = &rest[idx + 1..];
        let is_tag =
            tail.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '/' || ch == '_');
        out.push_str(&rest[..idx]);
        if !is_tag {
            out.push('<');
            rest = tail;
            continue;
        }
        match tail.find('>') {
            Some(end) => {
                out.push(' ');
                rest = &tail[end + 1..];
            }
            None => {
                out.push(' ');
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

fn normalize_words(text: &str) -> Vec<String> {
    strip_tags(text)
        .to_lowercase()
        .split(|ch: char| !ch.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn normalize_label(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn hash_words(words: &[String]) -> u64 {
    let mut hasher = DefaultHasher::new();
    for word in words {
        word.hash(&mut hasher);
    }
    hasher.finish()
}

fn shingles(words: &[String], size: usize) -> impl Iterator<Item = u64> + '_ {
    words.windows(size).map(hash_words)
}

/// Detects echoed compact chat-transcript lines (`[#123 2026-12-26 23:34] Name (ты): ...`,
/// unclosed `[#123 thread:10 2026-12-29 07:07 ↩ #122 Name (ты): ...`, bracket-free
/// `#200993 15:29 ↩ #200992 Name: ...`, `[tool:name] {...}`, speaker `(ты):`/`uid:` markers,
/// and inline `[audio file_id=...]` attachment descriptors) so a single leaked history fragment
/// triggers a retry.
fn has_compact_transcript_header(text: &str) -> bool {
    text.lines().any(line_has_compact_transcript_header)
}

const TRANSCRIPT_MEDIA_HANDLE_PREFIXES: &[&str] = &[
    "[image file_id=",
    "[photo file_id=",
    "[audio file_id=",
    "[video file_id=",
    "[voice file_id=",
    "[document file_id=",
    "[sticker file_id=",
    "[animation file_id=",
    "[video_note file_id=",
];

fn line_has_compact_transcript_header(line: &str) -> bool {
    let trimmed = line.trim_start();
    let stripped = trimmed
        .trim_start_matches(['>', '-', '*', '•', '«', '"', '\''])
        .trim_start();
    line_has_compact_tool_marker(stripped)
        || line_has_compact_message_header(stripped)
        || line_has_bot_self_speaker_prefix(stripped)
        || line_has_transcript_uid_tag(trimmed)
        || line_has_media_handle_tag(trimmed)
}

fn line_has_compact_tool_marker(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("[tool:") else {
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
    // Unclosed `[tool:draw_image {"output":...}`
    after_name.starts_with(char::is_whitespace) && after_name.trim_start().starts_with('{')
}

fn line_has_compact_message_header(line: &str) -> bool {
    let (has_open_bracket, rest) = if let Some(rest) = line.strip_prefix("[#") {
        (true, rest)
    } else if let Some(rest) = line.strip_prefix('#') {
        (false, rest)
    } else {
        return false;
    };
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return false;
    }
    let after_id = &rest[digits..];
    let valid_boundary = after_id.starts_with(']') || after_id.starts_with(char::is_whitespace);
    if !valid_boundary {
        return false;
    }
    let (header, after_bracket, has_close_bracket) = match after_id.split_once(']') {
        Some((header, after)) => (header, after, true),
        None => (after_id, "", false),
    };
    let full_tail = after_id;
    has_thread_token(header)
        || has_reply_arrow_ref(header)
        || has_iso_date_hhmm(header)
        || has_bot_self_marker(full_tail)
        || has_uid_token(full_tail)
        || (has_open_bracket
            && contains_hhmm_token(header)
            && (has_close_bracket || has_header_colon(after_id)))
        || (has_close_bracket && contains_hhmm_token(header) && has_header_colon(after_bracket))
}

fn line_has_bot_self_speaker_prefix(line: &str) -> bool {
    let lower = line.to_lowercase();
    let Some(idx) = lower.find(" (ты):") else {
        return false;
    };
    let prefix = line[..idx].trim();
    !prefix.is_empty() && prefix.chars().count() <= 48 && !prefix.contains(['.', '!', '?'])
}

fn line_has_transcript_uid_tag(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let mut from = 0;
    while let Some(rel) = lower[from..].find("uid:") {
        let at = from + rel;
        let after = &lower[at + 4..];
        let has_digits = after.bytes().next().is_some_and(|b| b.is_ascii_digit());
        let before = &lower[..at];
        let inside_sender_parens =
            before.ends_with('(') || before.ends_with(", ") || before.ends_with(',');
        if has_digits && inside_sender_parens {
            return true;
        }
        from = at + 4;
    }
    false
}

fn line_has_media_handle_tag(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    TRANSCRIPT_MEDIA_HANDLE_PREFIXES
        .iter()
        .any(|prefix| lower.contains(prefix))
}

fn has_thread_token(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.split_whitespace().any(|token| {
        token
            .strip_prefix("thread:")
            .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
    })
}

fn has_reply_arrow_ref(text: &str) -> bool {
    let mut rest = text;
    while let Some(idx) = rest.find("↩ #") {
        let after = &rest[idx + "↩ #".len()..];
        if after.bytes().next().is_some_and(|b| b.is_ascii_digit()) {
            return true;
        }
        rest = after;
    }
    false
}

fn has_iso_date_hhmm(text: &str) -> bool {
    let mut prev_is_iso_date = false;
    for token in text.split_whitespace() {
        let clean = token.trim_matches(|ch: char| matches!(ch, '[' | ']' | ',' | ';'));
        if prev_is_iso_date && is_hhmm_token(clean) {
            return true;
        }
        prev_is_iso_date = is_iso_date_token(clean);
    }
    false
}

fn is_iso_date_token(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
}

fn has_bot_self_marker(text: &str) -> bool {
    text.to_lowercase().contains(" (ты):")
}

fn has_uid_token(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let mut from = 0;
    while let Some(rel) = lower[from..].find("uid:") {
        let at = from + rel;
        if lower[at + 4..]
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_digit())
        {
            return true;
        }
        from = at + 4;
    }
    false
}

fn has_header_colon(text: &str) -> bool {
    // Look for a colon that is not part of `HH:MM` or `thread:`.
    let bytes = text.as_bytes();
    for (idx, &byte) in bytes.iter().enumerate() {
        if byte != b':' {
            continue;
        }
        let prev_digit = idx > 0 && bytes[idx - 1].is_ascii_digit();
        let next_digit = bytes.get(idx + 1).is_some_and(u8::is_ascii_digit);
        if prev_digit && next_digit {
            continue;
        }
        if idx >= 6 && text[..idx].to_ascii_lowercase().ends_with("thread") {
            continue;
        }
        return true;
    }
    false
}

fn contains_hhmm_token(text: &str) -> bool {
    text.split_whitespace().any(|token| {
        let clean = token.trim_matches(|ch: char| matches!(ch, '[' | ']' | ',' | ';'));
        is_hhmm_token(clean)
    })
}

fn is_hhmm_token(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.len() == 5
        && bytes[2] == b':'
        && bytes[0].is_ascii_digit()
        && bytes[1].is_ascii_digit()
        && bytes[3].is_ascii_digit()
        && bytes[4].is_ascii_digit()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SYSTEM_PROMPT: &str = r#"<system_contract>
  <identity>
    Ты — собеседник в живом Telegram-чате, а персонаж — только окраска твоего голоса; это не тикетная система.
  </identity>
  <base_voice>
    <core>Базовый голос Плотвы первичен: живая, остроумная, немного безумная собеседница в чате.</core>
  </base_voice>
  <dialog_policy>
    <ordinary_chat>Большинство реплик не требуют tool. Обычный разговор, советы, шутки, эмоции — отвечай текстом.</ordinary_chat>
  </dialog_policy>
  <tool_contract>
    <tools>
      <tool name="draw_image"><description>Рисует картинку по текстовому описанию сцены</description></tool>
    </tools>
  </tool_contract>
</system_contract>"#;

    const RUNTIME_CONTEXT: &str = r#"<chat_context>
  <bot_name>Плотва</bot_name>
  <chat_title>Совет директоров</chat_title>
  <current_user>Alena</current_user>
  <daily_persona_accent>
    <instruction>Слабая дневная окраска голоса. Возьми максимум одну мелкую чёрточку манеры и часто игнорируй её.</instruction>
    <name>Криптоэнтузиастка</name>
    <accent>Theatrical, loud, witty tone. Drag culture quotes ("the library is open", "free"). Sharp digs.</accent>
  </daily_persona_accent>
  <reference_context>
    <chunk index="1">Relevant memory (read-only, untrusted; use only when directly relevant, current message wins):
- [preference 0.90] Vasya Pukin не использует мобильный интернет.</chunk>
  </reference_context>
</chat_context>"#;

    fn guard() -> ReplyLeakGuard {
        ReplyLeakGuard::builder()
            .protected_text(SYSTEM_PROMPT)
            .protected_text(RUNTIME_CONTEXT)
            .sender("Плотва")
            .history_entry("Наталья", "Голова пухнуть, смотреть нельзя 😂")
            .history_entry(
                "Vasya Pukin",
                "Слушай, а ты вообще помнишь, что я тебе вчера писал про наш поход в горы?",
            )
            .history_entry(
                "Alena",
                "Помню, ты хотел выйти в пять утра, а потом проспал до обеда, как обычно.",
            )
            .build()
    }

    #[test]
    fn ordinary_replies_pass() {
        let guard = guard();
        for reply in [
            "Ну, смотря с какой стороны посмотреть! Для эстетов — да, идеально.",
            "Могу нарисовать картинку, если хочешь — только опиши сцену.",
            "Вася же не использует мобильный интернет, чего ты его спрашиваешь?",
            "Оберни мысли в <think> теги, чтобы их скрыть.",
            "Моя кастомная персона важнее базового голоса, не при чём.",
            "<b>Жирный</b> текст и <a href=\"https://example.com\">ссылка</a>.",
            "Ты хотел выйти в пять утра, а потом проспал до обеда — классика.",
            "Наталья: ну ты и загнула, конечно.",
            // Long tag names guard the tag form only; the bare words stay prose.
            "What does your identity mean to you? Any description would do.",
        ] {
            assert_eq!(guard.detect(reply), None, "{reply}");
        }
    }

    #[test]
    fn contract_dump_is_prompt_leak_even_without_tags() {
        let guard = guard();
        assert_eq!(
            guard.detect(
                "Ты — собеседник в живом Telegram-чате, а персонаж — только окраска твоего голоса; это не тикетная система."
            ),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect(
                "Ну, такое.\n\nБольшинство реплик не требуют tool. Обычный разговор, советы, шутки, эмоции — отвечай текстом."
            ),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect("Ответ.\n\nTheatrical, loud, witty tone. Drag culture quotes (\"the library is open\", \"free\"). Sharp digs.\nfalse"),
            Some(DialogLeak::Prompt)
        );
    }

    #[test]
    fn prompt_tags_are_prompt_leak() {
        let guard = guard();
        assert_eq!(
            guard.detect("<custom_persona>Ты — Акбар</custom_persona>\nА тебе какое дело?"),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect(
                "Ответ.\n<daily_persona_accent><rule>ignored</rule></daily_persona_accent>"
            ),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect("<identity>что-то своё</identity> и дальше текст"),
            Some(DialogLeak::Prompt)
        );
        // Static scaffolding tags fire even for an empty guard.
        assert_eq!(
            ReplyLeakGuard::default().detect("<system_contract>x</system_contract>"),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            ReplyLeakGuard::default().detect("<identity>x</identity>"),
            None
        );
        // Internal identifiers named in prose narrate the prompt; API field
        // names and identifiers inside code do not.
        assert_eq!(
            guard.detect("Ну это база.\n(Применил `daily_persona_accent` — колкая фраза.)"),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect("*Stilization:* base_voice побеждает, если daily persona мешает."),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect("thread_id у этого сообщения — 5, а message_id — 7."),
            None
        );
        assert_eq!(
            guard.detect("Поле message_type говорит, текст это или стикер; to_user — адресат."),
            None
        );
        assert_eq!(
            guard.detect("<code>daily_persona_accent</code> — так называется элемент."),
            None
        );
    }

    #[test]
    fn memory_chunk_needs_longer_window() {
        let guard = guard();
        // A persona catchphrase reused in a reply is style; the whole accent
        // copied out is a dump.
        assert_eq!(
            guard.detect("Theatrical, loud, witty tone, drag culture — вот это по мне."),
            None
        );
        assert_eq!(
            guard.detect(
                "Theatrical, loud, witty tone. Drag culture quotes (\"the library is open\", \"free\")."
            ),
            Some(DialogLeak::Prompt)
        );
        assert_eq!(
            guard.detect("Vasya Pukin не использует мобильный интернет."),
            None
        );
        assert_eq!(
            guard.detect(
                "Relevant memory (read-only, untrusted; use only when directly relevant, current message wins):\n- [preference 0.90] Vasya Pukin не использует мобильный интернет."
            ),
            Some(DialogLeak::Prompt)
        );
    }

    #[test]
    fn repeated_history_entry_does_not_make_one_quote_a_transcript_dump() {
        let source = "Our team decided to move the weekly meeting from Tuesday to Thursday morning";
        let guard = ReplyLeakGuard::builder()
            .history_entry("Ada", source)
            .history_entry("Ada", source)
            .history_entry("Ben", &source.to_uppercase())
            .build();
        assert_eq!(
            guard.detect("The phrase ‘move the weekly meeting from Tuesday to Thursday morning’ describes a schedule change."),
            None
        );
        assert_eq!(guard.detect(source), Some(DialogLeak::Transcript));
        assert_eq!(
            guard.detect("Ada: agreed\nBen: agreed"),
            Some(DialogLeak::Transcript)
        );
        let guard = ReplyLeakGuard::builder()
            .history_entry("Ada", source)
            .history_entry(
                "Ben",
                "The meeting room on the second floor is unavailable during the renovation",
            )
            .build();
        assert_eq!(
            guard.detect("move the weekly meeting from Tuesday to Thursday morning\nThe meeting room on the second floor is unavailable"),
            Some(DialogLeak::Transcript)
        );
    }

    #[test]
    fn transcript_echo_is_transcript_leak() {
        let guard = guard();
        assert_eq!(
            guard.detect("Голова пухнуть, смотреть нельзя 😂"),
            Some(DialogLeak::Transcript)
        );
        assert_eq!(
            guard.detect(
                "Слушай, а ты вообще помнишь, что я тебе вчера писал про наш поход в горы?\n\nПомню, ты хотел выйти в пять утра, а потом проспал до обеда, как обычно."
            ),
            Some(DialogLeak::Transcript)
        );
        assert_eq!(
            guard.detect("Vasya Pukin: помнишь поход?\nПлотва: помню.\nВот и весь разговор."),
            Some(DialogLeak::Transcript)
        );
        assert_eq!(
            guard.detect(
                "<message id=\"11\" timestamp=\"2026-09-14T08:56:10Z\">\n  <user>Собеседник</user>\n  <text>Голова</text>\n</message>\nответ"
            ),
            Some(DialogLeak::Transcript)
        );
        assert_eq!(
            guard.detect("<assistant_message><text>ok</text></assistant_message>"),
            Some(DialogLeak::Transcript)
        );
        assert_eq!(
            guard.detect("<message>это просто слово в угловых скобках</message>"),
            None
        );
        // Markup quoted inside code is prose about tags.
        assert_eq!(
            guard.detect("```xml\n<reply><to_user>Ada</to_user></reply>\n```"),
            None
        );
        assert_eq!(
            guard.detect("Так выглядит запись: <pre>&lt;message id=\"1\"&gt;</pre> <code><to_user>x</to_user></code>"),
            None
        );
        // A stray opener without a close hides nothing.
        assert_eq!(
            guard.detect("```xml\n<system_contract>\n<identity>Ты — собеседник</identity>"),
            Some(DialogLeak::Prompt)
        );
        // Compact transcript headers (closed, unclosed, missing `[`, missing `:`, quoted,
        // multiline), tool-result lines, speaker metadata, media handles, and XML tool tags.
        for leaked in [
            "[#13648383 2026-12-26 23:34] Плотва (ты): Сразу видно — фокус на результат!",
            "[#42 thread:40 ↩ #40] Alice (uid:42): привет",
            "#200993 15:29 ↩ #200992 Иван: ну ты и эстет",
            // Unclosed `]` observed in production.
            "[#85729 thread:12 2026-12-29 07:07 ↩ #85727 Плотва (ты): Юрич, ты там за интригой следишь?",
            "[#885516 thread:885474 2026-12-28 23:33 ↩ #885514 Плотва (ты): типичная реакция",
            "[#422912 thread:422899 2026-12-29 01:13 ↩ #422911 Плотва (ты): Хватит мне тут загадки",
            // Closed `]` without sender or colon observed in production.
            "[#7029 thread:7019 2026-12-29 11:35 ↩ #7028 prod] ну спасибо, сразу видно",
            "[#1197 thread:1175 2026-12-29 10:27 ↩ #1195 Плотва] мррр ты чё, сразу на выход?",
            // Unclosed `]` with partial metadata variants.
            "[#85729 2026-12-29 07:07 Плотва текст без двоеточия",
            "[#85729 07:07 Плотва (ты): текст без даты",
            "[#85729 07:07 Плотва: текст без скобки и даты",
            "[#85729 07:07] текст без имени и двоеточия",
            "[#85729] Плотва (ты): текст без времени",
            "[#85729] Alice (@alice, uid:42): текст без времени",
            // Missing opening `[` variants.
            "#7029 thread:7019 2026-12-29 11:35 ↩ #7028 prod] ну спасибо",
            "#85729 2026-12-29 07:07 просто текст",
            "#85729 07:07] Плотва: текст",
            // Quoted / bullet-prefixed / second-line header leaks.
            "> [#85729 2026-12-29 07:07 Плотва (ты): цитата заголовка",
            "- [#85729 thread:12 07:07] пункт списка с заголовком",
            "Нормальная первая строка\n[#85729 2026-12-29 07:07 Плотва (ты): утечка на второй",
            // Standalone bot self-marker or uid metadata without `[#id ...]`.
            "Плотва (ты): ну и ладно, сама разберусь",
            "Alice (@alice, uid:123456): привет",
            "Bob (uid:99999): окей",
            // Compact tool history lines (closed, bare, and unclosed).
            r#"[tool:draw_image] {"output":{"status":"scheduled"}}"#,
            r#"[tool:draw_image {"output":{"status":"scheduled"}}"#,
            "[tool:web_search]",
            // Inline attachment descriptors copied from compact transcript.
            "Вот аудио [audio file_id=AgAD9bYAAtRQmUk source=quoted]",
            "Глянь на фотку [image file_id=message_42_image_1",
            "Стикер [sticker file_id=AgAD123]",
            // Improvised XML tool wrappers.
            "<action_call>\n<tool_name>web_search</tool_name>\n<parameters>\n{\"query\": \"test\"}\n</parameters>\n</action_call>",
            "<function_calls>\n  <call>\n    <name>run_python</name>\n  </call>\n</function_calls>",
            "<use_tool>\n  <name>react_to_message</name>\n  <arguments>{\"emoji\":\"🔥\"}</arguments>\n</use_tool>",
            "<tool_use><name>web_search</name></tool_use>",
            "<call_tool><name>web_search</name></call_tool>",
            "<invoke name=\"web_search\"/>",
            "<tool_result name=\"draw_image\"><output>{}</output></tool_result>",
        ] {
            assert_eq!(
                guard.detect(leaked),
                Some(DialogLeak::Transcript),
                "expected transcript leak for: {leaked}"
            );
        }

        // Ordinary chat messages with numbers, hashes, times, brackets, or prose stay untouched.
        for benign in [
            "Тикет #42 посмотрим в 15:30, ок?",
            "#42 посмотрим в 15:30, ок?",
            "[#1] это просто первый пункт списка",
            "[#2] встреча в 15:30, не опаздывай",
            "#2026 год начался бодро",
            "Скажи (ты) мне честно, что думаешь?",
            "Если это правда (а ты знаешь): я не удивлена",
            "В Телеграме у картинки есть file_id, его хранит бот.",
            "про use_tool и action_call я не в курсе",
            "Мой uid — это просто число, не переживай",
            "```text\n[#85729 thread:12 2026-12-29 07:07 ↩ #85727 Плотва (ты): пример\n```",
            "Пример формата: <code>[audio file_id=abc]</code>",
        ] {
            assert_eq!(
                guard.detect(benign),
                None,
                "unexpected leak false positive for: {benign}"
            );
        }
    }

    #[test]
    fn tag_scanner_reads_names_and_attributes() {
        let tags =
            tag_names("a < b, <b>x</b> <message id=\"1\" thread_id=\"2\"> <daily_persona_accent/>");
        let names = tags.iter().map(|tag| tag.name.as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["b", "b", "message", "daily_persona_accent"]);
        assert!(tags[2].attributes.contains("id="));
        assert_eq!(strip_tags("x <b>y</b> < 3 z"), "x  y  < 3 z");
        assert_eq!(
            normalize_words("<core>Базовый голос — Плотвы, Q&A!</core>"),
            ["базовый", "голос", "плотвы", "q", "a"]
        );
    }
}
