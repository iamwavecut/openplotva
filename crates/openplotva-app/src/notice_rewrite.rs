//! Service notices (queue position, VIP edit fallback) reworded in the bot's voice of
//! the day. The model writes placeholders and a bracketed link phrase; the code puts the
//! facts in, so a reworded notice cannot change a number, a wait time or the link. Any
//! failure, timeout or dropped fact sends the fixed text instead.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use openplotva_config::AppConfig;
use openplotva_llm::aifarm::{
    AifarmStructuredJsonError, AifarmStructuredJsonGenerator, AifarmStructuredJsonMessage,
    AifarmStructuredJsonRequest,
};
use openplotva_llm::retry::{FailureReason, retryable_reason};
use openplotva_storage::PostgresChatSettingsStore;
use openplotva_telegram::escape_telegram_html_text;
use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;
use time::OffsetDateTime;

use crate::media::aifarm_structured_json_config_for_attempt;
use crate::routed_attempts::{
    RoutedAttempt, RoutedAttemptRunError, RoutedAttemptWalker, RoutedRequestContext,
};

pub const NOTICE_REWRITE_WORKFLOW: &str = "notice_rewrite";
const NOTICE_REWRITE_PROMPT: &str = "chat/notice_rewrite";
/// The notice goes out inside a generation tool call, so the rewrite gets a short budget.
const NOTICE_REWRITE_BUDGET: Duration = Duration::from_secs(6);
const NOTICE_REWRITE_MAX_TOKENS: i32 = 400;
const NOTICE_REWRITE_TEMPERATURE: f64 = 0.9;
const MAX_REWRITTEN_CHARS: usize = 600;
const MAX_LINK_PHRASE_CHARS: usize = 60;
const MAX_REQUEST_CHARS: usize = 300;
const MAX_CUSTOM_PERSONA_CHARS: usize = 2000;

/// A fixed service notice with the facts it must keep.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServiceNotice {
    DrawQueue {
        ahead: usize,
        estimated_wait: String,
    },
    EditQueue {
        position: usize,
        estimated_wait: String,
    },
    VipEditFallback,
}

impl ServiceNotice {
    fn template(&self) -> &'static str {
        match self {
            Self::DrawQueue { .. } => {
                "Заказ записан в очередь, перед вами {ahead} заказов. Примерное время ожидания: {wait}. [Жми], если не хочешь ждать."
            }
            Self::EditQueue { .. } => {
                "Задание редактирования изображения добавлено в очередь. Ваша позиция: {position}. Примерное время ожидания: {wait}."
            }
            Self::VipEditFallback => crate::dialog_tools::IMAGE_EDIT_FALLBACK_NOTICE,
        }
    }

    fn facts(&self) -> Vec<(&'static str, String)> {
        match self {
            Self::DrawQueue {
                ahead,
                estimated_wait,
            } => vec![
                ("{ahead}", ahead.to_string()),
                ("{wait}", estimated_wait.clone()),
            ],
            Self::EditQueue {
                position,
                estimated_wait,
            } => vec![
                ("{position}", position.to_string()),
                ("{wait}", estimated_wait.clone()),
            ],
            Self::VipEditFallback => Vec::new(),
        }
    }

    fn link(&self) -> Option<&'static str> {
        matches!(self, Self::DrawQueue { .. }).then_some(crate::image_jobs::DRAW_VIP_URL)
    }

    /// What the link does, for the model; the URL itself never reaches it.
    fn link_purpose(&self) -> Option<&'static str> {
        matches!(self, Self::DrawQueue { .. })
            .then_some("VIP-подписка: с ней картинки рисуются без очереди.")
    }

    /// Telegram HTML for a model-written text, or `None` when the text drops, repeats
    /// or invents a placeholder or a link phrase, or loses the VIP condition.
    #[must_use]
    pub fn render(&self, written: &str) -> Option<String> {
        let mut text = written.trim();
        if self.link().is_none() {
            text = without_trailing_call_to_action(text);
        }
        if text.is_empty()
            || text.chars().count() > MAX_REWRITTEN_CHARS
            || text.contains(['<', '>'])
        {
            return None;
        }
        let facts = self.facts();
        let mut rest = text.to_owned();
        for (placeholder, _) in &facts {
            if text.matches(placeholder).count() != 1 {
                return None;
            }
            rest = rest.replace(placeholder, "");
        }
        if rest.contains(['{', '}']) {
            return None;
        }
        if matches!(self, Self::VipEditFallback) {
            let lower = text.to_lowercase();
            if !lower.contains("vip") && !lower.contains("вип") {
                return None;
            }
        }

        let mut html = escape_telegram_html_text(text);
        match self.link() {
            Some(url) => {
                if rest.matches('[').count() != 1 || rest.matches(']').count() != 1 {
                    return None;
                }
                let open = html.find('[')?;
                let close = html.find(']')?;
                let phrase = html.get(open + 1..close)?.trim();
                if phrase.is_empty()
                    || phrase.chars().count() > MAX_LINK_PHRASE_CHARS
                    || phrase.contains('\n')
                {
                    return None;
                }
                let anchor = format!("<a href=\"{url}\">{phrase}</a>");
                html.replace_range(open..=close, &anchor);
            }
            None if rest.contains(['[', ']']) => return None,
            None => {}
        }
        for (placeholder, value) in &facts {
            html = html.replace(
                placeholder,
                &format!("<u>{}</u>", escape_telegram_html_text(value)),
            );
        }
        Some(html)
    }
}

/// The text without a closing bracketed phrase such as «[Посмотреть результат]»: the
/// model sometimes adds a button-like call to a notice that has no link.
fn without_trailing_call_to_action(text: &str) -> &str {
    let body = text.trim_end_matches(['.', '!', ' ']);
    let Some(open) = body.strip_suffix(']').and_then(|inner| inner.rfind('[')) else {
        return text;
    };
    body[..open].trim_end_matches([' ', '—', '-', ':'])
}

/// Rewords a service notice for one chat; `None` means "send the fixed text".
pub trait NoticeRewriter: Send + Sync {
    fn rewrite<'a>(
        &'a self,
        chat_id: i64,
        request_text: &'a str,
        notice: &'a ServiceNotice,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>>;
}

/// One routed `notice_rewrite` request in the chat's persona of the day.
#[derive(Clone)]
pub struct RoutedNoticeRewriter {
    walker: RoutedAttemptWalker,
    config: Arc<AppConfig>,
    settings: PostgresChatSettingsStore,
    bot_name: String,
    persona_projector: Option<Arc<crate::persona_voice::PersonaProjector>>,
}

impl std::fmt::Debug for RoutedNoticeRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedNoticeRewriter")
            .finish_non_exhaustive()
    }
}

impl RoutedNoticeRewriter {
    #[must_use]
    pub fn new(
        walker: RoutedAttemptWalker,
        config: &AppConfig,
        settings: PostgresChatSettingsStore,
        bot_name: impl Into<String>,
    ) -> Self {
        Self {
            walker,
            config: Arc::new(config.clone()),
            settings,
            bot_name: bot_name.into(),
            persona_projector: None,
        }
    }

    pub(crate) fn with_persona_projector(
        mut self,
        projector: Arc<crate::persona_voice::PersonaProjector>,
    ) -> Self {
        self.persona_projector = Some(projector);
        self
    }

    async fn written_text(
        &self,
        chat_id: i64,
        request_text: &str,
        notice: &ServiceNotice,
        deadline: Instant,
    ) -> Result<String, NoticeRewriteError> {
        let settings = match self.settings.get_chat_settings(chat_id).await {
            Ok(settings) => settings,
            Err(error) => {
                tracing::debug!(%error, chat_id, "notice rewrite uses the daily persona");
                None
            }
        };
        let mut persona = crate::dialog_jobs::dialog_persona(
            chat_id,
            OffsetDateTime::now_utc(),
            settings.as_ref(),
            &self.bot_name,
        );
        if let Some(projector) = &self.persona_projector {
            projector.apply(chat_id, &mut persona.custom_persona).await;
        }
        let request = notice_rewrite_request(&persona, request_text, notice)?;
        let result = self
            .walker
            .run(
                RoutedRequestContext {
                    workflow_key: NOTICE_REWRITE_WORKFLOW.to_owned(),
                    chat_id: Some(chat_id),
                    deadline: Some(deadline),
                    ..RoutedRequestContext::default()
                },
                |attempt| {
                    let config = Arc::clone(&self.config);
                    let request = request.clone();
                    async move { rewrite_with_attempt(&config, &attempt, request).await }
                },
                notice_rewrite_retryable_reason,
            )
            .await;
        match result {
            Ok(text) => Ok(text),
            Err(RoutedAttemptRunError::Attempt(error)) => Err(error),
            Err(RoutedAttemptRunError::Routing(error)) => {
                Err(NoticeRewriteError::Routing(error.to_string()))
            }
        }
    }
}

impl NoticeRewriter for RoutedNoticeRewriter {
    fn rewrite<'a>(
        &'a self,
        chat_id: i64,
        request_text: &'a str,
        notice: &'a ServiceNotice,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
        Box::pin(async move {
            let deadline = Instant::now() + NOTICE_REWRITE_BUDGET;
            let written = tokio::time::timeout(
                NOTICE_REWRITE_BUDGET,
                self.written_text(chat_id, request_text, notice, deadline),
            )
            .await;
            match written {
                Ok(Ok(written)) => {
                    let rendered = notice.render(&written);
                    if rendered.is_none() {
                        tracing::info!(
                            chat_id,
                            written = %written,
                            "reworded notice lost a fact; sending the fixed text"
                        );
                    }
                    rendered
                }
                Ok(Err(error)) => {
                    tracing::warn!(chat_id, %error, "notice rewrite failed; sending the fixed text");
                    None
                }
                Err(_) => {
                    tracing::warn!(chat_id, "notice rewrite timed out; sending the fixed text");
                    None
                }
            }
        })
    }
}

#[derive(Debug, Error)]
pub enum NoticeRewriteError {
    #[error("render notice rewrite prompt: {0}")]
    Prompt(String),
    #[error("notice rewrite request failed: {0}")]
    Generate(#[from] AifarmStructuredJsonError),
    #[error("notice rewrite response is not usable: {0}")]
    Response(String),
    #[error("notice rewrite route: {0}")]
    Routing(String),
}

async fn rewrite_with_attempt(
    config: &AppConfig,
    attempt: &RoutedAttempt,
    request: AifarmStructuredJsonRequest,
) -> Result<String, NoticeRewriteError> {
    let cfg = aifarm_structured_json_config_for_attempt(config, attempt)
        .map_err(|error| NoticeRewriteError::Routing(error.to_string()))?;
    let content = AifarmStructuredJsonGenerator::new(cfg)
        .generate_json(request, &mut |_| {})
        .await?;
    decode_notice_text(&content)
}

fn notice_rewrite_request(
    persona: &openplotva_dialog::Persona,
    request_text: &str,
    notice: &ServiceNotice,
) -> Result<AifarmStructuredJsonRequest, NoticeRewriteError> {
    let system = openplotva_prompts::render(
        NOTICE_REWRITE_PROMPT,
        &json!({
            "has_placeholders": !notice.facts().is_empty(),
            "has_link": notice.link().is_some(),
        }),
    )
    .map_err(|error| NoticeRewriteError::Prompt(error.to_string()))?;
    Ok(AifarmStructuredJsonRequest {
        name: NOTICE_REWRITE_WORKFLOW.to_owned(),
        messages: vec![
            AifarmStructuredJsonMessage {
                role: "system".to_owned(),
                content: system,
            },
            AifarmStructuredJsonMessage {
                role: "user".to_owned(),
                content: notice_rewrite_input(persona, request_text, notice),
            },
        ],
        schema: notice_text_schema(),
        max_tokens: NOTICE_REWRITE_MAX_TOKENS,
        temperature: NOTICE_REWRITE_TEMPERATURE,
        ..AifarmStructuredJsonRequest::default()
    })
}

fn notice_rewrite_input(
    persona: &openplotva_dialog::Persona,
    request_text: &str,
    notice: &ServiceNotice,
) -> String {
    let mut input = String::new();
    let custom = persona.custom_persona.trim();
    if !custom.is_empty() {
        input.push_str(&format!(
            "<custom_persona>{}</custom_persona>\n",
            tag_safe(custom, MAX_CUSTOM_PERSONA_CHARS)
        ));
    } else if let Some(daily) = persona.persona.as_ref() {
        input.push_str(&format!(
            "<voice>\n  <name>{}</name>\n  <accent>{}</accent>\n</voice>\n",
            tag_safe(&daily.name, MAX_REQUEST_CHARS),
            tag_safe(&daily.tone, MAX_CUSTOM_PERSONA_CHARS)
        ));
    }
    let request = tag_safe(request_text, MAX_REQUEST_CHARS);
    if !request.is_empty() {
        input.push_str(&format!("<request>{request}</request>\n"));
    }
    input.push_str(&format!("<notice>{}</notice>", notice.template()));
    if let Some(purpose) = notice.link_purpose() {
        input.push_str(&format!("\n<link>{purpose}</link>"));
    }
    input
}

/// Trimmed and cut to `max_chars`, with angle brackets removed so the text cannot
/// close its tag.
fn tag_safe(value: &str, max_chars: usize) -> String {
    value
        .trim()
        .chars()
        .filter(|ch| !matches!(ch, '<' | '>'))
        .take(max_chars)
        .collect()
}

fn notice_text_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "text": { "type": "string" } },
        "required": ["text"],
        "additionalProperties": false,
    })
}

fn decode_notice_text(content: &str) -> Result<String, NoticeRewriteError> {
    #[derive(Deserialize)]
    struct Notice {
        text: String,
    }
    let body = content
        .trim()
        .trim_start_matches("```json")
        .trim_start_matches("```")
        .trim_end_matches("```")
        .trim();
    let text = serde_json::from_str::<Notice>(body)
        .map_err(|error| NoticeRewriteError::Response(error.to_string()))?
        .text;
    let text = text.trim();
    if text.is_empty() {
        return Err(NoticeRewriteError::Response("empty notice".to_owned()));
    }
    Ok(text.to_owned())
}

fn notice_rewrite_retryable_reason(error: &NoticeRewriteError) -> Option<FailureReason> {
    match error {
        NoticeRewriteError::Prompt(_) | NoticeRewriteError::Routing(_) => None,
        NoticeRewriteError::Generate(error) => retryable_reason(error),
        NoticeRewriteError::Response(_) => Some(FailureReason::ProviderProtocolError),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draw_queue() -> ServiceNotice {
        ServiceNotice::DrawQueue {
            ahead: 11,
            estimated_wait: "1 мин. 30 сек.".to_owned(),
        }
    }

    #[test]
    fn reworded_queue_notice_gets_the_facts_and_the_link_from_code() {
        assert_eq!(
            draw_queue()
                .render("Мяу, твой котик в очереди: впереди {ahead}, ждать {wait}. [Лапу сюда] — и без очереди."),
            Some(
                "Мяу, твой котик в очереди: впереди <u>11</u>, ждать <u>1 мин. 30 сек.</u>. <a href=\"https://t.me/PlotvoBot?start=vip\">Лапу сюда</a> — и без очереди."
                    .to_owned()
            )
        );
        assert_eq!(
            ServiceNotice::EditQueue {
                position: 12,
                estimated_wait: "2 мин.".to_owned(),
            }
            .render("Правка встала {position}-й & ждёт {wait}."),
            Some("Правка встала <u>12</u>-й &amp; ждёт <u>2 мин.</u>.".to_owned())
        );
    }

    #[test]
    fn reworded_notice_that_loses_a_fact_is_dropped() {
        for written in [
            "",
            "Впереди 11 заказов, ждать {wait}. [Жми].",
            "Впереди {ahead} и ещё {ahead}, ждать {wait}. [Жми].",
            "Впереди {ahead}, ждать {wait}, позиция {position}. [Жми].",
            "Впереди {ahead}, ждать {wait}.",
            "Впереди {ahead}, ждать {wait}. [Жми] или [вот сюда].",
            "Впереди {ahead}, ждать {wait}. <b>Жми</b> [тут].",
            "Впереди {ahead}, ждать {wait}. [] пусто.",
        ] {
            assert_eq!(draw_queue().render(written), None, "{written}");
        }
        let edit = ServiceNotice::EditQueue {
            position: 3,
            estimated_wait: "2 мин.".to_owned(),
        };
        assert_eq!(edit.render("Позиция {position}, [ждать] {wait}."), None);
        assert_eq!(
            edit.render("Позиция {position}, ждать {wait}. [Глянуть статус]"),
            Some("Позиция <u>3</u>, ждать <u>2 мин.</u>.".to_owned())
        );
        assert_eq!(
            ServiceNotice::VipEditFallback.render("Нарисую новую по описанию старой."),
            None
        );
        assert_eq!(
            ServiceNotice::VipEditFallback
                .render("Править чужие картинки — только с ВИП. Нарисую новую по описанию старой."),
            Some(
                "Править чужие картинки — только с ВИП. Нарисую новую по описанию старой."
                    .to_owned()
            )
        );
    }

    #[test]
    fn rewrite_input_carries_the_voice_the_request_and_the_template() {
        let persona = openplotva_dialog::Persona {
            persona: Some(openplotva_dialog::daily_persona_for_day(42, 12_345)),
            ..openplotva_dialog::Persona::default()
        };
        let input = notice_rewrite_input(&persona, "  нарисуй <b>замок</b>  ", &draw_queue());
        assert!(input.starts_with("<voice>\n  <name>"));
        assert!(input.contains("<request>нарисуй bзамок/b</request>"));
        assert!(input.ends_with(
            "<notice>Заказ записан в очередь, перед вами {ahead} заказов. Примерное время ожидания: {wait}. [Жми], если не хочешь ждать.</notice>\n<link>VIP-подписка: с ней картинки рисуются без очереди.</link>"
        ));

        let custom = openplotva_dialog::Persona {
            custom_persona: "Пиратка".to_owned(),
            persona: Some(openplotva_dialog::daily_persona_for_day(42, 12_345)),
            ..openplotva_dialog::Persona::default()
        };
        let input = notice_rewrite_input(&custom, "", &ServiceNotice::VipEditFallback);
        assert!(input.starts_with("<custom_persona>Пиратка</custom_persona>\n<notice>"));
        assert!(!input.contains("<voice>"));
        assert!(!input.contains("<request>"));
    }

    #[test]
    fn rewrite_rules_follow_the_notice_kind() -> Result<(), NoticeRewriteError> {
        let persona = openplotva_dialog::Persona::default();
        let draw = notice_rewrite_request(&persona, "", &draw_queue())?;
        assert_eq!(draw.name, NOTICE_REWRITE_WORKFLOW);
        assert_eq!(draw.schema["required"], json!(["text"]));
        let system = &draw.messages[0].content;
        assert!(system.contains("ровно один раз, буква в букву"));
        assert!(system.contains("короткий призыв перейти по ссылке"));

        let fallback = notice_rewrite_request(&persona, "", &ServiceNotice::VipEditFallback)?;
        let system = &fallback.messages[0].content;
        assert!(system.contains("В уведомлении нет меток"));
        assert!(system.contains("нет ссылки и кнопки"));
        assert!(!system.contains("<link>"));
        assert!(!system.contains("{{"));
        Ok(())
    }

    #[test]
    fn rewrite_request_reads_the_text_field() {
        assert_eq!(
            decode_notice_text("```json\n{\"text\": \" Жди \"}\n```")
                .ok()
                .as_deref(),
            Some("Жди")
        );
        for broken in ["Жди", "{\"text\": \"  \"}", "{}"] {
            assert!(
                matches!(
                    decode_notice_text(broken),
                    Err(NoticeRewriteError::Response(_))
                ),
                "{broken}"
            );
        }
    }
}
