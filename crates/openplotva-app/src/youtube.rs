//! App-level YouTube summary runtime for the dialog toolbox.

use std::{
    collections::HashMap,
    error::Error,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{StreamExt as _, stream};
use openplotva_config::AppConfig;
use openplotva_dialog::{DialogTraceArtifacts, DialogTraceUsage, YouTubeRequest};
use openplotva_llm::aifarm::{
    AIFARM_WORKLOAD_SUMMARY, AifarmClientConfig, AifarmHttpClient, AifarmHttpTransport,
    ChatCompletionRequest, ChatMessage, GatewayRequestFields, StatusUpdate,
    ephemeral_cache_control,
};
use openplotva_llm::gemini::{MODEL_GEMINI_FLASH_LITE, cache_contour_model};
use openplotva_llm::retry::{FailureReason, retryable_reason_from_message};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use url::Url;

use crate::{
    dialog_tools::{
        YouTubeSearchFuture, YouTubeSummarizer, YouTubeSummaryFuture, YouTubeSummaryResult,
    },
    routed_attempts::{
        RoutedAttempt, RoutedAttemptRunError, RoutedAttemptWalker, RoutedRequestContext,
    },
    youtube_farm::{TranscriptLine, YouTubeFarmClient, YouTubeFarmError, YouTubeVideo},
};

const GEMINI_API_BASE_URL: &str = "https://generativelanguage.googleapis.com/v1beta";
const YOUTUBE_SUMMARY_TEMPERATURE: f64 = 0.3;
/// Time for summarizing the transcript inside a dialog turn; unfinished parts are left out.
const PARTS_TIMEOUT: Duration = Duration::from_secs(40);
/// Time for merging the parts; without the merge they are shown one after another.
const MERGE_TIMEOUT: Duration = Duration::from_secs(15);
/// Parts of a long transcript summarized at the same time.
const PARALLEL_PARTS: usize = 3;

type BoxedError = Box<dyn Error + Send + Sync>;

/// Error returned by the YouTube summary runtime.
#[derive(Debug, Error)]
pub enum YouTubeSummaryError {
    /// Input is not a YouTube URL or 11-character video ID.
    #[error("invalid video identifier")]
    InvalidVideoIdentifier,
    /// YouTube or the farm service refused this video.
    #[error(transparent)]
    Farm(#[from] YouTubeFarmError),
    /// Google AI key is missing.
    #[error("google ai key is required")]
    MissingGoogleAiKey,
    /// Prompt loading failed.
    #[error(transparent)]
    Prompt(#[from] openplotva_prompts::PromptError),
    /// HTTP failed.
    #[error("{0}")]
    Http(String),
    /// JSON/XML decode failed.
    #[error("{0}")]
    Decode(String),
}

/// Runtime config for YouTube summary.
#[derive(Clone, Debug, PartialEq)]
pub struct YouTubeSummaryConfig {
    /// Google AI API key.
    pub api_key: String,
    /// Direct Gemini model.
    pub model: String,
    /// Gemini API base URL.
    pub base_url: String,
    /// Generation request timeout.
    pub request_timeout: Duration,
}

impl Default for YouTubeSummaryConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            model: MODEL_GEMINI_FLASH_LITE.to_owned(),
            base_url: GEMINI_API_BASE_URL.to_owned(),
            request_timeout: Duration::from_secs(600),
        }
    }
}

impl YouTubeSummaryConfig {
    fn with_defaults(mut self) -> Self {
        if self.model.trim().is_empty() {
            self.model = MODEL_GEMINI_FLASH_LITE.to_owned();
        }
        self.model = cache_contour_model(&self.model);
        if self.base_url.trim().is_empty() {
            self.base_url = GEMINI_API_BASE_URL.to_owned();
        }
        if self.request_timeout.is_zero() {
            self.request_timeout = Duration::from_secs(600);
        }
        self
    }
}

#[derive(Clone)]
pub struct RoutedYouTubeSummarizer {
    farm: YouTubeFarmClient,
    walker: RoutedAttemptWalker,
    config: Arc<AppConfig>,
}

impl RoutedYouTubeSummarizer {
    #[must_use]
    pub fn new(farm: YouTubeFarmClient, walker: RoutedAttemptWalker, config: &AppConfig) -> Self {
        Self {
            farm,
            walker,
            config: Arc::new(config.clone()),
        }
    }

    async fn run(
        &self,
        request: &YouTubeRequest,
    ) -> Result<YouTubeSummaryResult, YouTubeSummaryError> {
        let video_id = parse_youtube_video_id(&request.video)
            .ok_or(YouTubeSummaryError::InvalidVideoIdentifier)?;
        let video = self.farm.video(&video_id, request.comments).await?;
        Ok(summary_result(self, video).await)
    }
}

impl YouTubeSummaryModel for RoutedYouTubeSummarizer {
    fn complete<'a>(&'a self, stage: YouTubeStage, payload: &'a str) -> YouTubeModelFuture<'a> {
        Box::pin(async move {
            let config = Arc::clone(&self.config);
            let payload = payload.to_owned();
            self.walker
                .run(
                    RoutedRequestContext {
                        workflow_key: "youtube_summary".to_owned(),
                        vip: false,
                        ..RoutedRequestContext::default()
                    },
                    move |attempt| {
                        let config = Arc::clone(&config);
                        let payload = payload.clone();
                        async move {
                            generate_youtube_summary_with_attempt(&config, attempt, stage, &payload)
                                .await
                        }
                    },
                    youtube_summary_retryable,
                )
                .await
                .map_err(|error| match error {
                    RoutedAttemptRunError::Attempt(error) => error,
                    RoutedAttemptRunError::Routing(error) => {
                        YouTubeSummaryError::Http(error.to_string())
                    }
                })
        })
    }
}

impl YouTubeSummarizer for RoutedYouTubeSummarizer {
    fn summarize<'a>(&'a self, request: &'a YouTubeRequest) -> YouTubeSummaryFuture<'a> {
        Box::pin(async move {
            self.run(request)
                .await
                .map_err(|error| Box::new(error) as BoxedError)
        })
    }

    fn search<'a>(&'a self, query: &'a str) -> YouTubeSearchFuture<'a> {
        Box::pin(async move {
            self.farm
                .search(query)
                .await
                .map_err(|error| Box::new(YouTubeSummaryError::from(error)) as BoxedError)
        })
    }
}

#[derive(Clone)]
pub struct GeminiYouTubeSummarizer {
    cfg: YouTubeSummaryConfig,
    http: reqwest::Client,
}

impl GeminiYouTubeSummarizer {
    /// Build with explicit config.
    #[must_use]
    pub fn new(cfg: YouTubeSummaryConfig) -> Self {
        let cfg = cfg.with_defaults();
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(cfg.request_timeout)
            .build()
            .expect("YouTube reqwest client configuration is valid");
        Self { cfg, http }
    }

    async fn generate(
        &self,
        stage: YouTubeStage,
        payload: &str,
        provider: &str,
    ) -> Result<String, YouTubeSummaryError> {
        if self.cfg.api_key.trim().is_empty() {
            return Err(YouTubeSummaryError::MissingGoogleAiKey);
        }
        let system = openplotva_prompts::read(stage.prompt_name())?;
        let request = youtube_summary_gemini_request(&system, payload, stage);
        let model = cache_contour_model(&self.cfg.model);
        let url = gemini_generate_url(&self.cfg.base_url, &model)?;
        let trace = YouTubeCallTrace::begin(
            YouTubeTraceTags {
                provider,
                source: "youtube_routed",
                request_kind: "gemini.generateContent",
            },
            &model,
            &request,
        );
        let sent = self
            .http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header("x-goog-api-key", self.cfg.api_key.trim())
            .json(&request)
            .send()
            .await;
        let (status, body) = trace.read_response(sent).await?;
        if !status.is_success() {
            return Err(YouTubeSummaryError::Http(format!(
                "HTTP {}: {}",
                status.as_u16(),
                String::from_utf8_lossy(&body).trim()
            )));
        }
        decode_gemini_text(&body)
    }
}

async fn generate_youtube_summary_with_attempt(
    config: &AppConfig,
    attempt: RoutedAttempt,
    stage: YouTubeStage,
    payload: &str,
) -> Result<String, YouTubeSummaryError> {
    if attempt.protocol == Some(openplotva_llm::provider_schema::Protocol::Genkit) {
        let (api_key, base_url) =
            crate::provider_transport::gemini_endpoint_for_attempt(config, &attempt)
                .map_err(|error| YouTubeSummaryError::Http(error.to_string()))?;
        let summarizer = GeminiYouTubeSummarizer::new(YouTubeSummaryConfig {
            api_key,
            base_url,
            model: attempt.model_name.clone(),
            request_timeout: Duration::from_secs(
                config.llm.dialog.request_timeout_seconds.max(1) as u64
            ),
        });
        return summarizer
            .generate(stage, payload, &attempt.provider_name)
            .await;
    }
    if routed_attempt_uses_discovery(&attempt) {
        let client = AifarmHttpClient::new(youtube_farm_client_config(config, &attempt)?);
        return complete_youtube_stage_through_discovery(&client, &attempt, stage, payload).await;
    }
    let client_config = crate::provider_transport::openai_client_for_attempt(
        config,
        &attempt,
        AifarmClientConfig {
            request_timeout: Duration::from_secs(
                config.open_router.request_timeout_seconds.max(1) as u64
            ),
            ..AifarmClientConfig::default()
        },
    )
    .map_err(|error| YouTubeSummaryError::Http(error.to_string()))?;
    let system = openplotva_prompts::read(stage.prompt_name())?;
    let model = &client_config.default_model;
    let mut request = youtube_summary_openai_request(
        model,
        &system,
        payload,
        stage,
        attempt.supports_cache_control(),
    );
    let gateway = GatewayRequestFields::from_overrides(&attempt.overrides.extra);
    request.provider = gateway.provider;
    request.reasoning = gateway.reasoning;
    if client_config.direct_url.is_empty() {
        return Err(YouTubeSummaryError::Http(
            "routed provider has no chat completions endpoint".into(),
        ));
    }
    let endpoint = &client_config.direct_url;
    let api_key = &client_config.api_key;
    let timeout = client_config.request_timeout;
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
        .expect("routed YouTube reqwest client configuration is valid");
    let mut builder = http
        .post(endpoint)
        .bearer_auth(api_key.trim())
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(&request);
    if let Some(site_url) = attempt
        .provider_config
        .get("site_url")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
    {
        builder = builder.header("HTTP-Referer", site_url.trim());
    }
    if let Some(app_title) = attempt
        .provider_config
        .get("app_title")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
    {
        builder = builder.header("X-Title", app_title.trim());
    }
    let trace = YouTubeCallTrace::begin(
        YouTubeTraceTags {
            provider: &attempt.provider_name,
            source: "youtube_routed",
            request_kind: "openai.chat.completions",
        },
        model,
        &request,
    );
    let sent = builder.send().await;
    let retry_after = sent
        .as_ref()
        .ok()
        .and_then(|response| response.headers().get(reqwest::header::RETRY_AFTER))
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let (status, body) = trace.read_response(sent).await?;
    if !status.is_success() {
        let mut message = format!(
            "HTTP {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(&body).trim()
        );
        if let Some(retry_after) = retry_after
            && !retry_after.trim().is_empty()
        {
            message.push_str(&format!(" retry_after_seconds={}", retry_after.trim()));
        }
        return Err(YouTubeSummaryError::Http(message));
    }
    decode_openai_text(&body)
}

fn routed_attempt_uses_discovery(attempt: &RoutedAttempt) -> bool {
    let (service, endpoint) = attempt.discovery_names();
    attempt.protocol == Some(openplotva_llm::provider_schema::Protocol::OpenAiCompat)
        && (service.is_some() || endpoint.is_some())
}

/// Farm models answer through Discovery jobs, not a chat completions URL.
async fn complete_youtube_stage_through_discovery<T: AifarmHttpTransport>(
    client: &AifarmHttpClient<T>,
    attempt: &RoutedAttempt,
    stage: YouTubeStage,
    payload: &str,
) -> Result<String, YouTubeSummaryError> {
    let system = openplotva_prompts::read(stage.prompt_name())?;
    let request = youtube_summary_farm_request(attempt, &system, payload, stage);
    let mut ignore_status = |_status: StatusUpdate| {};
    let result = client
        .complete(request, &mut ignore_status)
        .await
        .map_err(|error| YouTubeSummaryError::Http(error.to_string()))?;
    let body = match result.response {
        Some(response) => serde_json::to_vec(&response)
            .map_err(|error| YouTubeSummaryError::Decode(error.to_string()))?,
        None => result.raw_body.into_bytes(),
    };
    decode_openai_text(&body)
}

fn youtube_farm_client_config(
    config: &AppConfig,
    attempt: &RoutedAttempt,
) -> Result<AifarmClientConfig, YouTubeSummaryError> {
    let dialog = &config.llm.dialog;
    let seconds = |value: i32| Duration::from_secs(u64::try_from(value).unwrap_or(0));
    crate::provider_transport::openai_client_for_attempt(
        config,
        attempt,
        AifarmClientConfig {
            base_url: config.llm.discovery.base_url.clone(),
            service_name: dialog.discovery_service_name.clone(),
            endpoint_name: dialog.discovery_endpoint_name.clone(),
            request_timeout: seconds(dialog.request_timeout_seconds),
            poll_interval: seconds(dialog.poll_interval_seconds),
            task_timeout: seconds(dialog.task_timeout_seconds),
            capacity_wait: seconds(dialog.aifarm_capacity_wait_seconds),
            capacity_poll_interval: seconds(dialog.aifarm_capacity_poll_seconds),
            workload: AIFARM_WORKLOAD_SUMMARY.to_owned(),
            ..AifarmClientConfig::default()
        },
    )
    .map_err(|error| YouTubeSummaryError::Http(error.to_string()))
}

fn youtube_summary_farm_request(
    attempt: &RoutedAttempt,
    system: &str,
    payload: &str,
    stage: YouTubeStage,
) -> ChatCompletionRequest {
    let model = attempt.model_name.trim();
    let (temperature, top_p, top_k) = youtube_sampling(model);
    let mut request = ChatCompletionRequest {
        model: model.to_owned(),
        messages: vec![
            ChatMessage {
                role: "system".to_owned(),
                content: system.to_owned(),
                ..ChatMessage::default()
            },
            ChatMessage {
                role: "user".to_owned(),
                content: payload.to_owned(),
                ..ChatMessage::default()
            },
        ],
        max_tokens: stage.max_output_tokens(),
        temperature: Some(temperature),
        top_p,
        top_k: top_k.map(f64::from),
        include_reasoning: Some(false),
        trace: Some(youtube_farm_call_trace(&attempt.provider_name)),
        ..ChatCompletionRequest::default()
    };
    let enable_thinking = attempt
        .overrides
        .extra
        .get("enable_thinking")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    request.set_chat_template_kwargs(json!({ "enable_thinking": enable_thinking }));
    request
}

fn youtube_farm_call_trace(provider: &str) -> openplotva_llm::LlmCallTrace {
    openplotva_llm::LlmCallTrace {
        context: openplotva_llm::LlmCallContext::default(),
        tags: openplotva_llm::LlmCallTags {
            provider: provider.to_owned(),
            source: "youtube_routed".to_owned(),
            flow: "youtube_summary".to_owned(),
            mode: "text".to_owned(),
            request_kind: "openai.chat.completions".to_owned(),
            iteration: 1,
            docs_chars: 0,
        },
    }
}

struct YouTubeTraceTags<'a> {
    provider: &'a str,
    source: &'a str,
    request_kind: &'a str,
}

struct YouTubeCallTrace {
    artifact: DialogTraceArtifacts,
    started: Instant,
}

impl YouTubeCallTrace {
    fn begin<T: Serialize>(tags: YouTubeTraceTags<'_>, model: &str, request: &T) -> Self {
        let raw_request = serde_json::to_value(request).ok();
        let prompt_chars = raw_request.as_ref().map_or(0, |value| {
            i32::try_from(value.to_string().len()).unwrap_or(i32::MAX)
        });
        let request_param = |openai: &str, gemini: &str| {
            raw_request
                .as_ref()
                .and_then(|value| value.get(openai).or_else(|| value.pointer(gemini)))
                .cloned()
        };
        let max_tokens = request_param("max_tokens", "/generationConfig/maxOutputTokens");
        let temperature = request_param("temperature", "/generationConfig/temperature");
        Self {
            artifact: DialogTraceArtifacts {
                provider: tags.provider.trim().to_owned(),
                request_kind: tags.request_kind.to_owned(),
                source: tags.source.to_owned(),
                mode: "text".to_owned(),
                flow: "youtube_summary".to_owned(),
                iteration: 1,
                model: model.trim().to_owned(),
                raw_request,
                inference_params: Some(json!({
                    "max_tokens": max_tokens,
                    "temperature": temperature,
                })),
                prompt_chars,
                prompt_messages: 2,
                ..DialogTraceArtifacts::default()
            },
            started: Instant::now(),
        }
    }

    async fn read_response(
        self,
        sent: Result<reqwest::Response, reqwest::Error>,
    ) -> Result<(reqwest::StatusCode, Vec<u8>), YouTubeSummaryError> {
        let response = match sent {
            Ok(response) => response,
            Err(error) => {
                let error = http_error_text(error);
                self.finish(None, Some(error.to_string()));
                return Err(error);
            }
        };
        let status = response.status();
        match response.bytes().await {
            Ok(body) => {
                let error = (!status.is_success()).then(|| format!("HTTP {}", status.as_u16()));
                self.finish(Some(&body), error);
                Ok((status, body.to_vec()))
            }
            Err(error) => {
                let error = http_error_text(error);
                self.finish(None, Some(error.to_string()));
                Err(error)
            }
        }
    }

    fn finish(self, body: Option<&[u8]>, error: Option<String>) {
        let duration_ms = i32::try_from(self.started.elapsed().as_millis()).unwrap_or(i32::MAX);
        openplotva_llm::trace::observe(openplotva_llm::LlmCallRecord {
            artifact: youtube_trace_artifact(self.artifact, body, error),
            duration_ms,
            ..openplotva_llm::LlmCallRecord::default()
        });
    }
}

fn youtube_trace_artifact(
    mut artifact: DialogTraceArtifacts,
    body: Option<&[u8]>,
    error: Option<String>,
) -> DialogTraceArtifacts {
    let response = body.and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
    artifact.usage = response.as_ref().and_then(youtube_trace_usage);
    artifact.raw_response = response;
    artifact.error = error.unwrap_or_default();
    artifact
}

fn youtube_trace_usage(response: &serde_json::Value) -> Option<DialogTraceUsage> {
    let count = |value: &serde_json::Value, key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_i64)
            .and_then(|count| i32::try_from(count).ok())
            .unwrap_or_default()
    };
    if let Some(usage) = response.get("usage") {
        return Some(DialogTraceUsage {
            input_tokens: count(usage, "prompt_tokens"),
            output_tokens: count(usage, "completion_tokens"),
            total_tokens: count(usage, "total_tokens"),
            cached_tokens: usage
                .get("prompt_tokens_details")
                .map_or(0, |details| count(details, "cached_tokens")),
            ..DialogTraceUsage::default()
        });
    }
    let usage = response.get("usageMetadata")?;
    Some(DialogTraceUsage {
        input_tokens: count(usage, "promptTokenCount"),
        output_tokens: count(usage, "candidatesTokenCount"),
        total_tokens: count(usage, "totalTokenCount"),
        cached_tokens: count(usage, "cachedContentTokenCount"),
        thoughts_tokens: count(usage, "thoughtsTokenCount"),
        ..DialogTraceUsage::default()
    })
}

fn youtube_summary_retryable(error: &YouTubeSummaryError) -> Option<FailureReason> {
    match error {
        YouTubeSummaryError::Http(message) => retryable_reason_from_message(message),
        _ => None,
    }
}

#[must_use]
pub fn parse_youtube_video_id(input: &str) -> Option<String> {
    let value = input.trim();
    if value.is_empty() {
        return None;
    }
    if let Some(id) = extract_youtube_video_id_from_text(value) {
        return Some(id);
    }
    if value.len() == 11 && is_valid_video_id(value) {
        return Some(value.to_owned());
    }
    None
}

fn extract_youtube_video_id_from_text(value: &str) -> Option<String> {
    find_after_any(value, &["youtu.be/"])
        .or_else(|| {
            find_after_any(
                value,
                &[
                    "youtube.com/shorts/",
                    "youtube.com/live/",
                    "youtube.com/embed/",
                    "youtube.com/v/",
                ],
            )
        })
        .or_else(|| find_watch_video_id(value))
}

fn find_after_any(value: &str, prefixes: &[&str]) -> Option<String> {
    prefixes
        .iter()
        .find_map(|prefix| find_video_id_after_prefix(value, prefix))
}

fn find_video_id_after_prefix(value: &str, prefix: &str) -> Option<String> {
    let start = value.find(prefix)? + prefix.len();
    take_video_id(&value[start..])
}

fn find_watch_video_id(value: &str) -> Option<String> {
    let mut rest = value;
    while let Some(pos) = rest.find("youtube.com/watch?") {
        let query = &rest[pos + "youtube.com/watch?".len()..];
        for part in query.split('&') {
            if let Some(candidate) = part.strip_prefix("v=") {
                return take_video_id(candidate);
            }
        }
        rest = &query[query.len().min(1)..];
    }
    None
}

fn take_video_id(value: &str) -> Option<String> {
    let candidate: String = value.chars().take(11).collect();
    if candidate.len() == 11 && is_valid_video_id(&candidate) {
        Some(candidate)
    } else {
        None
    }
}

fn is_valid_video_id(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn trim_youtube_transcript_like_go(transcript: &str) -> String {
    let trimmed = transcript.trim();
    if trimmed.len() <= 12_000 {
        return trimmed.to_owned();
    }
    let mut end = 12_000;
    while !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].to_owned()
}

fn youtube_summary_gemini_request(
    system: &str,
    payload: &str,
    stage: YouTubeStage,
) -> GeminiTextRequest {
    GeminiTextRequest {
        system_instruction: Some(GeminiTextContent {
            role: String::new(),
            parts: vec![GeminiTextPart {
                text: system.to_owned(),
            }],
        }),
        contents: vec![GeminiTextContent {
            role: "user".to_owned(),
            parts: vec![GeminiTextPart {
                text: payload.to_owned(),
            }],
        }],
        generation_config: GeminiTextGenerationConfig {
            max_output_tokens: stage.max_output_tokens(),
            temperature: YOUTUBE_SUMMARY_TEMPERATURE,
            response_mime_type: "application/json".to_owned(),
        },
    }
}

/// Qwen 3.6/3.8 publish temperature 0.7, top_p 0.8 and top_k 20 for
/// non-thinking use; other models keep the previous 0.3.
fn youtube_sampling(model: &str) -> (f64, Option<f64>, Option<i32>) {
    if model.to_ascii_lowercase().contains("qwen") {
        (0.7, Some(0.8), Some(20))
    } else {
        (YOUTUBE_SUMMARY_TEMPERATURE, None, None)
    }
}

/// No `response_format`: the prompt asks for JSON, which kept the summary's
/// shape in every eval run. Structured modes differ between the providers a
/// route can reach, and `json_object` mode garbled the first key on a vLLM
/// server that decodes without whitespace (`disable_any_whitespace`).
fn youtube_summary_openai_request(
    model: &str,
    system: &str,
    payload: &str,
    stage: YouTubeStage,
    system_cache_breakpoint: bool,
) -> OpenAiChatCompletionRequest {
    let (temperature, top_p, top_k) = youtube_sampling(model);
    let system_content = if system_cache_breakpoint {
        json!([{ "type": "text", "text": system, "cache_control": ephemeral_cache_control() }])
    } else {
        json!(system)
    };
    OpenAiChatCompletionRequest {
        model: model.to_owned(),
        messages: vec![
            OpenAiChatMessage {
                role: "system".to_owned(),
                content: system_content,
            },
            OpenAiChatMessage {
                role: "user".to_owned(),
                content: json!(payload),
            },
        ],
        max_tokens: stage.max_output_tokens(),
        temperature,
        top_p,
        top_k,
        provider: None,
        reasoning: None,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct GeminiTextRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    system_instruction: Option<GeminiTextContent>,
    contents: Vec<GeminiTextContent>,
    generation_config: GeminiTextGenerationConfig,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct GeminiTextContent {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    role: String,
    parts: Vec<GeminiTextPart>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct GeminiTextPart {
    text: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct GeminiTextGenerationConfig {
    max_output_tokens: i32,
    temperature: f64,
    response_mime_type: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct OpenAiChatCompletionRequest {
    model: String,
    messages: Vec<OpenAiChatMessage>,
    max_tokens: i32,
    temperature: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_k: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning: Option<serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct OpenAiChatMessage {
    role: String,
    content: serde_json::Value,
}

fn gemini_generate_url(base_url: &str, model: &str) -> Result<String, YouTubeSummaryError> {
    let model = gemini_api_model_name(model);
    let mut url = Url::parse(base_url.trim())
        .map_err(|error| YouTubeSummaryError::Decode(format!("gemini base url: {error}")))?;
    {
        let mut path = url.path_segments_mut().map_err(|()| {
            YouTubeSummaryError::Decode("gemini base url cannot be a base".to_owned())
        })?;
        path.pop_if_empty();
        path.push("models");
        path.push(&format!("{model}:generateContent"));
    }
    Ok(url.to_string())
}

fn gemini_api_model_name(model: &str) -> String {
    let trimmed = cache_contour_model(model);
    strip_prefix_fold(&trimmed, "googleai/")
        .or_else(|| strip_prefix_fold(&trimmed, "vertexai/"))
        .unwrap_or(trimmed.as_str())
        .to_owned()
}

fn strip_prefix_fold<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    value
        .get(..prefix.len())
        .filter(|head| head.eq_ignore_ascii_case(prefix))?;
    value.get(prefix.len()..)
}

fn decode_gemini_text(body: &[u8]) -> Result<String, YouTubeSummaryError> {
    let decoded: GeminiGenerateContentResponse = serde_json::from_slice(body).map_err(|error| {
        YouTubeSummaryError::Decode(format!("decode Gemini response JSON: {error}"))
    })?;
    if let Some(reason) = decoded
        .prompt_feedback
        .block_reason
        .filter(|value| !value.trim().is_empty())
    {
        return Err(YouTubeSummaryError::Http(reason));
    }
    let Some(candidate) = decoded.candidates.first() else {
        return Err(YouTubeSummaryError::Http("empty model response".to_owned()));
    };
    if !candidate.finish_reason.trim().is_empty()
        && candidate.finish_reason != "STOP"
        && candidate.finish_reason != "MAX_TOKENS"
    {
        return Err(YouTubeSummaryError::Http(candidate.finish_reason.clone()));
    }
    let text = candidate
        .content
        .parts
        .iter()
        .map(|part| part.text.as_str())
        .collect::<String>();
    if text.trim().is_empty() {
        return Err(YouTubeSummaryError::Http("empty model response".to_owned()));
    }
    Ok(text)
}

fn decode_openai_text(body: &[u8]) -> Result<String, YouTubeSummaryError> {
    let decoded: OpenAiChatCompletionResponse = serde_json::from_slice(body).map_err(|error| {
        YouTubeSummaryError::Decode(format!("decode OpenAI-compatible response JSON: {error}"))
    })?;
    if let Some(error) = decoded.error {
        return Err(YouTubeSummaryError::Http(error.message));
    }
    let Some(choice) = decoded.choices.first() else {
        return Err(YouTubeSummaryError::Http("empty model response".to_owned()));
    };
    if !choice.finish_reason.trim().is_empty()
        && choice.finish_reason != "stop"
        && choice.finish_reason != "length"
    {
        return Err(YouTubeSummaryError::Http(choice.finish_reason.clone()));
    }
    let text = choice.message.content.clone();
    if text.trim().is_empty() {
        return Err(YouTubeSummaryError::Http("empty model response".to_owned()));
    }
    Ok(text)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiGenerateContentResponse {
    #[serde(default)]
    candidates: Vec<GeminiCandidate>,
    #[serde(default)]
    prompt_feedback: GeminiPromptFeedback,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiPromptFeedback {
    block_reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiCandidate {
    #[serde(default)]
    content: GeminiResponseContent,
    #[serde(default)]
    finish_reason: String,
}

#[derive(Debug, Default, Deserialize)]
struct GeminiResponseContent {
    #[serde(default)]
    parts: Vec<GeminiResponsePart>,
}

#[derive(Debug, Default, Deserialize)]
struct GeminiResponsePart {
    #[serde(default)]
    text: String,
}

#[derive(Debug, Default, Deserialize)]
struct OpenAiChatCompletionResponse {
    #[serde(default)]
    choices: Vec<OpenAiChoice>,
    error: Option<OpenAiError>,
}

#[derive(Debug, Default, Deserialize)]
struct OpenAiChoice {
    #[serde(default)]
    message: OpenAiChoiceMessage,
    #[serde(default)]
    finish_reason: String,
}

#[derive(Debug, Default, Deserialize)]
struct OpenAiChoiceMessage {
    #[serde(default)]
    content: String,
}

#[derive(Debug, Deserialize)]
struct OpenAiError {
    message: String,
}

fn http_error_text(error: reqwest::Error) -> YouTubeSummaryError {
    YouTubeSummaryError::Http(error.without_url().to_string())
}

/// Longest segment built from merged caption fragments.
const SEGMENT_MAX_CHARS: usize = 240;
/// Transcripts longer than this are summarized in parts and merged.
const SINGLE_CALL_MAX_CHARS: usize = 40_000;
/// Characters per part of a long transcript.
const PART_MAX_CHARS: usize = 30_000;
/// Most sections a summary shows.
const MAX_SUMMARY_SECTIONS: usize = 12;
const SUMMARY_TASK_LINE: &str =
    "По транскрипту выше верни JSON с саммари, как описано в инструкции.";
const MERGE_TASK_LINE: &str =
    "По частям выше верни один JSON с саммари всего видео, как описано в инструкции.";

/// The model calls of a summary: one per transcript (or per part of a long
/// one), and a merge call over the parts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum YouTubeStage {
    Summary,
    Merge,
}

impl YouTubeStage {
    const fn prompt_name(self) -> &'static str {
        match self {
            Self::Summary => "youtube/summary_system",
            Self::Merge => "youtube/merge",
        }
    }

    const fn max_output_tokens(self) -> i32 {
        match self {
            Self::Summary => 4096,
            Self::Merge => 8192,
        }
    }
}

type YouTubeModelFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, YouTubeSummaryError>> + Send + 'a>>;

/// One summary model call on a summarizer's transport; returns the JSON text.
trait YouTubeSummaryModel: Send + Sync {
    fn complete<'a>(&'a self, stage: YouTubeStage, payload: &'a str) -> YouTubeModelFuture<'a>;
}

/// A merged caption sentence with its id and start time.
#[derive(Clone, Debug, PartialEq)]
struct TranscriptSegment {
    id: String,
    start: f64,
    text: String,
}

/// Merge caption fragments into sentences: a segment ends at sentence
/// punctuation or at `SEGMENT_MAX_CHARS`, keeps the start of its first
/// fragment, and gets the id `s1`, `s2`, …
fn transcript_segments(lines: &[TranscriptLine]) -> Vec<TranscriptSegment> {
    let mut segments = Vec::new();
    let mut text = String::new();
    let mut start = 0.0;
    for line in lines {
        let piece = line.text.split_whitespace().collect::<Vec<_>>().join(" ");
        if piece.is_empty() {
            continue;
        }
        if text.is_empty() {
            start = line.start;
        } else {
            text.push(' ');
        }
        text.push_str(&piece);
        if text.ends_with(['.', '!', '?', '…']) || text.chars().count() >= SEGMENT_MAX_CHARS {
            segments.push(TranscriptSegment {
                id: format!("s{}", segments.len() + 1),
                start,
                text: std::mem::take(&mut text),
            });
        }
    }
    if !text.is_empty() {
        segments.push(TranscriptSegment {
            id: format!("s{}", segments.len() + 1),
            start,
            text,
        });
    }
    segments
}

pub(crate) fn timecode(seconds: f64) -> String {
    let total = if seconds.is_finite() && seconds > 0.0 {
        seconds as u64
    } else {
        0
    };
    format!(
        "{:02}:{:02}:{:02}",
        total / 3600,
        total / 60 % 60,
        total % 60
    )
}

fn escape_telegram_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn segment_line(segment: &TranscriptSegment) -> String {
    format!(
        "[{} {}] {}",
        segment.id,
        timecode(segment.start),
        segment.text.replace('<', "&lt;")
    )
}

/// User message of a summary call: the numbered transcript (or one part of it),
/// then the task.
fn summary_payload(segments: &[TranscriptSegment], part: Option<(usize, usize)>) -> String {
    let mut out = String::from("<transcript");
    if let Some((index, total)) = part {
        out.push_str(&format!(" part=\"{index}\" of=\"{total}\""));
    }
    out.push_str(">\n");
    for segment in segments {
        out.push_str(&segment_line(segment));
        out.push('\n');
    }
    out.push_str("</transcript>\n");
    out.push_str(SUMMARY_TASK_LINE);
    out
}

/// The whole transcript when it is short, otherwise parts of at most
/// `PART_MAX_CHARS` characters on segment boundaries.
fn transcript_parts(segments: &[TranscriptSegment]) -> Vec<&[TranscriptSegment]> {
    let sizes: Vec<usize> = segments
        .iter()
        .map(|segment| segment_line(segment).chars().count() + 1)
        .collect();
    if sizes.iter().sum::<usize>() <= SINGLE_CALL_MAX_CHARS {
        return vec![segments];
    }
    let mut parts = Vec::new();
    let mut start = 0;
    let mut used = 0;
    for (index, size) in sizes.iter().enumerate() {
        if used + size > PART_MAX_CHARS && index > start {
            parts.push(&segments[start..index]);
            start = index;
            used = 0;
        }
        used += size;
    }
    parts.push(&segments[start..]);
    parts
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct SummaryJson {
    #[serde(default)]
    overview: String,
    #[serde(default)]
    sections: Vec<SummarySection>,
    #[serde(default)]
    conclusion: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct SummarySection {
    #[serde(default)]
    segment_id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    points: Vec<String>,
}

fn decode_summary_json(text: &str) -> Result<SummaryJson, YouTubeSummaryError> {
    let trimmed = text.trim();
    let object = match (trimmed.find('{'), trimmed.rfind('}')) {
        (Some(start), Some(end)) if end > start => &trimmed[start..=end],
        _ => {
            return Err(YouTubeSummaryError::Decode(
                "summary response holds no JSON object".to_owned(),
            ));
        }
    };
    serde_json::from_str(object)
        .map_err(|error| YouTubeSummaryError::Decode(format!("summary JSON: {error}")))
}

/// User message of the merge call: every part's overview, sections with their
/// segment ids, and conclusion, then the task.
fn merge_payload(parts: &[SummaryJson], segments: &[TranscriptSegment]) -> String {
    let starts: HashMap<&str, f64> = segments
        .iter()
        .map(|segment| (segment.id.as_str(), segment.start))
        .collect();
    let mut out = String::from("<parts>\n");
    for (index, part) in parts.iter().enumerate() {
        out.push_str(&format!("<part index=\"{}\">\n", index + 1));
        out.push_str(&format!("overview: {}\n", part.overview.trim()));
        for section in &part.sections {
            let id = section.segment_id.trim();
            let Some(start) = starts.get(id) else {
                continue;
            };
            out.push_str(&format!(
                "[{id} {}] {}: {}\n",
                timecode(*start),
                section.title.trim().replace('<', "&lt;"),
                section.points.join("; ").replace('<', "&lt;")
            ));
        }
        out.push_str(&format!(
            "conclusion: {}\n</part>\n",
            part.conclusion.trim()
        ));
    }
    out.push_str("</parts>\n");
    out.push_str(MERGE_TASK_LINE);
    out
}

/// Telegram HTML for a summary. Timecodes come from the segment ids, a section
/// naming an unknown id is dropped, every text is escaped, and only `<b>` and
/// `<i>` tags are written.
fn render_summary_html(
    summary: &SummaryJson,
    segments: &[TranscriptSegment],
    max_sections: usize,
) -> String {
    let starts: HashMap<&str, f64> = segments
        .iter()
        .map(|segment| (segment.id.as_str(), segment.start))
        .collect();
    let mut sections: Vec<(f64, &SummarySection)> = summary
        .sections
        .iter()
        .filter_map(|section| {
            let start = starts.get(section.segment_id.trim()).copied();
            if start.is_none() {
                tracing::warn!(
                    segment_id = %section.segment_id,
                    "youtube summary section names an unknown segment; dropped"
                );
            }
            start.map(|start| (start, section))
        })
        .collect();
    sections.sort_by(|left, right| left.0.total_cmp(&right.0));
    sections.truncate(max_sections);
    let mut blocks = Vec::new();
    let overview = summary.overview.trim();
    if !overview.is_empty() {
        blocks.push(escape_telegram_html(overview));
    }
    for (start, section) in sections {
        let mut block = format!(
            "[{}] <b>{}</b>",
            timecode(start),
            escape_telegram_html(section.title.trim())
        );
        for point in section.points.iter().map(|point| point.trim()) {
            if !point.is_empty() {
                block.push_str("\n• ");
                block.push_str(&escape_telegram_html(point));
            }
        }
        blocks.push(block);
    }
    let conclusion = summary.conclusion.trim();
    if !conclusion.is_empty() {
        blocks.push(format!("<i>{}</i>", escape_telegram_html(conclusion)));
    }
    blocks.join("\n\n")
}

#[derive(Debug, Default)]
struct TranscriptSummary {
    html: String,
    /// Where the summarized text ends when the rest did not fit in the time.
    covered_until: Option<f64>,
}

/// Summarize the segments: one call for a short transcript; for a long one a
/// call per part and a merge call that keeps at most `MAX_SUMMARY_SECTIONS`.
async fn summarize_segments(
    model: &dyn YouTubeSummaryModel,
    segments: &[TranscriptSegment],
) -> TranscriptSummary {
    let parts = transcript_parts(segments);
    let payloads: Vec<String> = match parts.as_slice() {
        [part] => vec![summary_payload(part, None)],
        parts => parts
            .iter()
            .enumerate()
            .map(|(index, part)| summary_payload(part, Some((index + 1, parts.len()))))
            .collect(),
    };
    let calls: Vec<_> = payloads
        .iter()
        .map(|payload| model.complete(YouTubeStage::Summary, payload))
        .collect();
    let mut answers = stream::iter(calls).buffered(PARALLEL_PARTS);
    let deadline = tokio::time::Instant::now() + PARTS_TIMEOUT;
    let mut summaries: Vec<SummaryJson> = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, answers.next()).await {
            Ok(Some(answer)) => match answer.and_then(|text| decode_summary_json(&text)) {
                Ok(summary) => summaries.push(summary),
                Err(error) => {
                    tracing::warn!(%error, "youtube transcript part was not summarized");
                    break;
                }
            },
            Ok(None) => break,
            Err(_) => {
                tracing::warn!(
                    done = summaries.len(),
                    total = parts.len(),
                    "youtube summary ran out of time"
                );
                break;
            }
        }
    }
    let html = match summaries.as_slice() {
        [] => return TranscriptSummary::default(),
        [summary] => render_summary_html(summary, segments, MAX_SUMMARY_SECTIONS),
        summaries => match merge_summaries(model, summaries, segments).await {
            Some(merged) => render_summary_html(&merged, segments, MAX_SUMMARY_SECTIONS),
            None => render_summary_html(&joined(summaries), segments, usize::MAX),
        },
    };
    TranscriptSummary {
        html,
        covered_until: parts
            .get(summaries.len())
            .and_then(|part| part.first())
            .map(|segment| segment.start),
    }
}

async fn merge_summaries(
    model: &dyn YouTubeSummaryModel,
    summaries: &[SummaryJson],
    segments: &[TranscriptSegment],
) -> Option<SummaryJson> {
    let payload = merge_payload(summaries, segments);
    let answer =
        tokio::time::timeout(MERGE_TIMEOUT, model.complete(YouTubeStage::Merge, &payload)).await;
    match answer.map(|answer| answer.and_then(|text| decode_summary_json(&text))) {
        Ok(Ok(merged)) => Some(merged),
        Ok(Err(error)) => {
            tracing::warn!(%error, "youtube summary parts were not merged");
            None
        }
        Err(_) => {
            tracing::warn!("merging youtube summary parts timed out");
            None
        }
    }
}

fn joined(summaries: &[SummaryJson]) -> SummaryJson {
    SummaryJson {
        overview: summaries
            .iter()
            .map(|summary| summary.overview.trim())
            .collect::<Vec<_>>()
            .join(" "),
        sections: summaries
            .iter()
            .flat_map(|summary| summary.sections.iter().cloned())
            .collect(),
        conclusion: String::new(),
    }
}

/// The video with a summary of its transcript. A failed summary does not lose
/// the video: its details and transcript are enough for an answer.
async fn summary_result(
    model: &dyn YouTubeSummaryModel,
    video: YouTubeVideo,
) -> YouTubeSummaryResult {
    let segments = video
        .transcript
        .as_ref()
        .map(|transcript| transcript_segments(&transcript.lines))
        .unwrap_or_default();
    if segments.is_empty() {
        return YouTubeSummaryResult {
            video,
            ..YouTubeSummaryResult::default()
        };
    }
    let summary = summarize_segments(model, &segments).await;
    let full = segments
        .iter()
        .map(|segment| format!("[{}] {}", timecode(segment.start), segment.text))
        .collect::<Vec<_>>()
        .join("\n");
    let transcript = trim_youtube_transcript_like_go(&full);
    YouTubeSummaryResult {
        transcript_cut: transcript.len() < full.len(),
        video,
        summary: summary.html,
        summary_covers_seconds: summary.covered_until,
        transcript,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_video_id_parser_matches_go_inputs() {
        for input in [
            "dQw4w9WgXcQ",
            " https://youtu.be/dQw4w9WgXcQ ",
            "https://www.youtube.com/watch?foo=1&v=dQw4w9WgXcQ&t=4",
            "https://youtube.com/shorts/dQw4w9WgXcQ",
            "https://youtube.com/live/dQw4w9WgXcQ?si=x",
            "https://youtube.com/embed/dQw4w9WgXcQ",
            "https://youtube.com/v/dQw4w9WgXcQ",
            "summarize youtube.com/watch?v=dQw4w9WgXcQ please",
            "please review https://youtu.be/dQw4w9WgXcQ?t=42",
        ] {
            assert_eq!(
                parse_youtube_video_id(input).as_deref(),
                Some("dQw4w9WgXcQ"),
                "{input}"
            );
        }
        assert_eq!(parse_youtube_video_id("bad id"), None);
        assert_eq!(
            parse_youtube_video_id("https://example.test/dQw4w9WgXcQ"),
            None
        );
    }

    #[test]
    fn youtube_transcript_trim_caps_gemini_input_like_go() {
        let transcript = format!("  {}\n{}tail  ", "a".repeat(12_000), "b".repeat(128));

        let out = trim_youtube_transcript_like_go(&transcript);

        assert_eq!(out.len(), 12_000);
        assert!(out.starts_with('a'));
        assert!(!out.contains("tail"));
    }

    #[test]
    fn youtube_summary_gemini_request_asks_for_json_within_the_stage_budget() {
        let request = youtube_summary_gemini_request("sys", "payload", YouTubeStage::Summary);
        let value = serde_json::to_value(&request).expect("json");

        assert_eq!(value["systemInstruction"]["parts"][0]["text"], "sys");
        assert_eq!(value["contents"][0]["role"], "user");
        assert_eq!(value["contents"][0]["parts"][0]["text"], "payload");
        assert_eq!(value["generationConfig"]["maxOutputTokens"], 4096);
        assert_eq!(value["generationConfig"]["temperature"], 0.3);
        assert_eq!(
            value["generationConfig"]["responseMimeType"],
            "application/json"
        );
        let merge = youtube_summary_gemini_request("sys", "payload", YouTubeStage::Merge);
        let merge = serde_json::to_value(&merge).expect("json");
        assert_eq!(merge["generationConfig"]["maxOutputTokens"], 8192);
    }

    #[test]
    fn youtube_summary_openai_request_uses_family_sampling_without_a_response_format() {
        let request = youtube_summary_openai_request(
            "gpt-5-mini",
            "sys",
            "payload",
            YouTubeStage::Summary,
            false,
        );
        let value = serde_json::to_value(&request).expect("json");

        assert_eq!(value["model"], "gpt-5-mini");
        assert_eq!(value["messages"][0]["content"], "sys");
        assert_eq!(value["messages"][1]["content"], "payload");
        assert_eq!(value["max_tokens"], 4096);
        assert_eq!(value["temperature"], 0.3);
        assert!(value.get("top_p").is_none());
        assert!(value.get("response_format").is_none(), "{value}");
        assert!(value.get("reasoning").is_none(), "{value}");

        let qwen = youtube_summary_openai_request(
            "qwen3.6-27b",
            "sys",
            "payload",
            YouTubeStage::Merge,
            false,
        );
        let qwen = serde_json::to_value(&qwen).expect("json");
        assert_eq!(qwen["max_tokens"], 8192);
        assert_eq!(qwen["temperature"], 0.7);
        assert_eq!(qwen["top_p"], 0.8);
        assert_eq!(qwen["top_k"], 20);
    }

    #[test]
    fn youtube_summary_openai_request_ends_the_system_prompt_in_a_cache_breakpoint_when_allowed() {
        let cached = serde_json::to_value(youtube_summary_openai_request(
            "gpt-5-mini",
            "sys",
            "payload",
            YouTubeStage::Summary,
            true,
        ))
        .expect("json");
        assert_eq!(
            cached["messages"][0]["content"],
            json!([{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral"}}])
        );
        assert_eq!(cached["messages"][1]["content"], "payload");

        let plain = serde_json::to_value(youtube_summary_openai_request(
            "gpt-5-mini",
            "sys",
            "payload",
            YouTubeStage::Summary,
            false,
        ))
        .expect("json");
        assert_eq!(plain["messages"][0]["content"], "sys");
    }

    fn caption(start: f64, text: &str) -> TranscriptLine {
        TranscriptLine {
            text: text.to_owned(),
            start,
        }
    }

    fn sample_lines() -> Vec<TranscriptLine> {
        vec![
            caption(5.0, "всем привет, сегодня"),
            caption(7.5, "разбираем сборку ПК."),
            caption(754.2, "теперь про блок питания"),
            caption(757.0, "и его мощность!"),
            caption(3725.0, "итоги"),
        ]
    }

    fn sample_segments() -> Vec<TranscriptSegment> {
        transcript_segments(&sample_lines())
    }

    #[test]
    fn caption_fragments_merge_into_numbered_sentences() {
        let segments = sample_segments();
        let lines: Vec<String> = segments.iter().map(segment_line).collect();
        assert_eq!(
            lines,
            vec![
                "[s1 00:00:05] всем привет, сегодня разбираем сборку ПК.",
                "[s2 00:12:34] теперь про блок питания и его мощность!",
                "[s3 01:02:05] итоги",
            ]
        );
        let payload = summary_payload(&segments, None);
        assert!(payload.starts_with("<transcript>\n[s1 00:00:05]"));
        assert!(payload.ends_with(SUMMARY_TASK_LINE));
    }

    #[test]
    fn summary_timestamps_come_from_segment_ids() {
        let summary = decode_summary_json(
            r#"```json
{"overview":"Сборка ПК.","sections":[{"segment_id":"s2","title":"Блок питания","points":["Выбор мощности"]},{"segment_id":"s1","title":"Вступление","points":[]}],"conclusion":"Готово."}
```"#,
        )
        .expect("decode");
        let html = render_summary_html(&summary, &sample_segments(), MAX_SUMMARY_SECTIONS);
        assert_eq!(
            html,
            "Сборка ПК.\n\n[00:00:05] <b>Вступление</b>\n\n[00:12:34] <b>Блок питания</b>\n• Выбор мощности\n\n<i>Готово.</i>"
        );
    }

    #[test]
    fn unknown_segment_id_is_dropped() {
        let summary = SummaryJson {
            sections: vec![
                SummarySection {
                    segment_id: "s99".to_owned(),
                    title: "Выдумка".to_owned(),
                    points: vec!["нет такого места".to_owned()],
                },
                SummarySection {
                    segment_id: "s3".to_owned(),
                    title: "Итоги".to_owned(),
                    points: Vec::new(),
                },
            ],
            ..SummaryJson::default()
        };
        let html = render_summary_html(&summary, &sample_segments(), MAX_SUMMARY_SECTIONS);
        assert_eq!(html, "[01:02:05] <b>Итоги</b>");
    }

    #[test]
    fn rendered_html_uses_only_allowed_tags() {
        let summary = SummaryJson {
            overview: "Сравнение <script> & «кавычки»".to_owned(),
            sections: vec![SummarySection {
                segment_id: "s1".to_owned(),
                title: "Цена < 100 & > 50".to_owned(),
                points: vec!["<b>жирно</b>".to_owned()],
            }],
            conclusion: "a & b".to_owned(),
        };
        let html = render_summary_html(&summary, &sample_segments(), MAX_SUMMARY_SECTIONS);
        assert!(
            html.contains("Сравнение &lt;script&gt; &amp; «кавычки»"),
            "{html}"
        );
        assert!(
            html.contains("<b>Цена &lt; 100 &amp; &gt; 50</b>"),
            "{html}"
        );
        assert!(html.contains("• &lt;b&gt;жирно&lt;/b&gt;"), "{html}");
        let tags: Vec<&str> = html
            .match_indices('<')
            .map(|(index, _)| {
                &html[index
                    ..html[index..]
                        .find('>')
                        .map_or(html.len(), |end| index + end + 1)]
            })
            .collect();
        assert!(
            tags.iter()
                .all(|tag| matches!(*tag, "<b>" | "</b>" | "<i>" | "</i>")),
            "{tags:?}"
        );
    }

    struct ScriptedModel {
        calls: std::sync::Mutex<Vec<(YouTubeStage, String)>>,
    }

    impl YouTubeSummaryModel for ScriptedModel {
        fn complete<'a>(&'a self, stage: YouTubeStage, payload: &'a str) -> YouTubeModelFuture<'a> {
            Box::pin(async move {
                let mut calls = self.calls.lock().expect("calls");
                calls.push((stage, payload.to_owned()));
                let first_id = payload
                    .split('[')
                    .nth(1)
                    .and_then(|rest| rest.split(' ').next())
                    .unwrap_or("s1")
                    .to_owned();
                Ok(json!({
                    "overview": format!("часть {}", calls.len()),
                    "sections": [{"segment_id": first_id, "title": "Раздел", "points": ["пункт"]}],
                    "conclusion": "итог"
                })
                .to_string())
            })
        }
    }

    #[tokio::test]
    async fn long_transcript_is_chunked_and_merged() {
        let lines: Vec<TranscriptLine> = (0..3000)
            .map(|index| {
                caption(
                    f64::from(index) * 3.6,
                    "длинная фраза о сборке компьютера и выборе деталей для него.",
                )
            })
            .collect();
        let segments = transcript_segments(&lines);
        assert!(transcript_parts(&segments).len() > 1);
        let model = ScriptedModel {
            calls: std::sync::Mutex::new(Vec::new()),
        };

        let TranscriptSummary {
            html,
            covered_until,
        } = summarize_segments(&model, &segments).await;
        assert_eq!(covered_until, None);

        let calls = model.calls.lock().expect("calls");
        let parts = calls
            .iter()
            .filter(|(stage, _)| *stage == YouTubeStage::Summary)
            .count();
        assert_eq!(parts, transcript_parts(&segments).len());
        assert_eq!(
            calls.last().map(|(stage, _)| *stage),
            Some(YouTubeStage::Merge)
        );
        assert!(
            calls
                .last()
                .expect("merge")
                .1
                .contains("<part index=\"1\">")
        );
        assert!(html.starts_with("часть"), "{html}");
        assert!(html.contains("<b>Раздел</b>"), "{html}");
    }

    /// Answers the first `parts` parts and never finishes the rest, the merge included.
    struct SlowModel {
        parts: usize,
        asked: std::sync::atomic::AtomicUsize,
    }

    impl YouTubeSummaryModel for SlowModel {
        fn complete<'a>(&'a self, stage: YouTubeStage, payload: &'a str) -> YouTubeModelFuture<'a> {
            Box::pin(async move {
                let index = self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if stage == YouTubeStage::Merge || index >= self.parts {
                    std::future::pending::<()>().await;
                }
                let first_id = payload
                    .split('[')
                    .nth(1)
                    .and_then(|rest| rest.split(' ').next())
                    .expect("segment id");
                Ok(json!({
                    "overview": format!("часть {}.", index + 1),
                    "sections": [{"segment_id": first_id, "title": "Раздел", "points": []}],
                })
                .to_string())
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn finished_parts_survive_when_time_runs_out() {
        let lines: Vec<TranscriptLine> = (0..3000)
            .map(|index| {
                caption(
                    f64::from(index) * 3.6,
                    "длинная фраза о сборке компьютера и выборе деталей для него.",
                )
            })
            .collect();
        let segments = transcript_segments(&lines);
        let parts = transcript_parts(&segments);
        let model = SlowModel {
            parts: 2,
            asked: std::sync::atomic::AtomicUsize::new(0),
        };

        let summary = summarize_segments(&model, &segments).await;

        assert!(
            summary.html.starts_with("часть 1. часть 2."),
            "{}",
            summary.html
        );
        assert_eq!(summary.html.matches("<b>Раздел</b>").count(), 2);
        assert_eq!(summary.covered_until, Some(parts[2][0].start));
    }

    struct BrokenModel;

    impl YouTubeSummaryModel for BrokenModel {
        fn complete<'a>(&'a self, _: YouTubeStage, _: &'a str) -> YouTubeModelFuture<'a> {
            Box::pin(async { Ok("not json".to_owned()) })
        }
    }

    #[tokio::test]
    async fn a_failed_summary_keeps_the_details_and_the_transcript() {
        let video = YouTubeVideo {
            title: "Сборка ПК".to_owned(),
            transcript: Some(crate::youtube_farm::YouTubeTranscript {
                lines: sample_lines(),
                ..Default::default()
            }),
            ..YouTubeVideo::default()
        };

        let result = summary_result(&BrokenModel, video).await;

        assert_eq!(result.video.title, "Сборка ПК");
        assert!(result.summary.is_empty());
        assert!(
            result
                .transcript
                .starts_with("[00:00:05] всем привет, сегодня разбираем сборку ПК.\n[00:12:34]"),
            "{}",
            result.transcript
        );
        assert!(!result.transcript_cut);
    }

    #[test]
    fn gemini_url_uses_pinned_flash_lite_model() {
        assert_eq!(
            gemini_generate_url(GEMINI_API_BASE_URL, MODEL_GEMINI_FLASH_LITE).expect("url"),
            format!(
                "{GEMINI_API_BASE_URL}/models/{}:generateContent",
                openplotva_llm::gemini::MODEL_GEMINI_FLASH_LITE_PINNED
            )
        );
    }

    #[test]
    fn youtube_trace_artifact_reads_openai_usage_and_http_errors() {
        let trace = YouTubeCallTrace::begin(
            YouTubeTraceTags {
                provider: "openrouter",
                source: "youtube_routed",
                request_kind: "openai.chat.completions",
            },
            "summary-model",
            &youtube_summary_openai_request(
                "summary-model",
                "system",
                "0.5: hello",
                YouTubeStage::Summary,
                false,
            ),
        );
        let artifact = youtube_trace_artifact(
            trace.artifact,
            Some(br#"{"usage":{"prompt_tokens":120,"completion_tokens":30,"total_tokens":150,"prompt_tokens_details":{"cached_tokens":64}}}"#),
            Some("HTTP 429".to_owned()),
        );

        assert_eq!(artifact.flow, "youtube_summary");
        assert_eq!(artifact.source, "youtube_routed");
        assert_eq!(artifact.model, "summary-model");
        assert_eq!(artifact.error, "HTTP 429");
        assert!(artifact.prompt_chars > 0);
        assert_eq!(
            artifact.inference_params,
            Some(json!({"max_tokens": 4096, "temperature": 0.3}))
        );
        let usage = artifact.usage.unwrap_or_default();
        assert_eq!(usage.input_tokens, 120);
        assert_eq!(usage.output_tokens, 30);
        assert_eq!(usage.cached_tokens, 64);
    }

    #[test]
    fn youtube_trace_artifact_reads_gemini_usage_metadata() {
        let trace = YouTubeCallTrace::begin(
            YouTubeTraceTags {
                provider: "genkit",
                source: "youtube_gemini",
                request_kind: "gemini.generateContent",
            },
            "gemini-model",
            &youtube_summary_gemini_request("system", "0.5: hello", YouTubeStage::Summary),
        );
        let artifact = youtube_trace_artifact(
            trace.artifact,
            Some(br#"{"usageMetadata":{"promptTokenCount":90,"candidatesTokenCount":10,"totalTokenCount":100,"thoughtsTokenCount":5}}"#),
            None,
        );

        assert!(artifact.error.is_empty());
        assert_eq!(artifact.request_kind, "gemini.generateContent");
        let usage = artifact.usage.unwrap_or_default();
        assert_eq!(usage.input_tokens, 90);
        assert_eq!(usage.output_tokens, 10);
        assert_eq!(usage.thoughts_tokens, 5);
    }

    #[test]
    fn decodes_openai_compatible_text_response() {
        let text = decode_openai_text(
            br#"{"choices":[{"message":{"content":"<b>summary</b>"},"finish_reason":"stop"}]}"#,
        )
        .expect("text");

        assert_eq!(text, "<b>summary</b>");
    }

    #[test]
    fn decodes_gemini_text_response() {
        let text = decode_gemini_text(
            br#"{"candidates":[{"content":{"parts":[{"text":"<b>summary</b>"}]},"finishReason":"STOP"}]}"#,
        )
        .expect("text");

        assert_eq!(text, "<b>summary</b>");
    }

    fn farm_attempt() -> RoutedAttempt {
        RoutedAttempt {
            protocol: Some(openplotva_llm::provider_schema::Protocol::OpenAiCompat),
            provider_id: 17,
            model_id: 502,
            provider_name: "farm-qwen".to_owned(),
            model_name: "qwen3.8-27b".to_owned(),
            provider_runtime_hint: Some("ninfer".to_owned()),
            provider_endpoint: None,
            discovery_service_name: Some("llm-qwen".to_owned()),
            discovery_endpoint_name: Some("chat_completions".to_owned()),
            provider_api_key_ref: None,
            provider_api_key_encrypted: None,
            model_base_url: None,
            embedding_dim: None,
            provider_config: json!({ "supports_message_name": false }),
            model_config: json!({}),
            overrides: openplotva_llm::router::InferenceOverrides::default(),
            variant: None,
        }
    }

    #[test]
    fn farm_route_uses_its_discovery_service_and_the_summary_workload() {
        let config = AppConfig::from_raw(openplotva_config::RawConfig::default()).expect("config");
        let attempt = farm_attempt();
        assert!(routed_attempt_uses_discovery(&attempt));

        let client = youtube_farm_client_config(&config, &attempt).expect("config");

        assert_eq!(client.base_url, config.llm.discovery.base_url);
        assert_eq!(client.service_name, "llm-qwen");
        assert_eq!(client.endpoint_name, "chat_completions");
        assert_eq!(client.runtime_hint, "ninfer");
        assert!(!client.supports_message_name);
        assert!(client.supports_cache_control);
        assert_eq!(client.workload, AIFARM_WORKLOAD_SUMMARY);
        assert_eq!(client.default_model, "qwen3.8-27b");

        let with_endpoint = RoutedAttempt {
            provider_endpoint: Some(" https://discovery.example.test ".to_owned()),
            ..farm_attempt()
        };
        assert_eq!(
            youtube_farm_client_config(&config, &with_endpoint)
                .expect("config")
                .base_url,
            "https://discovery.example.test"
        );

        let without_cache_control = RoutedAttempt {
            provider_config: json!({ "supports_cache_control": false }),
            ..farm_attempt()
        };
        assert!(
            !youtube_farm_client_config(&config, &without_cache_control)
                .expect("config")
                .supports_cache_control
        );
    }

    #[test]
    fn farm_request_keeps_thinking_off_unless_the_route_asks() {
        let request =
            youtube_summary_farm_request(&farm_attempt(), "sys", "payload", YouTubeStage::Merge);

        assert_eq!(request.model, "qwen3.8-27b");
        assert_eq!(request.max_tokens, 8192);
        assert_eq!(request.temperature, Some(0.7));
        assert_eq!(request.top_p, Some(0.8));
        assert_eq!(request.top_k, Some(20.0));
        assert_eq!(
            request.chat_template_kwargs,
            Some(json!({ "enable_thinking": false }))
        );
        assert_eq!(
            request.trace.as_ref().map(|trace| trace.tags.flow.as_str()),
            Some("youtube_summary")
        );

        let thinking = RoutedAttempt {
            overrides: openplotva_llm::router::InferenceOverrides {
                extra: json!({ "enable_thinking": true }),
                ..openplotva_llm::router::InferenceOverrides::default()
            },
            ..farm_attempt()
        };
        let request =
            youtube_summary_farm_request(&thinking, "sys", "payload", YouTubeStage::Summary);
        assert_eq!(request.max_tokens, 4096);
        assert_eq!(
            request.chat_template_kwargs,
            Some(json!({ "enable_thinking": true }))
        );
    }

    #[derive(Default)]
    struct FarmTransportState {
        requests: Vec<openplotva_llm::aifarm::AifarmHttpRequest>,
        bodies: std::collections::VecDeque<Vec<u8>>,
    }

    #[derive(Clone, Default)]
    struct FarmTransportStub {
        state: Arc<std::sync::Mutex<FarmTransportState>>,
    }

    impl FarmTransportStub {
        fn new(bodies: Vec<Vec<u8>>) -> Self {
            Self {
                state: Arc::new(std::sync::Mutex::new(FarmTransportState {
                    requests: Vec::new(),
                    bodies: bodies.into(),
                })),
            }
        }

        fn requests(&self) -> Vec<openplotva_llm::aifarm::AifarmHttpRequest> {
            self.state.lock().expect("transport state").requests.clone()
        }
    }

    impl AifarmHttpTransport for FarmTransportStub {
        fn send<'a>(
            &'a self,
            request: openplotva_llm::aifarm::AifarmHttpRequest,
        ) -> openplotva_llm::aifarm::AifarmHttpFuture<'a> {
            Box::pin(async move {
                let mut state = self.state.lock().expect("transport state");
                state.requests.push(request);
                let body = state.bodies.pop_front().unwrap_or_default();
                Ok(openplotva_llm::aifarm::AifarmHttpResponse {
                    status_code: 200,
                    body,
                    ..openplotva_llm::aifarm::AifarmHttpResponse::default()
                })
            })
        }
    }

    #[tokio::test]
    async fn farm_stage_is_submitted_as_a_discovery_job() {
        use base64::Engine as _;
        let base64 = base64::engine::general_purpose::STANDARD;
        let answer = base64.encode(
            json!({
                "choices": [{
                    "message": {"role": "assistant", "content": "{\"summary\":\"ok\"}"},
                    "finish_reason": "stop"
                }]
            })
            .to_string(),
        );
        let transport = FarmTransportStub::new(vec![
            br#"{"job_id":"yt-job","state":"JOB_STATE_QUEUED"}"#.to_vec(),
            format!(
                r#"{{"job":{{"job_id":"yt-job","state":"JOB_STATE_SUCCEEDED","result":{{"response":{{"status_code":200,"body":"{answer}","content_type":"application/json"}}}}}}}}"#
            )
            .into_bytes(),
        ]);
        let probe = transport.clone();
        let config = AppConfig::from_raw(openplotva_config::RawConfig::default()).expect("config");
        let attempt = farm_attempt();
        let client = AifarmHttpClient::with_transport(
            AifarmClientConfig {
                base_url: "https://discovery.example.test".to_owned(),
                poll_interval: Duration::from_millis(1),
                ..youtube_farm_client_config(&config, &attempt).expect("config")
            },
            transport,
        );

        let text = complete_youtube_stage_through_discovery(
            &client,
            &attempt,
            YouTubeStage::Summary,
            "0.5: hello",
        )
        .await
        .expect("summary");

        assert_eq!(text, "{\"summary\":\"ok\"}");
        let requests = probe.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].url,
            "https://discovery.example.test/v1/jobs/sync"
        );
        let job: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("job json");
        assert_eq!(job["invocation"]["service_name"], "llm-qwen");
        assert_eq!(job["invocation"]["headers"]["X-AIFarm-Workload"], "summary");
        let sent = base64
            .decode(job["invocation"]["body"].as_str().expect("body"))
            .expect("base64 body");
        let sent: serde_json::Value = serde_json::from_slice(&sent).expect("request json");
        assert_eq!(sent["model"], "qwen3.8-27b");
        assert_eq!(sent["enable_thinking"], false);
        assert!(sent.get("chat_template_kwargs").is_none(), "{sent}");
    }

    #[tokio::test]
    async fn explicit_genkit_route_uses_gemini_with_selected_credentials_and_endpoint() {
        use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
        type Seen = Arc<std::sync::Mutex<Vec<(HeaderMap, serde_json::Value)>>>;
        let seen: Seen = Arc::default();
        let app = Router::new().route("/custom-gemini/models/gemini-fixture:generateContent", post(
            |State(seen): State<Seen>, headers: HeaderMap, Json(body): Json<serde_json::Value>| async move {
                seen.lock().expect("seen").push((headers, body));
                Json(json!({"candidates":[{"content":{"parts":[{"text":"{\"summary\":\"ok\"}"}]}}]}))
            }
        )).with_state(Arc::clone(&seen));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        let config = AppConfig::from_raw(Default::default()).expect("config");
        let mut attempt = farm_attempt();
        attempt.protocol = Some(openplotva_llm::provider_schema::Protocol::Genkit);
        attempt.provider_name = "renamed-gemini-provider".into();
        attempt.model_name = "googleai/gemini-fixture".into();
        attempt.provider_endpoint = Some(format!("http://{address}/custom-gemini"));
        attempt.provider_api_key_ref = Some("PATH".into());
        assert!(!routed_attempt_uses_discovery(&attempt));
        let result = generate_youtube_summary_with_attempt(
            &config,
            attempt,
            YouTubeStage::Summary,
            "0.5: hello",
        )
        .await;
        server.abort();
        assert_eq!(result.expect("Gemini summary"), "{\"summary\":\"ok\"}");
        let seen = seen.lock().expect("seen");
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0]
                .0
                .get("x-goog-api-key")
                .expect("key")
                .to_str()
                .expect("key text"),
            std::env::var("PATH").expect("PATH")
        );
        assert_eq!(seen[0].1["contents"][0]["parts"][0]["text"], "0.5: hello");
    }

    #[test]
    fn discovery_selection_uses_model_overrides_and_ignores_blank_names() {
        let mut attempt = farm_attempt();
        attempt.discovery_service_name = None;
        attempt.discovery_endpoint_name = None;
        attempt.model_config = json!({"service_name":"from-model"});
        assert!(routed_attempt_uses_discovery(&attempt));
        attempt.model_config = json!({"service_name":"  ", "endpoint_name":""});
        assert!(!routed_attempt_uses_discovery(&attempt));
    }

    #[tokio::test]
    async fn openrouter_route_sends_the_model_id_as_stored() {
        use axum::{Json, Router, extract::State, routing::post};

        let seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Arc::default();
        let app = Router::new()
            .route(
                "/api/v1/chat/completions",
                post(
                    |State(seen): State<Arc<std::sync::Mutex<Vec<serde_json::Value>>>>,
                     Json(body): Json<serde_json::Value>| async move {
                        seen.lock().expect("seen").push(body);
                        Json(json!({
                            "choices": [{
                                "message": {"role": "assistant", "content": "{\"summary\":\"ok\"}"},
                                "finish_reason": "stop"
                            }]
                        }))
                    },
                ),
            )
            .with_state(Arc::clone(&seen));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        let config = AppConfig::from_raw(openplotva_config::RawConfig {
            openrouter_key: Some("openrouter-key".to_owned()),
            ..openplotva_config::RawConfig::default()
        })
        .expect("config");
        let attempt = RoutedAttempt {
            provider_name: "openrouter".to_owned(),
            model_name: "~openai/gpt-luna-latest".to_owned(),
            provider_runtime_hint: None,
            provider_endpoint: Some(format!("http://{address}/api/v1/chat/completions")),
            discovery_service_name: None,
            discovery_endpoint_name: None,
            provider_config: json!({}),
            overrides: openplotva_llm::router::InferenceOverrides {
                extra: json!({ "reasoning": { "effort": "none" } }),
                ..openplotva_llm::router::InferenceOverrides::default()
            },
            ..farm_attempt()
        };

        let text = generate_youtube_summary_with_attempt(
            &config,
            attempt,
            YouTubeStage::Summary,
            "0.5: hello",
        )
        .await
        .expect("summary");

        server.abort();
        assert_eq!(text, "{\"summary\":\"ok\"}");
        let seen = seen.lock().expect("seen");
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["model"], "~openai/gpt-luna-latest");
        assert_eq!(seen[0]["reasoning"], json!({ "effort": "none" }));
    }
}
