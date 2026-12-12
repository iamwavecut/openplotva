//! App-level music generation task execution.

use openplotva_storage::database as sqlx;
use std::{
    collections::BTreeMap, fmt, future::Future, pin::Pin, sync::Arc, time::Duration as StdDuration,
};

use openplotva_config::AppConfig;
use openplotva_llm::{
    aifarm::{AifarmHttpTransport, AifarmStructuredJsonGenerator, StatusUpdate},
    gemini::GeminiMediaPromptOptimizer,
    retry::{FailureReason, retryable_reason_from_message},
};
use openplotva_media::acestep::{
    AceStepApiMode, AceStepClient, AceStepConfig, AceStepError, CompletionRequest,
    ReleaseTaskRequest, SongPromptRequest, SongPromptResult, build_song_file_name,
    build_song_release_prompt, detect_song_language, song_file_extension, song_file_title,
    song_max_audio_seconds,
};
use openplotva_server::ACTION_SEND_AUDIO;
use openplotva_storage::{
    NewGeneratedSong, PostgresGeneratedSongStore, PostgresVirtualMessageStore, TelegramFileRecord,
};
use openplotva_taskman::{
    DEFAULT_LLM_JOB_MAX_ATTEMPTS, InMemoryTaskQueue, JobType, LLM_JOB_RETRY_EXHAUSTED_STAGE,
    LLM_JOB_RETRY_STAGE, MUSIC_VIP_QUEUE_NAME, MusicGenJobParams, TaskQueueError,
    TaskQueueJobEvent, TaskQueueWorkItem, music_gen_job_params_from_stateless_job,
};
use openplotva_telegram::{ensure_telegram_safe_text, escape_telegram_html_text};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::media;
use crate::permissions::{ChatPermissionPolicy, ChatPermissionStore};
use crate::routed_attempts::{
    RoutedAttempt, RoutedAttemptRunError, RoutedAttemptWalker, RoutedRequestContext,
};
use crate::telegram_activity::{
    TelegramActivityAction, TelegramActivityPulse, TelegramActivitySnapshot,
};

pub const MUSIC_JOB_POLL_INTERVAL: StdDuration = StdDuration::from_secs(1);
pub const MUSIC_JOB_WORKER_QUEUES: [&str; 1] = [MUSIC_VIP_QUEUE_NAME];
pub const MUSIC_WORKFLOW_KEY: &str = "music";
/// Key of the song block inside `MusicGenJobParams::meta`.
pub const SONG_JOB_META_KEY: &str = "song";
pub const MUSIC_GENERATION_TIMEOUT: StdDuration = StdDuration::from_secs(360);
pub const SUPPORT_ME_URL: &str = "https://t.me/PlotvoBot?start=donate";
pub const VIP_URL: &str = "https://t.me/PlotvoBot?start=vip";

const MUSIC_WORKER_ID: &str = "music-vip-worker";
const DEFAULT_SONG_STYLE: &str = "indie pop, clear vocal, acoustic guitar, emotional, 96 BPM";
const REFERENCE_AUDIO_FILE_NAME: &str = "reference_audio.mp3";
const SUPPORT_PHRASES: [&str; 15] = [
    "автору на вдохновение ✨",
    "Плотва в долгу ❤️",
    "за каждый мем 🐸",
    "на улучшения бота 🔧",
    "спасибо от всей стаи 🐟",
    "донат = волшебство ✨",
    "помоги расти 📈",
    "на новые эксперименты 🧪",
    "автору на счастье 😊",
    "Плотва любит донаты 💙",
    "за креатив без границ 🌈",
    "на развитие магии 🪄",
    "спасибо, ты лучший 🏆",
    "поддержи Плотвин дом 🏠",
    "поддержать ❤️",
];

/// Boxed future returned by music generation providers.
pub type MusicGenerationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<GeneratedSongAudio, MusicGenerationError>> + Send + 'a>>;
/// Boxed future returned by a music provider warm-up.
pub type MusicPrewarmFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
/// Boxed future returned by song material providers.
pub type SongMaterialFuture<'a> =
    Pin<Box<dyn Future<Output = Result<SongMaterial, MusicGenerationError>> + Send + 'a>>;
/// Boxed future returned by song prompt providers.
pub type SongPromptFuture<'a> =
    Pin<Box<dyn Future<Output = Result<SongPromptResult, MusicGenerationError>> + Send + 'a>>;
/// Boxed future returned by user language stores.
pub type SongLanguageHintFuture<'a> = Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>>;
/// Boxed future returned by music job effects.
pub type MusicJobEffectFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// Boxed future returned by song context providers.
pub type SongContextFuture<'a> = Pin<Box<dyn Future<Output = String> + Send + 'a>>;

/// Song material consumed by the music model.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SongMaterial {
    /// Optional generated title.
    pub title: String,
    /// Section-marked lyrics; empty for instrumentals.
    pub lyrics: String,
    /// Empty section markers sent in place of lyrics for instrumentals.
    pub skeleton: String,
    /// Compiled tag list sent to the music model.
    pub style: String,
    /// Compact style line shown to users.
    pub raw_style: String,
    /// Vocal language.
    pub vocal_language: String,
    /// Director vocal kind; `instrumental` when there are no lyrics.
    pub vocals: String,
    /// Target length in seconds; 0 applies the default cap.
    pub duration_seconds: u32,
    /// Director brief kept for tracing; `Null` when unavailable.
    pub brief: Value,
}

impl SongMaterial {
    #[must_use]
    pub fn is_instrumental(&self) -> bool {
        self.lyrics.trim().is_empty()
    }

    #[must_use]
    pub fn max_audio_seconds(&self) -> u32 {
        song_max_audio_seconds(self.duration_seconds, self.is_instrumental())
    }
}

impl From<SongPromptResult> for SongMaterial {
    fn from(value: SongPromptResult) -> Self {
        Self {
            title: value.title,
            lyrics: value.lyrics,
            skeleton: value.skeleton,
            style: value.style,
            raw_style: value.raw_style,
            vocal_language: value.vocal_language,
            vocals: value.vocals,
            duration_seconds: value.duration_seconds,
            brief: value.brief,
        }
    }
}

/// Song-specific job metadata carried next to the dialog message meta under
/// [`SONG_JOB_META_KEY`]: the listener's request as written, which the topic
/// extraction may have shortened.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct SongJobMeta {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub request_text: String,
}

impl SongJobMeta {
    #[must_use]
    pub fn from_params(params: &MusicGenJobParams) -> Self {
        params
            .meta
            .get(SONG_JOB_META_KEY)
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_default()
    }

    /// Write this block into a job meta object (replacing any previous song block).
    pub fn attach(&self, meta: &mut Value) {
        if !meta.is_object() {
            *meta = json!({});
        }
        if let Some(map) = meta.as_object_mut() {
            map.insert(
                SONG_JOB_META_KEY.to_owned(),
                serde_json::to_value(self).unwrap_or(Value::Null),
            );
        }
    }
}

/// Reference audio downloaded from Telegram.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MusicReferenceAudio {
    /// File bytes.
    pub data: Vec<u8>,
    /// Multipart filename.
    pub file_name: String,
}

/// Provider-neutral generation request.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MusicGenerationRequest {
    /// Song topic.
    pub topic: String,
    /// Song material.
    pub material: SongMaterial,
    /// Optional reference audio.
    pub reference_audio: Option<MusicReferenceAudio>,
}

/// Generated audio.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GeneratedSongAudio {
    /// Audio bytes.
    pub data: Vec<u8>,
    /// Provider filename.
    pub file_name: String,
    /// Sampling seed reported by the provider, when known.
    pub seed: Option<i64>,
    /// Audio length reported by the provider, in seconds.
    pub duration_seconds: Option<f64>,
    /// Model that rendered the audio, as the provider reports it; empty when unknown.
    pub model: String,
}

/// Material and audio for one variant, before transport preparation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GeneratedSongSendPlan {
    pub song: NewGeneratedSong,
    pub material: SongMaterial,
    pub generated: GeneratedSongAudio,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("{message}")]
pub struct MusicJobError {
    pub message: String,
    pub retry_reason: Option<FailureReason>,
}

impl From<String> for MusicJobError {
    fn from(message: String) -> Self {
        Self {
            retry_reason: retryable_reason_from_message(&message),
            message,
        }
    }
}

impl MusicJobError {
    fn storage(error: openplotva_storage::StorageError) -> Self {
        let retry_reason = match &error {
            openplotva_storage::StorageError::Postgres {
                source: sqlx::Error::PoolTimedOut | sqlx::Error::Io(_) | sqlx::Error::PoolClosed,
            } => Some(FailureReason::ProviderUnavailable),
            _ => None,
        };
        Self {
            message: error.to_string(),
            retry_reason,
        }
    }
}

/// Errors from generation-side work.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MusicGenerationError {
    /// Music topic is empty.
    EmptyTopic,
    /// Material provider failed.
    Material(String),
    /// ACE-Step/provider failed.
    Provider(String),
}

impl MusicGenerationError {
    fn message(&self) -> String {
        match self {
            Self::EmptyTopic => "music topic is empty".to_owned(),
            Self::Material(message) | Self::Provider(message) => message.clone(),
        }
    }
}

impl fmt::Display for MusicGenerationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for MusicGenerationError {}

impl From<AceStepError> for MusicGenerationError {
    fn from(error: AceStepError) -> Self {
        Self::Provider(error.to_string())
    }
}

pub trait SongMaterialProvider {
    /// Build song material.
    fn build_song_material<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
        topic: &'a str,
    ) -> SongMaterialFuture<'a>;
}

pub trait SongPromptGenerator {
    /// Build provider-backed song prompt material.
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a>;
}

impl<T> SongPromptGenerator for Arc<T>
where
    T: SongPromptGenerator + ?Sized + Send + Sync,
{
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a> {
        self.as_ref().build_song_prompt(request)
    }
}

impl<T> SongPromptGenerator for AifarmStructuredJsonGenerator<T>
where
    T: AifarmHttpTransport + Send + Sync,
{
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a> {
        Box::pin(async move {
            let mut ignore_status = |_status: StatusUpdate| {};
            AifarmStructuredJsonGenerator::optimize_song_prompt(self, request, &mut ignore_status)
                .await
                .map_err(|err| {
                    MusicGenerationError::Material(format!("song reprompt failed: {err}"))
                })
        })
    }
}

impl<T> SongPromptGenerator for GeminiMediaPromptOptimizer<T>
where
    T: AifarmHttpTransport + Send + Sync,
{
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a> {
        Box::pin(async move {
            GeminiMediaPromptOptimizer::optimize_song_prompt(self, request)
                .await
                .map_err(|err| MusicGenerationError::Material(err.to_string()))
        })
    }
}

#[derive(Clone, Debug)]
pub struct FallbackSongPromptGenerator<Primary, Fallback> {
    primary: Primary,
    fallback: Fallback,
    primary_label: &'static str,
    fallback_label: &'static str,
}

impl<Primary, Fallback> FallbackSongPromptGenerator<Primary, Fallback> {
    pub const fn new(
        primary: Primary,
        fallback: Fallback,
        primary_label: &'static str,
        fallback_label: &'static str,
    ) -> Self {
        Self {
            primary,
            fallback,
            primary_label,
            fallback_label,
        }
    }

    pub const fn go_aifarm_gemini(primary: Primary, fallback: Fallback) -> Self {
        Self::new(
            primary,
            fallback,
            "aifarm song reprompt",
            "gemini song reprompt",
        )
    }
}

impl<Primary, Fallback> SongPromptGenerator for FallbackSongPromptGenerator<Primary, Fallback>
where
    Primary: SongPromptGenerator + Sync,
    Fallback: SongPromptGenerator + Sync,
{
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a> {
        Box::pin(async move {
            match self.primary.build_song_prompt(request.clone()).await {
                Ok(result) => Ok(result),
                Err(primary_error) => match self.fallback.build_song_prompt(request).await {
                    Ok(result) => Ok(result),
                    Err(fallback_error) => Err(MusicGenerationError::Material(format!(
                        "{} failed: {}; {} failed: {}",
                        self.primary_label,
                        song_prompt_error_leaf(&primary_error),
                        self.fallback_label,
                        song_prompt_error_leaf(&fallback_error)
                    ))),
                },
            }
        })
    }
}

#[derive(Clone)]
pub struct RoutedSongPromptGenerator {
    walker: RoutedAttemptWalker,
    config: AppConfig,
    prompt_store: Arc<openplotva_prompts::PromptStore>,
}

impl RoutedSongPromptGenerator {
    #[must_use]
    pub fn new(
        walker: RoutedAttemptWalker,
        config: &AppConfig,
        prompt_store: Arc<openplotva_prompts::PromptStore>,
    ) -> Self {
        Self {
            walker,
            config: config.clone(),
            prompt_store,
        }
    }
}

impl SongPromptGenerator for RoutedSongPromptGenerator {
    fn build_song_prompt<'a>(&'a self, request: SongPromptRequest) -> SongPromptFuture<'a> {
        Box::pin(async move {
            let config = self.config.clone();
            let prompt_store = Arc::clone(&self.prompt_store);
            let result = self
                .walker
                .run(
                    RoutedRequestContext {
                        workflow_key: "media_prompt_optimizer".to_owned(),
                        queue_name: Some(MUSIC_VIP_QUEUE_NAME.to_owned()),
                        user_id: (request.user_id != 0).then_some(request.user_id),
                        message_id: (request.message_id != 0).then_some(request.message_id),
                        ..RoutedRequestContext::default()
                    },
                    move |attempt| {
                        let config = config.clone();
                        let prompt_store = prompt_store.clone();
                        let request = request.clone();
                        async move {
                            build_song_prompt_with_attempt_and_prompt_store(
                                &config,
                                attempt,
                                request,
                                &prompt_store,
                            )
                            .await
                        }
                    },
                    song_prompt_retryable_reason,
                )
                .await;
            match result {
                Ok(result) => Ok(result),
                Err(RoutedAttemptRunError::Attempt(error)) => Err(error),
                Err(RoutedAttemptRunError::Routing(error)) => {
                    Err(MusicGenerationError::Material(error.to_string()))
                }
            }
        })
    }
}

async fn build_song_prompt_with_attempt_and_prompt_store(
    config: &AppConfig,
    attempt: RoutedAttempt,
    request: SongPromptRequest,
    prompt_store: &Arc<openplotva_prompts::PromptStore>,
) -> Result<SongPromptResult, MusicGenerationError> {
    if attempt.protocol == Some(openplotva_llm::provider_schema::Protocol::Genkit) {
        let (api_key, base_url) =
            crate::provider_transport::gemini_endpoint_for_attempt(config, &attempt)
                .map_err(|error| MusicGenerationError::Material(error.to_string()))?;
        let gemini = openplotva_llm::gemini::GeminiMediaPromptOptimizer::new(
            openplotva_llm::gemini::GeminiMediaPromptOptimizerConfig {
                api_key,
                base_url,
                model: attempt.model_name.clone(),
                request_timeout: std::time::Duration::from_secs(
                    config.llm.dialog.request_timeout_seconds.max(1) as u64,
                ),
            },
        )
        .with_prompt_store(Arc::clone(prompt_store));
        return gemini.build_song_prompt(request).await;
    }

    let cfg = media::aifarm_structured_json_config_for_attempt(config, &attempt)
        .map_err(|error| MusicGenerationError::Material(error.to_string()))?;
    let generator =
        AifarmStructuredJsonGenerator::new(cfg).with_prompt_store(Arc::clone(prompt_store));
    generator.build_song_prompt(request).await
}

fn song_prompt_retryable_reason(error: &MusicGenerationError) -> Option<FailureReason> {
    match error {
        MusicGenerationError::EmptyTopic | MusicGenerationError::Provider(_) => None,
        MusicGenerationError::Material(message) => {
            // The model answered but produced unusable material - the
            // validator rejected it, or the output budget ran out mid-JSON
            // (observed live: Gemma reasoned at length and truncated the
            // lyrics at 1145 chars). Fall through to the next routed model
            // instead of dying terminally.
            if openplotva_media::acestep::is_invalid_song_material_message(message)
                || message.contains("song reprompt: decode response:")
                || openplotva_llm::retry::is_truncated_model_output_message(message)
            {
                return Some(FailureReason::ProviderProtocolError);
            }
            retryable_reason_from_message(message)
        }
    }
}

pub trait SongLanguageHintStore {
    /// Load a non-empty user language code.
    fn song_language_hint<'a>(&'a self, user_id: i64) -> SongLanguageHintFuture<'a>;
}

/// Best-effort context for the song director: chat history and listener memory.
pub trait SongContextProvider: Send + Sync {
    /// Return trimmed context text, or an empty string when nothing useful was found.
    fn song_context<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
        topic: &'a str,
    ) -> SongContextFuture<'a>;
}

impl SongLanguageHintStore for PostgresVirtualMessageStore {
    fn song_language_hint<'a>(&'a self, user_id: i64) -> SongLanguageHintFuture<'a> {
        Box::pin(async move {
            if user_id == 0 {
                return None;
            }
            match self.get_user_state(user_id).await {
                Ok(Some(user)) => user
                    .language_code
                    .as_deref()
                    .map(str::trim)
                    .filter(|language| !language.is_empty())
                    .map(str::to_owned),
                Ok(None) => None,
                Err(error) => {
                    tracing::debug!(
                        %error,
                        user_id,
                        "failed to load song language hint from user state"
                    );
                    None
                }
            }
        })
    }
}

/// No-op language store for tests and non-DB wiring.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSongLanguageHintStore;

impl SongLanguageHintStore for NoSongLanguageHintStore {
    fn song_language_hint<'a>(&'a self, _user_id: i64) -> SongLanguageHintFuture<'a> {
        Box::pin(async { None })
    }
}

#[derive(Clone)]
pub struct AifarmSongMaterialProvider<Generator, Store = NoSongLanguageHintStore> {
    generator: Generator,
    language_store: Store,
    context: Option<Arc<dyn SongContextProvider>>,
}

impl<Generator> AifarmSongMaterialProvider<Generator, NoSongLanguageHintStore> {
    /// Build without a user-language store.
    pub const fn without_language_store(generator: Generator) -> Self {
        Self {
            generator,
            language_store: NoSongLanguageHintStore,
            context: None,
        }
    }
}

impl<Generator, Store> AifarmSongMaterialProvider<Generator, Store> {
    /// Build with a user-language store.
    pub const fn new(generator: Generator, language_store: Store) -> Self {
        Self {
            generator,
            language_store,
            context: None,
        }
    }

    /// Feed chat/memory context into the director call.
    #[must_use]
    pub fn with_context_provider(mut self, context: Arc<dyn SongContextProvider>) -> Self {
        self.context = Some(context);
        self
    }
}

impl<Generator, Store> SongMaterialProvider for AifarmSongMaterialProvider<Generator, Store>
where
    Generator: SongPromptGenerator + Sync,
    Store: SongLanguageHintStore + Sync,
{
    fn build_song_material<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
        topic: &'a str,
    ) -> SongMaterialFuture<'a> {
        Box::pin(async move {
            let language_hint = self
                .language_store
                .song_language_hint(params.user_id)
                .await
                .unwrap_or_default();
            let song_meta = SongJobMeta::from_params(params);
            let context = match self.context.as_deref() {
                Some(provider) => provider.song_context(params, topic).await,
                None => String::new(),
            };
            let reprompt = self
                .generator
                .build_song_prompt(SongPromptRequest {
                    topic: topic.to_owned(),
                    request_text: song_meta.request_text,
                    user_full_name: params.user_full_name.clone(),
                    language_hint,
                    context,
                    user_id: params.user_id,
                    message_id: params.message_id,
                })
                .await?;
            Ok(song_material_from_reprompt(params, reprompt))
        })
    }
}

/// Optimized local materializer used until provider-backed song reprompt is wired.
#[derive(Clone, Copy, Debug, Default)]
pub struct HeuristicSongMaterialProvider;

impl SongMaterialProvider for HeuristicSongMaterialProvider {
    fn build_song_material<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
        topic: &'a str,
    ) -> SongMaterialFuture<'a> {
        Box::pin(async move { Ok(song_material_from_params_or_fallback(params, topic)) })
    }
}

/// Boundary for ACE-Step song audio generation.
pub trait MusicGenerator {
    /// Generate one song audio file.
    fn generate_song<'a>(&'a self, request: MusicGenerationRequest) -> MusicGenerationFuture<'a>;

    /// Best-effort: ask the provider to load its model while the song material is written.
    fn prewarm(&self) -> MusicPrewarmFuture<'_> {
        Box::pin(async {})
    }
}

/// Concrete ACE-Step music generator.
#[derive(Clone, Debug)]
pub struct AceStepMusicGenerator {
    client: AceStepClient,
    audio_format: String,
}

impl AceStepMusicGenerator {
    /// Build generator.
    #[must_use]
    pub fn new(client: AceStepClient, audio_format: impl Into<String>) -> Self {
        Self {
            client,
            audio_format: audio_format.into(),
        }
    }
}

/// The music service prepends language descriptors for known language codes;
/// instrumentals send a value outside that list so no language words reach the
/// style, since those words make the model sing.
const INSTRUMENTAL_VOCAL_LANGUAGE: &str = "instrumental";

/// Lyrics and language the music service gets: instrumentals send their section
/// skeleton (the default one when the material came without a director plan)
/// and a non-language value, songs their lyrics and language.
fn completion_voice(material: SongMaterial) -> (String, String) {
    if material.is_instrumental() {
        let skeleton = if material.skeleton.trim().is_empty() {
            openplotva_media::acestep::instrumental_skeleton(&[])
        } else {
            material.skeleton
        };
        (skeleton, INSTRUMENTAL_VOCAL_LANGUAGE.to_owned())
    } else {
        (material.lyrics, material.vocal_language)
    }
}

impl MusicGenerator for AceStepMusicGenerator {
    fn generate_song<'a>(&'a self, request: MusicGenerationRequest) -> MusicGenerationFuture<'a> {
        Box::pin(async move {
            let prompt = build_song_release_prompt(&request.material.style);
            if self.client.mode() == AceStepApiMode::Completion {
                let max_seconds = request.material.max_audio_seconds();
                let (lyrics, vocal_language) = completion_voice(request.material);
                let result = self
                    .client
                    .generate_completion(CompletionRequest {
                        prompt,
                        lyrics,
                        vocal_language,
                        audio_format: self.audio_format.clone(),
                        thinking: true,
                        max_seconds: Some(max_seconds),
                        ..CompletionRequest::default()
                    })
                    .await?;
                return Ok(GeneratedSongAudio {
                    data: result.audio_data,
                    file_name: result.file_name,
                    seed: result.seed,
                    duration_seconds: result.duration_seconds,
                    model: result.model,
                });
            }

            let reference = request.reference_audio.unwrap_or_default();
            let task_id = self
                .client
                .release_task(ReleaseTaskRequest {
                    prompt,
                    lyrics: request.material.lyrics,
                    vocal_language: request.material.vocal_language,
                    audio_format: self.audio_format.clone(),
                    reference_audio: reference.data,
                    reference_file_name: reference.file_name,
                    ..ReleaseTaskRequest::default()
                })
                .await?;
            let result = self.client.wait_result(&task_id).await?;
            let audio = self.client.download_audio(&result.first_file()).await?;
            Ok(GeneratedSongAudio {
                data: audio.data,
                file_name: audio.file_name,
                seed: None,
                duration_seconds: None,
                model: String::new(),
            })
        })
    }
}

#[derive(Clone)]
pub struct RoutedMusicGenerator {
    walker: RoutedAttemptWalker,
    base_config: AceStepConfig,
}

impl RoutedMusicGenerator {
    #[must_use]
    pub fn new(walker: RoutedAttemptWalker, base_config: AceStepConfig) -> Self {
        Self {
            walker,
            base_config: base_config.with_defaults(),
        }
    }
}

impl MusicGenerator for RoutedMusicGenerator {
    fn prewarm(&self) -> MusicPrewarmFuture<'_> {
        Box::pin(async move {
            let Some(endpoint) = self.walker.primary_endpoint(
                MUSIC_WORKFLOW_KEY,
                openplotva_llm::provider_schema::Protocol::AceStep,
            ) else {
                return;
            };
            let config = AceStepConfig {
                base_url: endpoint,
                ..self.base_config.clone()
            }
            .with_defaults();
            let warmed = match AceStepClient::new(config) {
                Ok(client) => client.warm_engine().await,
                Err(error) => Err(error),
            };
            if let Err(error) = warmed {
                tracing::debug!(
                    target: "openplotva::music",
                    error = %error,
                    "music engine warm-up was not accepted"
                );
            }
        })
    }

    fn generate_song<'a>(&'a self, request: MusicGenerationRequest) -> MusicGenerationFuture<'a> {
        Box::pin(async move {
            let request_for_attempts = request.clone();
            let base_config = self.base_config.clone();
            let result = self
                .walker
                .run(
                    RoutedRequestContext {
                        workflow_key: MUSIC_WORKFLOW_KEY.to_owned(),
                        queue_name: Some(MUSIC_VIP_QUEUE_NAME.to_owned()),
                        ..RoutedRequestContext::default()
                    },
                    move |attempt| {
                        let request = request_for_attempts.clone();
                        let base_config = base_config.clone();
                        async move {
                            generate_song_with_routed_attempt(attempt, request, base_config).await
                        }
                    },
                    music_retryable_reason,
                )
                .await;
            match result {
                Ok(result) => Ok(result),
                Err(RoutedAttemptRunError::Attempt(error)) => Err(error),
                Err(RoutedAttemptRunError::Routing(error)) => {
                    Err(MusicGenerationError::Provider(error.to_string()))
                }
            }
        })
    }
}

async fn generate_song_with_routed_attempt(
    attempt: RoutedAttempt,
    request: MusicGenerationRequest,
    base_config: AceStepConfig,
) -> Result<GeneratedSongAudio, MusicGenerationError> {
    let config = acestep_config_for_attempt(base_config, &attempt)?;
    let audio_format = config.audio_format.clone();
    let client = AceStepClient::new(config)?;
    AceStepMusicGenerator::new(client, audio_format)
        .generate_song(request)
        .await
}

fn acestep_config_for_attempt(
    mut config: AceStepConfig,
    attempt: &RoutedAttempt,
) -> Result<AceStepConfig, MusicGenerationError> {
    if attempt.protocol != Some(openplotva_llm::provider_schema::Protocol::AceStep) {
        return Err(MusicGenerationError::Provider(format!(
            "unsupported music protocol for provider {}",
            attempt.provider_name
        )));
    }
    if let Some(endpoint) = attempt.endpoint() {
        config.base_url = endpoint.to_owned();
    }
    if !attempt.model_name.trim().is_empty() {
        config.model = attempt.model_name.clone();
    }
    if let Some(mode) = attempt
        .model_config
        .get("api_mode")
        .or_else(|| attempt.provider_config.get("api_mode"))
        .and_then(serde_json::Value::as_str)
    {
        config.api_mode = AceStepApiMode::from_go(mode);
    }
    Ok(config.with_defaults())
}

fn music_retryable_reason(error: &MusicGenerationError) -> Option<FailureReason> {
    match error {
        MusicGenerationError::EmptyTopic | MusicGenerationError::Material(_) => None,
        MusicGenerationError::Provider(message) => retryable_reason_from_message(message),
    }
}

pub trait MusicJobEffects {
    /// Best-effort: mark the trigger message with the "generating" reaction.
    fn signal_song_progress<'a>(
        &'a self,
        _chat_id: i64,
        _trigger_message_id: i32,
    ) -> MusicJobEffectFuture<'a, ()>
    where
        Self: Sync,
    {
        Box::pin(async {})
    }

    /// Return whether audio may be sent to this chat.
    fn can_send_audio<'a>(&'a self, chat_id: i64) -> MusicJobEffectFuture<'a, bool>;

    /// Download optional reference audio.
    fn reference_audio<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
    ) -> MusicJobEffectFuture<'a, Option<MusicReferenceAudio>>;

    fn queued_song_job<'a>(
        &'a self,
        job_id: i64,
    ) -> MusicJobEffectFuture<
        'a,
        Result<Option<crate::telegram_outbox::QueuedBatchReceipt>, MusicJobError>,
    >;

    fn prepared_song<'a>(
        &'a self,
        job_id: i64,
    ) -> MusicJobEffectFuture<'a, Result<Option<openplotva_telegram::SendRichMessage>, MusicJobError>>;

    fn prepare_song<'a>(
        &'a self,
        plan: GeneratedSongSendPlan,
    ) -> MusicJobEffectFuture<'a, Result<openplotva_telegram::SendRichMessage, MusicJobError>>;

    fn enqueue_song<'a>(
        &'a self,
        job_id: i64,
        song: openplotva_telegram::SendRichMessage,
    ) -> MusicJobEffectFuture<'a, Result<crate::telegram_outbox::QueuedBatchReceipt, MusicJobError>>;
}

/// Telegram download boundary for reference audio.
pub trait MusicTelegramSender {
    /// Download Telegram file bytes by `file_id`.
    fn download_music_file<'a>(
        &'a self,
        file_id: &'a str,
    ) -> MusicJobEffectFuture<'a, Result<Vec<u8>, String>>;
}

impl MusicTelegramSender for openplotva_telegram::TelegramClient {
    fn download_music_file<'a>(
        &'a self,
        file_id: &'a str,
    ) -> MusicJobEffectFuture<'a, Result<Vec<u8>, String>> {
        Box::pin(async move {
            let file_path = openplotva_telegram::get_telegram_file_path(self, file_id)
                .await
                .map_err(|error| error.to_string())?;
            openplotva_telegram::download_telegram_file(self, &file_path, usize::MAX)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

/// Store boundary for resolving Telegram `file_unique_id` into latest `file_id`.
pub trait MusicReferenceFileStore {
    /// Concrete store error.
    type Error: fmt::Display + Send + Sync + 'static;

    /// Lookup a Telegram file row.
    fn music_file_by_unique_id<'a>(
        &'a self,
        file_unique_id: &'a str,
    ) -> MusicJobEffectFuture<'a, Result<Option<TelegramFileRecord>, Self::Error>>;
}

impl MusicReferenceFileStore for openplotva_storage::PostgresTelegramFileStore {
    type Error = openplotva_storage::StorageError;

    fn music_file_by_unique_id<'a>(
        &'a self,
        file_unique_id: &'a str,
    ) -> MusicJobEffectFuture<'a, Result<Option<TelegramFileRecord>, Self::Error>> {
        Box::pin(async move { self.get_file(file_unique_id).await })
    }
}

/// Concrete music job effects over permissions, storage, and Telegram.
#[derive(Clone, Debug)]
pub struct TelegramMusicJobEffects<Permissions, Files, Sender> {
    permissions: Arc<Permissions>,
    files: Files,
    telegram: Sender,
    uploader: openplotva_media::uploader::UploaderClient,
    delivery: Arc<crate::rich::RichOutbox>,
    reactions: Option<crate::reactions::GenerationReactions>,
    songs: PostgresGeneratedSongStore,
}

impl<Permissions, Files, Sender> TelegramMusicJobEffects<Permissions, Files, Sender> {
    /// Build concrete effects.
    #[must_use]
    pub fn new(
        permissions: Arc<Permissions>,
        files: Files,
        telegram: Sender,
        uploader: openplotva_media::uploader::UploaderClient,
        delivery: Arc<crate::rich::RichOutbox>,
        songs: PostgresGeneratedSongStore,
    ) -> Self {
        Self {
            permissions,
            files,
            telegram,
            uploader,
            delivery,
            reactions: None,
            songs,
        }
    }

    /// Enable the reaction-based lifecycle.
    #[must_use]
    pub fn with_reaction_ux(mut self, reactions: crate::reactions::GenerationReactions) -> Self {
        self.reactions = Some(reactions);
        self
    }
}

impl<Store, Files, Sender> MusicJobEffects
    for TelegramMusicJobEffects<ChatPermissionPolicy<Store>, Files, Sender>
where
    Store: ChatPermissionStore + Send + Sync,
    Files: MusicReferenceFileStore + Send + Sync,
    Sender: MusicTelegramSender + Clone + Send + Sync + 'static,
{
    fn signal_song_progress<'a>(
        &'a self,
        chat_id: i64,
        trigger_message_id: i32,
    ) -> MusicJobEffectFuture<'a, ()> {
        Box::pin(async move {
            if let Some(reactions) = self.reactions.as_deref() {
                reactions
                    .set_progress(crate::reactions::GenerationReactionTarget {
                        chat_id,
                        message_id: trigger_message_id,
                    })
                    .await;
            }
        })
    }

    fn can_send_audio<'a>(&'a self, chat_id: i64) -> MusicJobEffectFuture<'a, bool> {
        Box::pin(async move {
            self.permissions
                .can_perform_action_at(chat_id, None, ACTION_SEND_AUDIO, OffsetDateTime::now_utc())
                .await
                .allowed
        })
    }

    fn reference_audio<'a>(
        &'a self,
        params: &'a MusicGenJobParams,
    ) -> MusicJobEffectFuture<'a, Option<MusicReferenceAudio>> {
        Box::pin(async move {
            let mut file_id = params.reference_file_id.trim().to_owned();
            if file_id.is_empty()
                && let Some(record) = self
                    .files
                    .music_file_by_unique_id(params.reference_file_unique_id.trim())
                    .await
                    .ok()
                    .flatten()
            {
                file_id = record.latest_file_id.trim().to_owned();
            }
            if file_id.is_empty() {
                return None;
            }
            let data = self.telegram.download_music_file(&file_id).await.ok()?;
            if data.is_empty() {
                return None;
            }
            Some(MusicReferenceAudio {
                data,
                file_name: REFERENCE_AUDIO_FILE_NAME.to_owned(),
            })
        })
    }

    fn queued_song_job<'a>(
        &'a self,
        job_id: i64,
    ) -> MusicJobEffectFuture<
        'a,
        Result<Option<crate::telegram_outbox::QueuedBatchReceipt>, MusicJobError>,
    > {
        Box::pin(async move {
            self.delivery
                .queued(&music_delivery_source(job_id), Some(job_id))
                .await
                .map_err(MusicJobError::storage)
        })
    }

    fn prepared_song<'a>(
        &'a self,
        job_id: i64,
    ) -> MusicJobEffectFuture<'a, Result<Option<openplotva_telegram::SendRichMessage>, MusicJobError>>
    {
        Box::pin(async move {
            self.songs
                .prepared_for_job(job_id)
                .await
                .map_err(MusicJobError::storage)?
                .map(|value| {
                    serde_json::from_value(value)
                        .map_err(|error| MusicJobError::from(error.to_string()))
                })
                .transpose()
        })
    }

    fn prepare_song<'a>(
        &'a self,
        plan: GeneratedSongSendPlan,
    ) -> MusicJobEffectFuture<'a, Result<openplotva_telegram::SendRichMessage, MusicJobError>> {
        Box::pin(async move {
            let extension = song_file_extension(&plan.generated.file_name);
            let title = song_file_title(&plan.material.title, &plan.song.topic);
            let pretty_name = build_song_file_name(&plan.song.user_full_name, &title, &extension);
            let audio_url = self
                .uploader
                .upload_bytes(
                    plan.generated.data,
                    song_audio_mime(&extension),
                    Some(&pretty_name),
                )
                .await
                .map_err(|error| MusicJobError::from(error.to_string()))?;
            let footer_html = with_model_attribution(
                build_song_footer_html(&plan.song.user_full_name, true, random_support_phrase()),
                &plan.generated.model,
            );
            let html = crate::rich::compose_song_message(&crate::rich::SongMessage {
                title: &title,
                styles: &plan.material.raw_style,
                audio_url: &audio_url,
                lyrics: &plan.material.lyrics,
                footer_html: &footer_html,
            });
            let prepared = openplotva_telegram::SendRichMessage {
                chat_id: plan.song.chat_id,
                html,
                options: openplotva_telegram::RichSendOptions {
                    message_thread_id: plan.song.thread_id.map(i64::from),
                    reply_to_message_id: Some(i64::from(plan.song.trigger_message_id)),
                    allow_sending_without_reply: true,
                    ..Default::default()
                },
            };
            let value = serde_json::to_value(&prepared)
                .map_err(|error| MusicJobError::from(error.to_string()))?;
            let saved = self
                .songs
                .save_prepared(&plan.song, &value)
                .await
                .map_err(MusicJobError::storage)?;
            serde_json::from_value(saved).map_err(|error| MusicJobError::from(error.to_string()))
        })
    }

    fn enqueue_song<'a>(
        &'a self,
        job_id: i64,
        song: openplotva_telegram::SendRichMessage,
    ) -> MusicJobEffectFuture<'a, Result<crate::telegram_outbox::QueuedBatchReceipt, MusicJobError>>
    {
        Box::pin(async move {
            self.delivery
                .enqueue(
                    &music_delivery_source(job_id),
                    song.options.message_thread_id,
                    song,
                    Some(job_id),
                )
                .await
                .map_err(|error| match error {
                    crate::rich::RichOutboxError::Storage(error) => MusicJobError::storage(error),
                    error => MusicJobError::from(error.to_string()),
                })
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MusicJobExecutionOutcome {
    Queued(crate::telegram_outbox::QueuedBatchReceipt),
    SkippedPermission,
    /// Job failed.
    Failed,
}

/// Report from one music job execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MusicJobExecutionReport {
    pub outcome: MusicJobExecutionOutcome,
    pub topic: String,
    pub error: Option<MusicJobError>,
}

/// Result from one queue poll.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MusicQueuePollOutcome {
    Idle,
    WaitingDelivery,
    Completed,
    SkippedPermission,
    RetryRequeued,
    RetryExhausted,
    Failed,
    DecodeFailed,
}

/// Report from one music queue poll.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MusicQueuePollReport {
    pub queue_name: String,
    pub job_id: Option<i64>,
    pub outcome: MusicQueuePollOutcome,
    pub error: Option<String>,
    pub activity: TelegramActivitySnapshot,
}

/// Aggregate report from music worker.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MusicWorkerRunReport {
    pub ticks: u64,
    pub dequeued: u64,
    pub completed: u64,
    pub waiting_delivery: u64,
    pub skipped_permission: u64,
    pub retry_requeued: u64,
    pub retry_exhausted: u64,
    pub failed: u64,
    pub decode_failed: u64,
    pub idle: u64,
    pub errors: u64,
    pub activity_pulses_sent: u64,
    pub activity_pulse_failures: u64,
    pub activity_pulse_skips: u64,
}

#[derive(Clone, Copy)]
pub struct MusicQueuePollOptions<'a> {
    pub max_llm_job_attempts: i32,
    pub activity_pulse: Option<&'a TelegramActivityPulse>,
    pub now: OffsetDateTime,
}

impl MusicQueuePollOptions<'_> {
    #[must_use]
    pub const fn at(now: OffsetDateTime) -> Self {
        Self {
            max_llm_job_attempts: DEFAULT_LLM_JOB_MAX_ATTEMPTS,
            activity_pulse: None,
            now,
        }
    }
}

#[derive(Clone, Copy)]
pub struct MusicWorkerRunOptions<'a> {
    pub interval: StdDuration,
    pub max_llm_job_attempts: i32,
    pub activity_pulse: Option<&'a TelegramActivityPulse>,
}

impl MusicWorkerRunOptions<'_> {
    #[must_use]
    pub const fn every(interval: StdDuration) -> Self {
        Self {
            interval,
            max_llm_job_attempts: DEFAULT_LLM_JOB_MAX_ATTEMPTS,
            activity_pulse: None,
        }
    }
}

impl MusicWorkerRunReport {
    fn record_poll(&mut self, report: &MusicQueuePollReport) {
        self.ticks += 1;
        if report.job_id.is_some() {
            self.dequeued += 1;
        }
        match report.outcome {
            MusicQueuePollOutcome::Idle => self.idle += 1,
            MusicQueuePollOutcome::WaitingDelivery => self.waiting_delivery += 1,
            MusicQueuePollOutcome::Completed => self.completed += 1,
            MusicQueuePollOutcome::SkippedPermission => self.skipped_permission += 1,
            MusicQueuePollOutcome::RetryRequeued => self.retry_requeued += 1,
            MusicQueuePollOutcome::RetryExhausted => self.retry_exhausted += 1,
            MusicQueuePollOutcome::Failed => self.failed += 1,
            MusicQueuePollOutcome::DecodeFailed => self.decode_failed += 1,
        }
        if report.error.is_some() {
            self.errors += 1;
        }
        self.activity_pulses_sent += report.activity.sent;
        self.activity_pulse_failures += report.activity.failed;
        self.activity_pulse_skips += report.activity.skipped;
    }
}

pub async fn execute_music_gen_job<MaterialProvider, Generator, Effects>(
    material_provider: &MaterialProvider,
    generator: &Generator,
    effects: &Effects,
    params: MusicGenJobParams,
    job_id: i64,
) -> MusicJobExecutionReport
where
    MaterialProvider: SongMaterialProvider + Sync,
    Generator: MusicGenerator + Sync,
    Effects: MusicJobEffects + Sync,
{
    let topic = music_job_topic(&params);
    let run = async {
        if let Some(receipt) = effects.queued_song_job(job_id).await? {
            return Ok(MusicJobExecutionOutcome::Queued(receipt));
        }
        if !effects.can_send_audio(params.chat_id).await {
            return Ok(MusicJobExecutionOutcome::SkippedPermission);
        }
        if topic.is_empty() {
            return Err(MusicJobError::from("music topic is empty".to_owned()));
        }
        let prepared = match effects.prepared_song(job_id).await? {
            Some(prepared) => prepared,
            None => {
                effects
                    .signal_song_progress(params.chat_id, params.message_id)
                    .await;
                // The provider loads its model while the director writes the song.
                let ((), material) = futures_util::future::join(
                    generator.prewarm(),
                    material_provider.build_song_material(&params, &topic),
                )
                .await;
                let material = material.map_err(|error| MusicJobError::from(error.message()))?;
                let reference_audio = effects.reference_audio(&params).await;
                let generated = generator
                    .generate_song(MusicGenerationRequest {
                        topic: topic.clone(),
                        material: material.clone(),
                        reference_audio,
                    })
                    .await
                    .map_err(|error| MusicJobError::from(error.message()))?;
                let song = new_generated_song(&params, Some(job_id), &topic, &material, &generated);
                effects
                    .prepare_song(GeneratedSongSendPlan {
                        song,
                        material,
                        generated,
                    })
                    .await?
            }
        };
        let receipt = effects.enqueue_song(job_id, prepared).await?;
        Ok(MusicJobExecutionOutcome::Queued(receipt))
    }
    .await;
    match run {
        Ok(outcome) => MusicJobExecutionReport {
            outcome,
            topic,
            error: None,
        },
        Err(error) => MusicJobExecutionReport {
            outcome: MusicJobExecutionOutcome::Failed,
            topic,
            error: Some(error),
        },
    }
}

pub(crate) fn music_delivery_source(job_id: i64) -> String {
    format!("music-job:{job_id}:take:1")
}

/// Dequeue and process one music-generation job from a queue.
pub async fn run_music_queue_once<MaterialProvider, Generator, Effects>(
    queue: &InMemoryTaskQueue,
    queue_name: &str,
    material_provider: &MaterialProvider,
    generator: &Generator,
    effects: &Effects,
    now: OffsetDateTime,
) -> MusicQueuePollReport
where
    MaterialProvider: SongMaterialProvider + Sync,
    Generator: MusicGenerator + Sync,
    Effects: MusicJobEffects + Sync,
{
    run_music_queue_once_with_max_attempts(
        queue,
        queue_name,
        material_provider,
        generator,
        effects,
        MusicQueuePollOptions::at(now),
    )
    .await
}

/// Dequeue and process one music-generation job with a configured retry limit.
pub async fn run_music_queue_once_with_max_attempts<MaterialProvider, Generator, Effects>(
    queue: &InMemoryTaskQueue,
    queue_name: &str,
    material_provider: &MaterialProvider,
    generator: &Generator,
    effects: &Effects,
    options: MusicQueuePollOptions<'_>,
) -> MusicQueuePollReport
where
    MaterialProvider: SongMaterialProvider + Sync,
    Generator: MusicGenerator + Sync,
    Effects: MusicJobEffects + Sync,
{
    let Some(work) = queue.dequeue_matching(queue_name, MUSIC_WORKER_ID, options.now, |job| {
        job.data.job_type == JobType::MusicGen
    }) else {
        return MusicQueuePollReport {
            queue_name: queue_name.to_owned(),
            job_id: None,
            outcome: MusicQueuePollOutcome::Idle,
            error: None,
            activity: TelegramActivitySnapshot::default(),
        };
    };

    let params = match music_gen_job_params_from_stateless_job(&work.job) {
        Ok(params) => params,
        Err(error) => {
            let error = error.to_string();
            let _ = queue.fail(work.id, error.clone(), options.now);
            return MusicQueuePollReport {
                queue_name: queue_name.to_owned(),
                job_id: Some(work.id),
                outcome: MusicQueuePollOutcome::DecodeFailed,
                error: Some(error),
                activity: TelegramActivitySnapshot::default(),
            };
        }
    };

    let _ = queue.set_execution_started(work.id, options.now);
    let activity_guard = options.activity_pulse.map(|pulse| {
        pulse.start(
            params.chat_id,
            params.thread_id,
            TelegramActivityAction::UploadDocumentForAudio,
        )
    });
    let execution =
        execute_music_gen_job(material_provider, generator, effects, params, work.id).await;
    let activity = activity_guard
        .as_ref()
        .map_or_else(TelegramActivitySnapshot::default, |guard| guard.snapshot());
    drop(activity_guard);
    let finished_at = OffsetDateTime::now_utc();
    match execution.outcome {
        MusicJobExecutionOutcome::Queued(receipt) => {
            let _ = queue.upsert_job_event(
                work.id,
                TaskQueueJobEvent {
                    stage: "music_delivery_queued".into(),
                    message: "music committed to Telegram outbox".into(),
                    data: BTreeMap::from([("batch_id".into(), receipt.batch_id)]),
                    ..Default::default()
                },
                finished_at,
            );
            let _ = queue.wait_for_delivery(work.id);
            MusicQueuePollReport {
                queue_name: queue_name.to_owned(),
                job_id: Some(work.id),
                outcome: MusicQueuePollOutcome::WaitingDelivery,
                error: None,
                activity,
            }
        }
        MusicJobExecutionOutcome::SkippedPermission => finalize_music_completed(
            queue,
            work.id,
            queue_name,
            MusicQueuePollOutcome::SkippedPermission,
            activity,
            finished_at,
        ),
        MusicJobExecutionOutcome::Failed => {
            let failure = execution
                .error
                .unwrap_or_else(|| MusicJobError::from("music generation failed".to_owned()));
            if let Some(report) = retry_or_exhaust_music_job(
                queue,
                &work,
                queue_name,
                &failure,
                options.max_llm_job_attempts,
                activity.clone(),
                finished_at,
            ) {
                return report;
            }
            let error = failure.message;
            let _ = queue.fail(work.id, error.clone(), finished_at);
            MusicQueuePollReport {
                queue_name: queue_name.to_owned(),
                job_id: Some(work.id),
                outcome: MusicQueuePollOutcome::Failed,
                error: Some(error),
                activity,
            }
        }
    }
}

fn retry_or_exhaust_music_job(
    queue: &InMemoryTaskQueue,
    work: &TaskQueueWorkItem,
    queue_name: &str,
    failure: &MusicJobError,
    max_llm_job_attempts: i32,
    activity: TelegramActivitySnapshot,
    now: OffsetDateTime,
) -> Option<MusicQueuePollReport> {
    let reason = failure.retry_reason?;
    let error = failure.message.as_str();
    let attempt = next_music_llm_job_attempt(&work.events);
    let max_attempts = max_llm_job_attempts.max(1);
    let target_queue = retryable_music_job_target_queue(queue_name);
    let exhausted = attempt >= max_attempts;
    let stage = if exhausted {
        LLM_JOB_RETRY_EXHAUSTED_STAGE
    } else {
        LLM_JOB_RETRY_STAGE
    };
    let mut event = music_retry_job_event(
        stage,
        attempt,
        max_attempts,
        &infer_music_retry_provider(error),
        reason,
        &target_queue,
        error,
    );
    if exhausted {
        event.message = "retryable LLM provider error exhausted job attempts".to_owned();
    }
    queue.append_job_event(work.id, event, now).ok()?;
    if exhausted {
        let _ = queue.fail(work.id, error.to_owned(), now);
        return Some(MusicQueuePollReport {
            queue_name: queue_name.to_owned(),
            job_id: Some(work.id),
            outcome: MusicQueuePollOutcome::RetryExhausted,
            error: Some(error.to_owned()),
            activity,
        });
    }
    queue.requeue_job_to_queue(work.id, &target_queue).ok()?;
    Some(MusicQueuePollReport {
        queue_name: queue_name.to_owned(),
        job_id: Some(work.id),
        outcome: MusicQueuePollOutcome::RetryRequeued,
        error: None,
        activity,
    })
}

fn next_music_llm_job_attempt(events: &[TaskQueueJobEvent]) -> i32 {
    events
        .iter()
        .filter(|event| {
            event.stage == LLM_JOB_RETRY_STAGE || event.stage == LLM_JOB_RETRY_EXHAUSTED_STAGE
        })
        .map(|event| event.attempt)
        .max()
        .unwrap_or(0)
        + 1
}

fn retryable_music_job_target_queue(queue_name: &str) -> String {
    if queue_name.trim().is_empty() {
        MUSIC_VIP_QUEUE_NAME.to_owned()
    } else {
        queue_name.to_owned()
    }
}

fn infer_music_retry_provider(error: &str) -> String {
    if let Some((provider, _rest)) = error.trim().split_once(" provider ") {
        let provider = provider.trim();
        if !provider.is_empty()
            && provider
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
        {
            return provider.to_owned();
        }
    }
    "llm".to_owned()
}

fn music_retry_job_event(
    stage: &str,
    attempt: i32,
    max_attempts: i32,
    provider: &str,
    reason: openplotva_llm::retry::FailureReason,
    target_queue: &str,
    error: &str,
) -> TaskQueueJobEvent {
    let mut data = BTreeMap::new();
    data.insert("fallback_reason".to_owned(), reason.to_string());
    data.insert("max_attempts".to_owned(), max_attempts.to_string());
    data.insert("target_queue".to_owned(), target_queue.to_owned());

    TaskQueueJobEvent {
        level: "warn".to_owned(),
        stage: stage.to_owned(),
        attempt,
        provider: provider.to_owned(),
        message: "retryable LLM provider error, requeueing job".to_owned(),
        error: error.to_owned(),
        data,
        ..TaskQueueJobEvent::default()
    }
}

/// Run music-generation worker until stopped.
pub async fn run_music_worker_every_until<MaterialProvider, Generator, Effects, Stop>(
    queue: &InMemoryTaskQueue,
    material_provider: &MaterialProvider,
    generator: &Generator,
    effects: &Effects,
    interval: StdDuration,
    stop: Stop,
) -> MusicWorkerRunReport
where
    MaterialProvider: SongMaterialProvider + Sync,
    Generator: MusicGenerator + Sync,
    Effects: MusicJobEffects + Sync,
    Stop: Future<Output = ()>,
{
    run_music_worker_every_until_with_max_attempts(
        queue,
        material_provider,
        generator,
        effects,
        MusicWorkerRunOptions::every(interval),
        stop,
    )
    .await
}

/// Run music-generation worker until stopped with a configured retry limit.
pub async fn run_music_worker_every_until_with_max_attempts<
    MaterialProvider,
    Generator,
    Effects,
    Stop,
>(
    queue: &InMemoryTaskQueue,
    material_provider: &MaterialProvider,
    generator: &Generator,
    effects: &Effects,
    options: MusicWorkerRunOptions<'_>,
    stop: Stop,
) -> MusicWorkerRunReport
where
    MaterialProvider: SongMaterialProvider + Sync,
    Generator: MusicGenerator + Sync,
    Effects: MusicJobEffects + Sync,
    Stop: Future<Output = ()>,
{
    let mut report = MusicWorkerRunReport::default();
    let mut stop = std::pin::pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => break,
            () = tokio::time::sleep(options.interval) => {
                for queue_name in MUSIC_JOB_WORKER_QUEUES {
                    let tick = run_music_queue_once_with_max_attempts(
                        queue,
                        queue_name,
                        material_provider,
                        generator,
                        effects,
                        MusicQueuePollOptions {
                            max_llm_job_attempts: options.max_llm_job_attempts,
                            activity_pulse: options.activity_pulse,
                            now: OffsetDateTime::now_utc(),
                        },
                    ).await;
                    trace_music_queue_tick(&tick);
                    report.record_poll(&tick);
                }
            }
        }
    }
    report
}

/// Build app ACE-Step config.
#[must_use]
pub fn acestep_config_from_app_config(config: &openplotva_config::AppConfig) -> AceStepConfig {
    AceStepConfig {
        base_url: config.music.acestep.base_url.clone(),
        api_key: config.music.acestep.api_key.clone(),
        api_mode: AceStepApiMode::from_go(&config.music.acestep.api_mode),
        request_timeout: seconds_or_zero(config.music.acestep.request_timeout_seconds),
        poll_interval: seconds_or_zero(config.music.acestep.poll_interval_seconds),
        task_timeout: seconds_or_zero(config.music.acestep.task_timeout_seconds),
        audio_format: config.music.acestep.audio_format.clone(),
        model: config.music.acestep.model.clone(),
    }
    .with_defaults()
}

#[must_use]
pub fn music_job_topic(params: &MusicGenJobParams) -> String {
    let topic = params.topic.trim();
    if !topic.is_empty() {
        return topic.to_owned();
    }
    params
        .meta
        .get("annotation")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned()
}

#[must_use]
pub fn build_song_caption_with_support(
    topic: &str,
    style: &str,
    author: &str,
    is_vip: bool,
    support_text: &str,
) -> String {
    let cleaned_topic = ensure_telegram_safe_text(topic.trim());
    let cleaned_style = ensure_telegram_safe_text(style.trim());
    let cleaned_author = ensure_telegram_safe_text(author.trim());

    let mut author_text = escape_telegram_html_text(&cleaned_author);
    if is_vip && !cleaned_author.is_empty() {
        author_text = format!("<a href=\"{VIP_URL}\">VIP-персоны  👑</a> {author_text}");
    }

    let mut topic_text = if cleaned_topic.is_empty() {
        "Сгенерированная песня".to_owned()
    } else {
        cleaned_topic
    };
    let style_suffix = if cleaned_style.is_empty() {
        String::new()
    } else {
        format!("\n🎵 {}", escape_telegram_html_text(&cleaned_style))
    };

    let build = |escaped_topic: &str| {
        format!(
            "<code>{escaped_topic}</code>{style_suffix} \nза авторством <i>{author_text}</i>\n<a href=\"{SUPPORT_ME_URL}\">{support_text}</a>"
        )
    };
    let mut caption = build(&escape_telegram_html_text(&topic_text));
    if caption.len() > 1024 {
        let overflow = caption.len().saturating_sub(1024);
        let max_topic_len = topic_text.len().saturating_sub(overflow).saturating_sub(3);
        topic_text = if max_topic_len > 0 {
            format!("{}...", truncate_utf8(&topic_text, max_topic_len))
        } else {
            "...".to_owned()
        };
        caption = build(&escape_telegram_html_text(&topic_text));
    }
    caption
}

#[must_use]
pub fn build_song_caption(topic: &str, style: &str, author: &str, is_vip: bool) -> String {
    build_song_caption_with_support(topic, style, author, is_vip, random_support_phrase())
}

/// Author + support footer fragment for the rich song message (title and styles are
/// rendered as separate blocks by `rich::compose_song_message`).
#[must_use]
pub fn build_song_footer_html(author: &str, is_vip: bool, support_text: &str) -> String {
    let cleaned_author = ensure_telegram_safe_text(author.trim());
    let mut author_text = escape_telegram_html_text(&cleaned_author);
    if is_vip && !cleaned_author.is_empty() {
        author_text = format!("<a href=\"{VIP_URL}\">VIP-персоны  👑</a> {author_text}");
    }
    format!(
        "за авторством <i>{author_text}</i> · <a href=\"{SUPPORT_ME_URL}\">{}</a>",
        escape_telegram_html_text(support_text)
    )
}

/// ACE Music v1 Flash's license asks for an "ACE Music" link to acemusic.ai where its songs
/// are played.
const ACE_MUSIC_ATTRIBUTION_HTML: &str = "<a href=\"https://acemusic.ai\">ACE Music</a>";

/// Appends the attribution the rendering model's license requires to a song footer.
#[must_use]
pub fn with_model_attribution(footer_html: String, model: &str) -> String {
    if model.to_ascii_lowercase().contains("ace-music") {
        format!("{footer_html} · {ACE_MUSIC_ATTRIBUTION_HTML}")
    } else {
        footer_html
    }
}

fn song_audio_mime(extension: &str) -> &'static str {
    if extension.eq_ignore_ascii_case("ogg") {
        "audio/ogg"
    } else if extension.eq_ignore_ascii_case("wav") {
        "audio/wav"
    } else {
        "audio/mpeg"
    }
}

fn song_material_from_reprompt(
    params: &MusicGenJobParams,
    reprompt: SongPromptResult,
) -> SongMaterial {
    let mut material = SongMaterial::from(reprompt);
    material.title = material.title.trim().to_owned();
    if !params.lyrics.trim().is_empty() {
        material.lyrics = params.lyrics.trim().to_owned();
    }
    if !params.style.trim().is_empty() {
        material.style = params.style.trim().to_owned();
        material.raw_style = params.style.trim().to_owned();
    }
    if !params.vocal_language.trim().is_empty() {
        material.vocal_language = params.vocal_language.trim().to_owned();
    }
    if material.raw_style.is_empty() {
        material.raw_style.clone_from(&material.style);
    }
    material
}

fn new_generated_song(
    params: &MusicGenJobParams,
    job_id: Option<i64>,
    topic: &str,
    material: &SongMaterial,
    generated: &GeneratedSongAudio,
) -> NewGeneratedSong {
    let song_meta = SongJobMeta::from_params(params);
    NewGeneratedSong {
        job_id,
        chat_id: params.chat_id,
        thread_id: params.thread_id,
        user_id: params.user_id,
        user_full_name: params.user_full_name.clone(),
        trigger_message_id: params.message_id,
        request_text: song_meta.request_text,
        topic: topic.to_owned(),
        title: material.title.clone(),
        vocal_language: material.vocal_language.clone(),
        vocals: material.vocals.clone(),
        tags: material.style.clone(),
        style_summary: material.raw_style.clone(),
        lyrics: material.lyrics.clone(),
        duration_seconds: i32::try_from(material.duration_seconds).unwrap_or(0),
        brief: material.brief.clone(),
        seed: generated.seed,
        audio_seconds: generated.duration_seconds.map(|seconds| seconds as f32),
    }
}

fn song_material_from_params_or_fallback(params: &MusicGenJobParams, topic: &str) -> SongMaterial {
    let vocal_language =
        first_non_empty([params.vocal_language.as_str(), &detect_song_language(topic)])
            .unwrap_or("en")
            .to_owned();
    let raw_style = params.style.trim();
    let style = if raw_style.is_empty() {
        DEFAULT_SONG_STYLE.to_owned()
    } else {
        raw_style.to_owned()
    };
    let lyrics = if params.lyrics.trim().is_empty() {
        fallback_lyrics(topic, &vocal_language)
    } else {
        params.lyrics.trim().to_owned()
    };
    SongMaterial {
        title: title_from_topic(topic),
        lyrics,
        style: style.clone(),
        raw_style: style,
        vocal_language,
        ..SongMaterial::default()
    }
}

fn fallback_lyrics(topic: &str, language: &str) -> String {
    let topic = topic.trim();
    if language.eq_ignore_ascii_case("ru") {
        return [
            "[Verse 1]",
            &format!("Сегодня тема: {topic}"),
            "И ритм ведет меня вперед",
            "В строках светится дорога",
            "И голос к припеву зовет",
            "[Chorus]",
            &format!("{topic}, звучит над нами"),
            "Музыка держит простой мотив",
            "Мы поднимаем это знамя",
            "Каждый куплет становится жив",
            "[Verse 2]",
            "Ночь собирает наши ноты",
            "Бит осторожно входит в дом",
            "Смысл выбирается из дремы",
            "И остается теплым сном",
            "[Chorus]",
            &format!("{topic}, звучит над нами"),
            "Музыка держит простой мотив",
            "Мы поднимаем это знамя",
            "Каждый куплет становится жив",
        ]
        .join("\n");
    }
    [
        "[Verse 1]",
        &format!("Tonight the theme is {topic}"),
        "The rhythm opens up the door",
        "A small bright spark becomes a chorus",
        "And keeps us reaching out for more",
        "[Chorus]",
        &format!("{topic}, we sing it higher"),
        "The melody carries every line",
        "The beat is warm, the room is brighter",
        "The hook returns right on time",
        "[Verse 2]",
        "The night collects the little details",
        "The bassline moves beneath the floor",
        "The story finds a steady motion",
        "And turns the key to something more",
        "[Chorus]",
        &format!("{topic}, we sing it higher"),
        "The melody carries every line",
        "The beat is warm, the room is brighter",
        "The hook returns right on time",
    ]
    .join("\n")
}

fn title_from_topic(topic: &str) -> String {
    topic
        .split_whitespace()
        .take(5)
        .collect::<Vec<_>>()
        .join(" ")
}

fn finalize_music_completed(
    queue: &InMemoryTaskQueue,
    job_id: i64,
    queue_name: &str,
    outcome: MusicQueuePollOutcome,
    activity: TelegramActivitySnapshot,
    now: OffsetDateTime,
) -> MusicQueuePollReport {
    let error = queue
        .complete(job_id, now)
        .err()
        .map(task_queue_error_message);
    MusicQueuePollReport {
        queue_name: queue_name.to_owned(),
        job_id: Some(job_id),
        outcome,
        error,
        activity,
    }
}

fn trace_music_queue_tick(tick: &MusicQueuePollReport) {
    if tick.outcome == MusicQueuePollOutcome::Idle && tick.error.is_none() {
        return;
    }
    tracing::debug!(
        queue_name = tick.queue_name,
        job_id = tick.job_id,
        outcome = ?tick.outcome,
        activity_action = tick
            .activity
            .action
            .map(|action| action.as_telegram_action()),
        activity_pulses_sent = tick.activity.sent,
        activity_pulse_failures = tick.activity.failed,
        activity_pulse_skips = tick.activity.skipped,
        activity_pulse_last_error = tick.activity.last_error.as_deref(),
        error = tick.error.as_deref(),
        "processed music generation taskman worker tick"
    );
}

fn task_queue_error_message(error: TaskQueueError) -> String {
    error.to_string()
}

fn random_support_phrase() -> &'static str {
    let idx = rand::rng().random_range(0..SUPPORT_PHRASES.len());
    SUPPORT_PHRASES[idx]
}

fn truncate_utf8(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_owned();
    }
    let mut end = 0;
    for (idx, ch) in value.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    value[..end].to_owned()
}

fn seconds_or_zero(value: i32) -> StdDuration {
    u64::try_from(value)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map_or(StdDuration::ZERO, StdDuration::from_secs)
}

fn first_non_empty<const N: usize>(values: [&str; N]) -> Option<&str> {
    values
        .into_iter()
        .map(str::trim)
        .find(|value| !value.is_empty())
}

fn song_prompt_error_leaf(error: &MusicGenerationError) -> String {
    let message = error.to_string();
    message
        .strip_prefix("song reprompt failed: ")
        .unwrap_or(message.as_str())
        .trim()
        .to_owned()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::{
        collections::VecDeque,
        error::Error,
        sync::{Arc, Mutex, MutexGuard},
    };

    #[test]
    fn invalid_song_material_falls_through_to_the_next_routed_model() {
        use openplotva_llm::retry::FailureReason;

        use super::{MusicGenerationError, song_prompt_retryable_reason};

        let error = MusicGenerationError::Material(
            "song reprompt failed: song reprompt: song lyrics do not satisfy minimum structure"
                .to_owned(),
        );
        assert_eq!(
            song_prompt_retryable_reason(&error),
            Some(FailureReason::ProviderProtocolError)
        );
        let truncated = MusicGenerationError::Material(
            "song reprompt failed: structured JSON response: chat completion output \
             token budget exhausted with truncated final content (1145 chars)"
                .to_owned(),
        );
        assert_eq!(
            song_prompt_retryable_reason(&truncated),
            Some(FailureReason::ProviderProtocolError)
        );
        let unrelated = MusicGenerationError::Material("some other material problem".to_owned());
        assert_eq!(song_prompt_retryable_reason(&unrelated), None);
        let provider = MusicGenerationError::Provider("capacity unavailable".to_owned());
        assert_eq!(song_prompt_retryable_reason(&provider), None);
    }

    #[test]
    fn song_director_schema_errors_try_the_next_model() {
        let error = super::MusicGenerationError::Material(
            "song reprompt failed: song reprompt: decode response: invalid type: string, expected a sequence at line 1 column 697".to_owned(),
        );
        assert_eq!(
            super::song_prompt_retryable_reason(&error),
            Some(openplotva_llm::retry::FailureReason::ProviderProtocolError)
        );
    }

    use openplotva_taskman::{
        DEFAULT_LLM_JOB_MAX_ATTEMPTS, HIGHEST_PRIORITY, JobStatus, LLM_JOB_RETRY_EXHAUSTED_STAGE,
        LLM_JOB_RETRY_STAGE, MUSIC_VIP_QUEUE_NAME, MusicGenJobParams, TaskQueueJobEvent,
        new_music_gen_job_at,
    };
    use serde_json::json;
    use time::OffsetDateTime;

    use super::{
        AifarmSongMaterialProvider, FallbackSongPromptGenerator, GeneratedSongAudio,
        GeneratedSongSendPlan, HeuristicSongMaterialProvider, INSTRUMENTAL_VOCAL_LANGUAGE,
        MusicGenerationError, MusicGenerationFuture, MusicGenerationRequest, MusicGenerator,
        MusicJobEffectFuture, MusicJobEffects, MusicJobExecutionOutcome, MusicPrewarmFuture,
        MusicQueuePollOptions, MusicQueuePollOutcome, MusicReferenceAudio, NoSongLanguageHintStore,
        SongLanguageHintFuture, SongLanguageHintStore, SongMaterial, SongMaterialProvider,
        SongPromptFuture, SongPromptGenerator, build_song_caption_with_support,
        build_song_release_prompt, completion_voice, execute_music_gen_job, music_job_topic,
        run_music_queue_once, run_music_queue_once_with_max_attempts,
    };

    fn test_walker() -> crate::routed_attempts::RoutedAttemptWalker {
        crate::routed_attempts::RoutedAttemptWalker::new(
            openplotva_llm::router::RouterHandle::new(
                openplotva_llm::router::RoutingTable::default(),
            ),
            Arc::new(openplotva_llm::router::BreakerSet::new()),
            Arc::new(openplotva_llm::router::TriggerState::new()),
            Arc::new(openplotva_llm::router::PoolRegistry::new()),
        )
    }

    #[test]
    fn routed_song_generator_keeps_application_prompt_store() {
        let prompts = Arc::new(openplotva_prompts::PromptStore::load().expect("prompt store"));
        let config =
            openplotva_config::AppConfig::from_raw(openplotva_config::RawConfig::default())
                .expect("config");

        let generator =
            super::RoutedSongPromptGenerator::new(test_walker(), &config, Arc::clone(&prompts));

        assert!(Arc::ptr_eq(&generator.prompt_store, &prompts));
    }

    #[derive(Debug)]
    struct RecordingActivityEffects {
        report: crate::telegram_activity::TelegramActivityReport,
        calls: Mutex<
            Vec<(
                i64,
                Option<i32>,
                crate::telegram_activity::TelegramActivityAction,
            )>,
        >,
    }

    impl RecordingActivityEffects {
        fn new(report: crate::telegram_activity::TelegramActivityReport) -> Self {
            Self {
                report,
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(
            &self,
        ) -> Vec<(
            i64,
            Option<i32>,
            crate::telegram_activity::TelegramActivityAction,
        )> {
            self.calls.lock().expect("activity calls").clone()
        }
    }

    impl crate::telegram_activity::TelegramActivityEffects for RecordingActivityEffects {
        fn send_activity_action<'a>(
            &'a self,
            chat_id: i64,
            thread_id: Option<i32>,
            action: crate::telegram_activity::TelegramActivityAction,
        ) -> crate::telegram_activity::TelegramActivityFuture<'a> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .expect("activity calls")
                    .push((chat_id, thread_id, action));
                self.report.clone()
            })
        }
    }

    fn activity_pulse(
        effects: Arc<RecordingActivityEffects>,
    ) -> crate::telegram_activity::TelegramActivityPulse {
        crate::telegram_activity::TelegramActivityPulse::new(
            crate::telegram_activity::TelegramActivityPulseSettings::from_millis(true, 1_000, 0),
            effects,
        )
    }

    #[test]
    fn song_topic_prefers_explicit_then_annotation() {
        let params = MusicGenJobParams {
            topic: "  explicit  ".to_owned(),
            meta: json!({"annotation":"fallback"}),
            ..MusicGenJobParams::default()
        };
        assert_eq!(music_job_topic(&params), "explicit");

        let params = MusicGenJobParams {
            meta: json!({"annotation":" fallback "}),
            ..MusicGenJobParams::default()
        };
        assert_eq!(music_job_topic(&params), "fallback");
    }

    #[test]
    fn ace_music_songs_carry_the_license_attribution_link() {
        let footer = "за авторством <i>Alice</i>".to_owned();
        assert_eq!(
            super::with_model_attribution(
                footer.clone(),
                "WaveCut/ACE-Music-V1-Flash-OrbitQuant-W4A8"
            ),
            "за авторством <i>Alice</i> · <a href=\"https://acemusic.ai\">ACE Music</a>"
        );
        assert_eq!(
            super::with_model_attribution(footer.clone(), "acemusic/acestep-v1.5-turbo"),
            footer
        );
        assert_eq!(super::with_model_attribution(footer.clone(), ""), footer);
    }

    #[test]
    fn song_caption_matches_go_shape_with_injected_support() {
        let caption = build_song_caption_with_support(
            "night <city>",
            "indie & pop",
            "Alice <Bob>",
            true,
            "support",
        );

        assert!(caption.contains("<code>night &lt;city&gt;</code>"));
        assert!(caption.contains("🎵 indie &amp; pop"));
        assert!(caption.contains(
            "<a href=\"https://t.me/PlotvoBot?start=vip\">VIP-персоны  👑</a> Alice &lt;Bob&gt;"
        ));
        assert!(caption.contains("<a href=\"https://t.me/PlotvoBot?start=donate\">support</a>"));
    }

    #[tokio::test]
    async fn aifarm_song_material_provider_passes_hint_request_and_context() {
        let provider = AifarmSongMaterialProvider::new(
            PromptGeneratorStub::new(openplotva_media::acestep::SongPromptResult {
                title: "Generated Title".to_owned(),
                lyrics: "[Chorus]\ngenerated lyrics".to_owned(),
                style: "synthwave, 102 BPM, female clean vocals, synth bass".to_owned(),
                raw_style: "synthwave · 102 BPM · female clean vocals".to_owned(),
                vocal_language: "ru".to_owned(),
                vocals: "female".to_owned(),
                duration_seconds: 190,
                brief: json!({"bpm": 102}),
                ..openplotva_media::acestep::SongPromptResult::default()
            }),
            LanguageStoreStub::new(Some("pl-PL")),
        )
        .with_context_provider(Arc::new(ContextStub("Alice likes synthwave".to_owned())));
        let mut meta = json!({});
        super::SongJobMeta {
            request_text: "!song ночной город, женский вокал".to_owned(),
        }
        .attach(&mut meta);

        let material = provider
            .build_song_material(
                &MusicGenJobParams {
                    user_id: 7,
                    message_id: 42,
                    user_full_name: "Alice".to_owned(),
                    meta,
                    ..MusicGenJobParams::default()
                },
                "ночной город",
            )
            .await
            .expect("song material");

        assert_eq!(material.title, "Generated Title");
        assert_eq!(material.lyrics, "[Chorus]\ngenerated lyrics");
        assert_eq!(
            material.style,
            "synthwave, 102 BPM, female clean vocals, synth bass"
        );
        assert_eq!(
            material.raw_style,
            "synthwave · 102 BPM · female clean vocals"
        );
        assert_eq!(material.vocal_language, "ru");
        assert_eq!(material.vocals, "female");
        assert_eq!(material.duration_seconds, 190);
        assert_eq!(material.max_audio_seconds(), 235);
        let requests = provider.generator.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].topic, "ночной город");
        assert_eq!(
            requests[0].request_text,
            "!song ночной город, женский вокал"
        );
        assert_eq!(requests[0].user_full_name, "Alice");
        assert_eq!(requests[0].language_hint, "pl-PL");
        assert_eq!(requests[0].context, "Alice likes synthwave");
        assert_eq!(requests[0].user_id, 7);
        assert_eq!(requests[0].message_id, 42);
    }

    #[tokio::test]
    async fn aifarm_song_material_provider_leaves_language_detection_to_the_director() {
        let provider = AifarmSongMaterialProvider::new(
            PromptGeneratorStub::new(openplotva_media::acestep::SongPromptResult {
                title: "Title".to_owned(),
                lyrics: "generated lyrics".to_owned(),
                style: "synthwave, synth bass, neon mood, 102 BPM".to_owned(),
                raw_style: "synthwave · 102 BPM".to_owned(),
                vocal_language: "ru".to_owned(),
                ..openplotva_media::acestep::SongPromptResult::default()
            }),
            NoSongLanguageHintStore,
        );

        let material = provider
            .build_song_material(&MusicGenJobParams::default(), "ночной город")
            .await
            .expect("song material");

        assert_eq!(material.lyrics, "generated lyrics");
        assert_eq!(material.style, "synthwave, synth bass, neon mood, 102 BPM");
        assert_eq!(material.raw_style, "synthwave · 102 BPM");
        assert_eq!(material.vocal_language, "ru");
        let requests = provider.generator.requests();
        assert_eq!(
            requests[0].language_hint, "",
            "without a profile language the director detects the language from the request"
        );
        assert_eq!(requests[0].context, "");
    }

    #[tokio::test]
    async fn music_executor_persists_the_song_and_queues_delivery() {
        let material_provider = HeuristicSongMaterialProvider;
        let generator = GeneratorStub::new(Ok(GeneratedSongAudio {
            data: b"MP3".to_vec(),
            file_name: "song.mp3".to_owned(),
            seed: Some(4242),
            duration_seconds: Some(180.5),
            model: String::new(),
        }));
        let effects = EffectsStub::allowed();
        let mut meta = json!({});
        super::SongJobMeta {
            request_text: "!song ночной город".to_owned(),
        }
        .attach(&mut meta);

        let report = execute_music_gen_job(
            &material_provider,
            &generator,
            &effects,
            MusicGenJobParams {
                chat_id: 42,
                message_id: 9,
                user_id: 7,
                user_full_name: "Alice".to_owned(),
                topic: "ночной город".to_owned(),
                thread_id: Some(77),
                meta,
                ..MusicGenJobParams::default()
            },
            555,
        )
        .await;

        assert!(matches!(
            report.outcome,
            MusicJobExecutionOutcome::Queued(_)
        ));
        let persisted = effects.persisted();
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].job_id, Some(555));
        assert_eq!(persisted[0].chat_id, 42);
        assert_eq!(persisted[0].thread_id, Some(77));
        assert_eq!(persisted[0].trigger_message_id, 9);
        assert_eq!(persisted[0].request_text, "!song ночной город");
        assert_eq!(persisted[0].topic, "ночной город");
        assert_eq!(persisted[0].seed, Some(4242));
        assert_eq!(persisted[0].audio_seconds, Some(180.5));
        assert!(!persisted[0].lyrics.is_empty());
        assert_eq!(persisted[0].tags, persisted[0].style_summary);
        let sent = effects.preparations();
        assert_eq!(sent[0].song.job_id, Some(555));
        assert!(lock(&effects.queued).contains_key(&555));
    }

    #[tokio::test]
    async fn music_replay_reuses_prepared_media_after_enqueue_failure() {
        let generator = GeneratorStub::new(Ok(GeneratedSongAudio {
            data: b"MP3".to_vec(),
            file_name: "song.mp3".into(),
            ..Default::default()
        }));
        let effects = EffectsStub::allowed();
        effects
            .fail_enqueue
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let params = MusicGenJobParams {
            topic: "rain".into(),
            chat_id: 42,
            ..Default::default()
        };
        let first = execute_music_gen_job(
            &HeuristicSongMaterialProvider,
            &generator,
            &effects,
            params.clone(),
            555,
        )
        .await;
        assert!(matches!(first.outcome, MusicJobExecutionOutcome::Failed));
        assert!(first.error.expect("enqueue failure").retry_reason.is_some());
        let replay = execute_music_gen_job(
            &HeuristicSongMaterialProvider,
            &generator,
            &effects,
            params.clone(),
            555,
        )
        .await;
        assert!(matches!(
            replay.outcome,
            MusicJobExecutionOutcome::Queued(_)
        ));
        let repeated = execute_music_gen_job(
            &HeuristicSongMaterialProvider,
            &generator,
            &effects,
            params,
            555,
        )
        .await;
        assert_eq!(replay.outcome, repeated.outcome);
        assert_eq!(generator.requests().len(), 1);
        assert_eq!(
            generator.prewarms(),
            1,
            "a replay of prepared media loads no model"
        );
        assert_eq!(effects.preparations().len(), 1);
        assert_eq!(effects.persisted().len(), 1);
    }

    #[tokio::test]
    async fn song_prompt_generator_falls_back_to_gemini_after_aifarm_error() {
        let primary = PromptGeneratorStub::err(MusicGenerationError::Material(
            "song reprompt failed: discovery unavailable".to_owned(),
        ));
        let fallback = PromptGeneratorStub::new(openplotva_media::acestep::SongPromptResult {
            title: "Gemini Title".to_owned(),
            lyrics: "gemini lyrics".to_owned(),
            style: "synthwave, neon, driving bass, 102 BPM".to_owned(),
            raw_style: "Synthwave, Neon, Driving Bass, 102 bpm".to_owned(),
            vocal_language: "en".to_owned(),
            ..openplotva_media::acestep::SongPromptResult::default()
        });
        let generator =
            FallbackSongPromptGenerator::go_aifarm_gemini(primary.clone(), fallback.clone());

        let result = generator
            .build_song_prompt(openplotva_media::acestep::SongPromptRequest {
                topic: "night city".to_owned(),
                user_id: 7,
                message_id: 42,
                language_hint: "en".to_owned(),
                ..openplotva_media::acestep::SongPromptRequest::default()
            })
            .await
            .expect("gemini fallback result");

        assert_eq!(result.title, "Gemini Title");
        assert_eq!(primary.requests().len(), 1);
        assert_eq!(fallback.requests().len(), 1);
        assert_eq!(fallback.requests()[0].topic, "night city");
    }

    #[tokio::test]
    async fn song_prompt_generator_reports_go_shaped_dual_failure() {
        let generator = FallbackSongPromptGenerator::go_aifarm_gemini(
            PromptGeneratorStub::err(MusicGenerationError::Material(
                "song reprompt failed: discovery unavailable".to_owned(),
            )),
            PromptGeneratorStub::err(MusicGenerationError::Material(
                "generate optimizer: status 503".to_owned(),
            )),
        );

        let error = generator
            .build_song_prompt(openplotva_media::acestep::SongPromptRequest {
                topic: "night city".to_owned(),
                language_hint: "en".to_owned(),
                ..openplotva_media::acestep::SongPromptRequest::default()
            })
            .await
            .expect_err("dual failure");

        assert_eq!(
            error.to_string(),
            "aifarm song reprompt failed: discovery unavailable; gemini song reprompt failed: generate optimizer: status 503"
        );
    }

    #[tokio::test]
    async fn music_executor_generates_audio_and_lyrics() -> Result<(), Box<dyn Error>> {
        let material_provider = HeuristicSongMaterialProvider;
        let generator = GeneratorStub::new(Ok(GeneratedSongAudio {
            data: b"MP3".to_vec(),
            file_name: "song.mp3".to_owned(),
            ..GeneratedSongAudio::default()
        }));
        let effects = EffectsStub::allowed();
        let report = execute_music_gen_job(
            &material_provider,
            &generator,
            &effects,
            MusicGenJobParams {
                chat_id: 42,
                message_id: 9,
                user_id: 7,
                user_full_name: "Alice".to_owned(),
                topic: "ночной город".to_owned(),
                thread_id: Some(77),
                ..MusicGenJobParams::default()
            },
            555,
        )
        .await;

        assert!(matches!(
            report.outcome,
            MusicJobExecutionOutcome::Queued(_)
        ));
        let sent = effects.preparations();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].song.chat_id, 42);
        assert_eq!(sent[0].song.thread_id, Some(77));
        assert_eq!(generator.requests().len(), 1);
        assert_eq!(
            generator.prewarms(),
            1,
            "the provider warms up once per generated song"
        );
        assert_eq!(generator.requests()[0].topic, "ночной город");
        assert_eq!(
            build_song_release_prompt(&generator.requests()[0].material.style),
            "indie pop, clear vocal, acoustic guitar, emotional, 96 BPM",
            "the topic is no longer appended to the tag list"
        );
        Ok(())
    }

    #[test]
    fn instrumentals_send_their_skeleton_without_a_language() {
        let (lyrics, language) = completion_voice(SongMaterial {
            skeleton: "[Intro]\n\n[Chorus]\n\n[Outro]".to_owned(),
            vocal_language: "ru".to_owned(),
            ..SongMaterial::default()
        });
        assert_eq!(lyrics, "[Intro]\n\n[Chorus]\n\n[Outro]");
        assert_eq!(language, INSTRUMENTAL_VOCAL_LANGUAGE);

        let (lyrics, language) = completion_voice(SongMaterial {
            lyrics: "[Chorus]\nночной город".to_owned(),
            skeleton: "[Intro]".to_owned(),
            vocal_language: "ru".to_owned(),
            ..SongMaterial::default()
        });
        assert_eq!(lyrics, "[Chorus]\nночной город");
        assert_eq!(language, "ru");

        let (lyrics, language) = completion_voice(SongMaterial::default());
        assert_eq!(lyrics, "[Intro]\n\n[Verse]\n\n[Chorus]\n\n[Outro]");
        assert_eq!(language, INSTRUMENTAL_VOCAL_LANGUAGE);
    }

    #[tokio::test]
    async fn music_lifecycle_reaction_stays_until_delivery_receipt() {
        let material_provider = HeuristicSongMaterialProvider;
        let generator = GeneratorStub::new(Ok(GeneratedSongAudio {
            data: b"MP3".to_vec(),
            file_name: "song.mp3".to_owned(),
            ..GeneratedSongAudio::default()
        }));
        let effects = EffectsStub::allowed();
        let report = execute_music_gen_job(
            &material_provider,
            &generator,
            &effects,
            MusicGenJobParams {
                chat_id: 42,
                message_id: 9,
                user_id: 7,
                user_full_name: "Alice".to_owned(),
                topic: "ночной город".to_owned(),
                ..MusicGenJobParams::default()
            },
            555,
        )
        .await;

        assert!(matches!(
            report.outcome,
            MusicJobExecutionOutcome::Queued(_)
        ));
        assert_eq!(effects.reactions(), vec![("progress", 42, 9)]);
    }

    #[tokio::test]
    async fn music_lifecycle_reaction_stays_on_failure_for_the_watcher() {
        let material_provider = HeuristicSongMaterialProvider;
        let generator = GeneratorStub::new(Err(MusicGenerationError::Provider(
            "acestep down".to_owned(),
        )));
        let effects = EffectsStub::allowed();
        let report = execute_music_gen_job(
            &material_provider,
            &generator,
            &effects,
            MusicGenJobParams {
                chat_id: 42,
                message_id: 9,
                user_id: 7,
                user_full_name: "Alice".to_owned(),
                topic: "ночной город".to_owned(),
                ..MusicGenJobParams::default()
            },
            555,
        )
        .await;

        assert_eq!(report.outcome, MusicJobExecutionOutcome::Failed);
        // The clear is success-only; the obligations watcher owns failure UX
        // and swaps the standing reaction to the terminal signal itself.
        assert_eq!(effects.reactions(), vec![("progress", 42, 9)]);
    }

    #[tokio::test]
    async fn music_queue_once_completes_permission_skip_like_go() -> Result<(), Box<dyn Error>> {
        let queue = openplotva_taskman::InMemoryTaskQueue::new();
        queue.assign(
            MUSIC_VIP_QUEUE_NAME,
            new_music_gen_job_at(
                MusicGenJobParams {
                    chat_id: 42,
                    message_id: 9,
                    user_id: 7,
                    topic: "city".to_owned(),
                    ..MusicGenJobParams::default()
                },
                OffsetDateTime::now_utc(),
            )
            .with_name("music")
            .with_priority(HIGHEST_PRIORITY),
        );
        let effects = EffectsStub::denied();
        let report = run_music_queue_once(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &HeuristicSongMaterialProvider,
            &GeneratorStub::new(Ok(GeneratedSongAudio::default())),
            &effects,
            OffsetDateTime::now_utc(),
        )
        .await;

        assert_eq!(report.outcome, MusicQueuePollOutcome::SkippedPermission);
        assert_eq!(
            queue.records()[0].status,
            openplotva_taskman::JobStatus::Completed
        );
        Ok(())
    }

    #[tokio::test]
    async fn music_queue_once_waits_without_a_fake_result_message_id() -> Result<(), Box<dyn Error>>
    {
        let queue = openplotva_taskman::InMemoryTaskQueue::new();
        let now = OffsetDateTime::from_unix_timestamp(1_779_193_800).expect("time");
        let job_id = queue.assign(
            MUSIC_VIP_QUEUE_NAME,
            new_music_gen_job_at(
                MusicGenJobParams {
                    chat_id: 42,
                    message_id: 9,
                    user_id: 7,
                    user_full_name: "Alice".to_owned(),
                    topic: "city".to_owned(),
                    ..MusicGenJobParams::default()
                },
                now,
            )
            .with_name("music")
            .with_priority(HIGHEST_PRIORITY),
        );
        let effects = EffectsStub::allowed();

        let report = run_music_queue_once(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &HeuristicSongMaterialProvider,
            &GeneratorStub::new(Ok(GeneratedSongAudio {
                data: b"MP3".to_vec(),
                file_name: "city.mp3".to_owned(),
                ..GeneratedSongAudio::default()
            })),
            &effects,
            now,
        )
        .await;

        assert_eq!(report.outcome, MusicQueuePollOutcome::WaitingDelivery);
        let record = queue.record(job_id).expect("music job");
        assert_eq!(record.status, JobStatus::WaitingDelivery);
        assert_eq!(record.result_message_id, None);
        assert_eq!(record.started_at, Some(now));
        assert_eq!(record.execution_started_at, Some(now));
        assert_eq!(record.completed_at, None);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn music_queue_once_pulses_upload_document_for_audio_during_active_job()
    -> Result<(), Box<dyn Error>> {
        let queue = openplotva_taskman::InMemoryTaskQueue::new();
        let now = OffsetDateTime::from_unix_timestamp(1_779_193_800).expect("time");
        let job_id = queue.assign(
            MUSIC_VIP_QUEUE_NAME,
            new_music_gen_job_at(
                MusicGenJobParams {
                    chat_id: 42,
                    message_id: 9,
                    user_id: 7,
                    user_full_name: "Alice".to_owned(),
                    topic: "city".to_owned(),
                    thread_id: Some(77),
                    ..MusicGenJobParams::default()
                },
                now,
            )
            .with_name("music")
            .with_priority(HIGHEST_PRIORITY),
        );
        let notify = Arc::new(tokio::sync::Notify::new());
        let generator = WaitingGeneratorStub::new(
            GeneratedSongAudio {
                data: b"MP3".to_vec(),
                file_name: "song.mp3".to_owned(),
                ..GeneratedSongAudio::default()
            },
            Arc::clone(&notify),
        );
        let effects = EffectsStub::allowed();
        let activity_effects = Arc::new(RecordingActivityEffects::new(
            crate::telegram_activity::TelegramActivityReport::Sent,
        ));
        let pulse = activity_pulse(Arc::clone(&activity_effects));

        let poll = run_music_queue_once_with_max_attempts(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &HeuristicSongMaterialProvider,
            &generator,
            &effects,
            MusicQueuePollOptions {
                max_llm_job_attempts: DEFAULT_LLM_JOB_MAX_ATTEMPTS,
                activity_pulse: Some(&pulse),
                now,
            },
        );
        tokio::pin!(poll);
        tokio::select! {
            _ = &mut poll => panic!("waiting generator should keep the job active"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(1)) => {}
        }
        tokio::task::yield_now().await;

        assert_eq!(
            activity_effects.calls().first().copied(),
            Some((
                42,
                Some(77),
                crate::telegram_activity::TelegramActivityAction::UploadDocumentForAudio,
            )),
            "Bot API has no upload_audio chat action; generated songs use upload_document"
        );
        notify.notify_one();
        let report = poll.await;

        assert_eq!(report.job_id, Some(job_id));
        assert_eq!(report.outcome, MusicQueuePollOutcome::WaitingDelivery);
        assert!(
            report.activity.sent >= 1,
            "active music generation must report a file-upload pulse"
        );
        assert_eq!(
            report
                .activity
                .action
                .expect("activity action")
                .as_telegram_action(),
            "upload_document"
        );
        assert_eq!(
            queue.records()[0].status,
            openplotva_taskman::JobStatus::WaitingDelivery
        );
        assert_eq!(generator.requests().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn music_queue_once_requeues_retryable_provider_error_like_go()
    -> Result<(), Box<dyn Error>> {
        let queue = openplotva_taskman::InMemoryTaskQueue::new();
        let now = OffsetDateTime::from_unix_timestamp(1_779_193_800).expect("time");
        let job_id = queue.assign(
            MUSIC_VIP_QUEUE_NAME,
            new_music_gen_job_at(
                MusicGenJobParams {
                    chat_id: 42,
                    message_id: 9,
                    user_id: 7,
                    user_full_name: "Alice".to_owned(),
                    topic: "city".to_owned(),
                    ..MusicGenJobParams::default()
                },
                now,
            )
            .with_name("music")
            .with_priority(HIGHEST_PRIORITY),
        );
        let effects = EffectsStub::allowed();
        let report = run_music_queue_once(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &HeuristicSongMaterialProvider,
            &GeneratorStub::new(Err(MusicGenerationError::Provider(
                "aifarm provider provider_unavailable: status 503".to_owned(),
            ))),
            &effects,
            now,
        )
        .await;

        assert_eq!(report.outcome, MusicQueuePollOutcome::RetryRequeued);
        assert_eq!(report.error, None);
        let record = queue.record(job_id).expect("job");
        assert_eq!(record.status, openplotva_taskman::JobStatus::Pending);
        assert_eq!(record.queue_name, MUSIC_VIP_QUEUE_NAME);
        assert_eq!(record.error, None);
        assert_eq!(record.worker_id, None);
        assert_eq!(record.started_at, None);
        assert_eq!(record.completed_at, None);
        assert_eq!(record.events.len(), 1);
        let event = &record.events[0];
        assert_eq!(event.stage, openplotva_taskman::LLM_JOB_RETRY_STAGE);
        assert_eq!(event.attempt, 1);
        assert_eq!(event.provider, "aifarm");
        assert_eq!(
            event.message,
            "retryable LLM provider error, requeueing job"
        );
        assert_eq!(
            event.error,
            "aifarm provider provider_unavailable: status 503"
        );
        assert_eq!(event.data["fallback_reason"], "provider_unavailable");
        assert_eq!(
            event.data["max_attempts"],
            openplotva_taskman::DEFAULT_LLM_JOB_MAX_ATTEMPTS.to_string()
        );
        assert_eq!(event.data["target_queue"], MUSIC_VIP_QUEUE_NAME);
        Ok(())
    }

    #[tokio::test]
    async fn music_queue_once_uses_configured_retry_attempt_limit_like_go()
    -> Result<(), Box<dyn Error>> {
        let queue = openplotva_taskman::InMemoryTaskQueue::new();
        let now = OffsetDateTime::from_unix_timestamp(1_779_193_800).expect("time");
        let job_id = queue.assign(
            MUSIC_VIP_QUEUE_NAME,
            new_music_gen_job_at(
                MusicGenJobParams {
                    chat_id: 42,
                    message_id: 9,
                    user_id: 7,
                    user_full_name: "Alice".to_owned(),
                    topic: "city".to_owned(),
                    ..MusicGenJobParams::default()
                },
                now,
            )
            .with_name("music")
            .with_priority(HIGHEST_PRIORITY),
        );
        queue
            .append_job_event(
                job_id,
                TaskQueueJobEvent {
                    stage: LLM_JOB_RETRY_STAGE.to_owned(),
                    attempt: 1,
                    ..TaskQueueJobEvent::default()
                },
                now,
            )
            .expect("seed music retry event");

        let effects = EffectsStub::allowed();
        let report = run_music_queue_once_with_max_attempts(
            &queue,
            MUSIC_VIP_QUEUE_NAME,
            &HeuristicSongMaterialProvider,
            &GeneratorStub::new(Err(MusicGenerationError::Provider(
                "aifarm provider provider_unavailable: status 503".to_owned(),
            ))),
            &effects,
            MusicQueuePollOptions {
                max_llm_job_attempts: 2,
                activity_pulse: None,
                now,
            },
        )
        .await;

        assert_eq!(report.outcome, MusicQueuePollOutcome::RetryExhausted);
        let record = queue.record(job_id).expect("music job");
        assert_eq!(record.status, JobStatus::Failed);
        let event = record.events.last().expect("exhaustion event");
        assert_eq!(event.stage, LLM_JOB_RETRY_EXHAUSTED_STAGE);
        assert_eq!(event.attempt, 2);
        assert_eq!(event.data["max_attempts"], "2");
        assert_eq!(event.data["target_queue"], MUSIC_VIP_QUEUE_NAME);
        Ok(())
    }

    #[derive(Clone, Debug)]
    struct PromptGeneratorStub {
        result:
            Arc<Mutex<Result<openplotva_media::acestep::SongPromptResult, MusicGenerationError>>>,
        requests: Arc<Mutex<Vec<openplotva_media::acestep::SongPromptRequest>>>,
    }

    impl PromptGeneratorStub {
        fn new(result: openplotva_media::acestep::SongPromptResult) -> Self {
            Self {
                result: Arc::new(Mutex::new(Ok(result))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn err(error: MusicGenerationError) -> Self {
            Self {
                result: Arc::new(Mutex::new(Err(error))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn requests(&self) -> Vec<openplotva_media::acestep::SongPromptRequest> {
            lock(&self.requests).clone()
        }
    }

    impl SongPromptGenerator for PromptGeneratorStub {
        fn build_song_prompt<'a>(
            &'a self,
            request: openplotva_media::acestep::SongPromptRequest,
        ) -> SongPromptFuture<'a> {
            Box::pin(async move {
                lock(&self.requests).push(request);
                lock(&self.result).clone()
            })
        }
    }

    #[derive(Clone, Debug)]
    struct LanguageStoreStub {
        hint: Option<&'static str>,
    }

    impl LanguageStoreStub {
        const fn new(hint: Option<&'static str>) -> Self {
            Self { hint }
        }
    }

    impl SongLanguageHintStore for LanguageStoreStub {
        fn song_language_hint<'a>(&'a self, _user_id: i64) -> SongLanguageHintFuture<'a> {
            Box::pin(async move { self.hint.map(str::to_owned) })
        }
    }

    #[derive(Clone, Debug)]
    struct GeneratorStub {
        result: Arc<Mutex<Result<GeneratedSongAudio, MusicGenerationError>>>,
        requests: Arc<Mutex<Vec<MusicGenerationRequest>>>,
        prewarms: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl GeneratorStub {
        fn new(result: Result<GeneratedSongAudio, MusicGenerationError>) -> Self {
            Self {
                result: Arc::new(Mutex::new(result)),
                requests: Arc::new(Mutex::new(Vec::new())),
                prewarms: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        fn prewarms(&self) -> usize {
            self.prewarms.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn requests(&self) -> Vec<MusicGenerationRequest> {
            lock(&self.requests).clone()
        }
    }

    impl MusicGenerator for GeneratorStub {
        fn prewarm(&self) -> MusicPrewarmFuture<'_> {
            Box::pin(async move {
                self.prewarms
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })
        }

        fn generate_song<'a>(
            &'a self,
            request: MusicGenerationRequest,
        ) -> MusicGenerationFuture<'a> {
            Box::pin(async move {
                lock(&self.requests).push(request);
                lock(&self.result).clone()
            })
        }
    }

    #[derive(Clone, Debug)]
    struct WaitingGeneratorStub {
        audio: GeneratedSongAudio,
        notify: Arc<tokio::sync::Notify>,
        requests: Arc<Mutex<Vec<MusicGenerationRequest>>>,
        waited: Arc<std::sync::atomic::AtomicBool>,
    }

    impl WaitingGeneratorStub {
        fn new(audio: GeneratedSongAudio, notify: Arc<tokio::sync::Notify>) -> Self {
            Self {
                audio,
                notify,
                requests: Arc::new(Mutex::new(Vec::new())),
                waited: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }

        fn requests(&self) -> Vec<MusicGenerationRequest> {
            lock(&self.requests).clone()
        }
    }

    impl MusicGenerator for WaitingGeneratorStub {
        fn generate_song<'a>(
            &'a self,
            request: MusicGenerationRequest,
        ) -> MusicGenerationFuture<'a> {
            Box::pin(async move {
                lock(&self.requests).push(request);
                if !self.waited.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    self.notify.notified().await;
                }
                Ok(self.audio.clone())
            })
        }
    }

    type RecordedReactions = Arc<Mutex<Vec<(&'static str, i64, i32)>>>;

    #[derive(Clone, Debug)]
    struct EffectsStub {
        can_send: bool,
        preparation_calls: Arc<Mutex<Vec<GeneratedSongSendPlan>>>,
        prepared: Arc<Mutex<BTreeMap<i64, openplotva_telegram::SendRichMessage>>>,
        queued: Arc<Mutex<BTreeMap<i64, crate::telegram_outbox::QueuedBatchReceipt>>>,
        fail_enqueue: Arc<std::sync::atomic::AtomicBool>,
        refs: Arc<Mutex<VecDeque<Option<MusicReferenceAudio>>>>,
        reactions: RecordedReactions,
        persisted: Arc<Mutex<Vec<openplotva_storage::NewGeneratedSong>>>,
    }

    impl EffectsStub {
        fn allowed() -> Self {
            Self {
                can_send: true,
                preparation_calls: Default::default(),
                prepared: Default::default(),
                queued: Default::default(),
                fail_enqueue: Default::default(),
                refs: Arc::new(Mutex::new(VecDeque::new())),
                reactions: Arc::new(Mutex::new(Vec::new())),
                persisted: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn persisted(&self) -> Vec<openplotva_storage::NewGeneratedSong> {
            lock(&self.persisted).clone()
        }

        fn denied() -> Self {
            Self {
                can_send: false,
                ..Self::allowed()
            }
        }

        fn preparations(&self) -> Vec<GeneratedSongSendPlan> {
            lock(&self.preparation_calls).clone()
        }

        fn reactions(&self) -> Vec<(&'static str, i64, i32)> {
            lock(&self.reactions).clone()
        }
    }

    impl MusicJobEffects for EffectsStub {
        fn signal_song_progress<'a>(
            &'a self,
            chat_id: i64,
            trigger_message_id: i32,
        ) -> MusicJobEffectFuture<'a, ()> {
            lock(&self.reactions).push(("progress", chat_id, trigger_message_id));
            Box::pin(async {})
        }

        fn can_send_audio<'a>(&'a self, _chat_id: i64) -> MusicJobEffectFuture<'a, bool> {
            Box::pin(async move { self.can_send })
        }

        fn reference_audio<'a>(
            &'a self,
            _params: &'a MusicGenJobParams,
        ) -> MusicJobEffectFuture<'a, Option<MusicReferenceAudio>> {
            Box::pin(async move { lock(&self.refs).pop_front().flatten() })
        }

        fn queued_song_job<'a>(
            &'a self,
            job_id: i64,
        ) -> MusicJobEffectFuture<
            'a,
            Result<Option<crate::telegram_outbox::QueuedBatchReceipt>, super::MusicJobError>,
        > {
            Box::pin(async move { Ok(lock(&self.queued).get(&job_id).cloned()) })
        }
        fn prepared_song<'a>(
            &'a self,
            job_id: i64,
        ) -> MusicJobEffectFuture<
            'a,
            Result<Option<openplotva_telegram::SendRichMessage>, super::MusicJobError>,
        > {
            Box::pin(async move { Ok(lock(&self.prepared).get(&job_id).cloned()) })
        }
        fn prepare_song<'a>(
            &'a self,
            plan: GeneratedSongSendPlan,
        ) -> MusicJobEffectFuture<
            'a,
            Result<openplotva_telegram::SendRichMessage, super::MusicJobError>,
        > {
            Box::pin(async move {
                lock(&self.persisted).push(plan.song.clone());
                let job_id = plan.song.job_id.expect("job identity");
                let prepared = openplotva_telegram::SendRichMessage {
                    chat_id: plan.song.chat_id,
                    html: "prepared song".into(),
                    options: openplotva_telegram::RichSendOptions {
                        message_thread_id: plan.song.thread_id.map(i64::from),
                        reply_to_message_id: Some(i64::from(plan.song.trigger_message_id)),
                        ..Default::default()
                    },
                };
                lock(&self.preparation_calls).push(plan);
                lock(&self.prepared).insert(job_id, prepared.clone());
                Ok(prepared)
            })
        }
        fn enqueue_song<'a>(
            &'a self,
            job_id: i64,
            _song: openplotva_telegram::SendRichMessage,
        ) -> MusicJobEffectFuture<
            'a,
            Result<crate::telegram_outbox::QueuedBatchReceipt, super::MusicJobError>,
        > {
            Box::pin(async move {
                if self
                    .fail_enqueue
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(super::MusicJobError {
                        message: "database temporarily unavailable".into(),
                        retry_reason: Some(
                            openplotva_llm::retry::FailureReason::ProviderUnavailable,
                        ),
                    });
                }
                let receipt = crate::telegram_outbox::QueuedBatchReceipt::durable_outbox(
                    format!("music:{job_id}"),
                    vec![format!("operation:{job_id}")],
                    false,
                );
                lock(&self.queued).insert(job_id, receipt.clone());
                Ok(receipt)
            })
        }
    }

    struct ContextStub(String);

    impl super::SongContextProvider for ContextStub {
        fn song_context<'a>(
            &'a self,
            _params: &'a MusicGenJobParams,
            _topic: &'a str,
        ) -> super::SongContextFuture<'a> {
            Box::pin(async move { self.0.clone() })
        }
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
