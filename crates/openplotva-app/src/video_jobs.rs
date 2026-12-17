//! Video jobs share the image queues: the image generation worker hands every dequeued
//! `VideoGen` ticket to a [`VideoJobRunner`]. A silent clip: the optimizer writes a FastFrames
//! prompt, draw-api renders it, and the bot replies with a Telegram animation. A video with
//! sound (VIP): the optimizer writes a MiniMax-H3 prompt with speech, soundscape and music,
//! draw-api renders it with pi-H3, and the bot replies with a Telegram video. Both are
//! captioned like a drawing.

use std::{future::Future, pin::Pin, sync::Arc};

use openplotva_llm::aifarm::AifarmHttpTransport;
use openplotva_llm::retry::{FailureReason, retryable_reason_from_message};
use openplotva_media::{
    NsfwResult,
    video::{VideoOptimize, VideoOrientation, VideoPictureRole, VideoPromptTarget},
};
use openplotva_server::ACTION_SEND_VIDEO;
use openplotva_taskman::{
    InMemoryTaskQueue, TaskQueueWorkItem, VideoFrameRef, VideoGenJobParams,
    video_gen_job_params_from_payload,
};
use openplotva_telegram::{
    ChatRef, ReplyParametersPlan, TELEGRAM_PARSE_MODE_HTML, TelegramClient, TelegramOutboundMethod,
    UploadMessageRequest, build_animation_message_method, build_text_message_methods,
    build_video_message_method,
};
use time::OffsetDateTime;

use crate::image_jobs::{
    AifarmDrawApiImageGenerator, DrawApiVideo, DrawApiVideoOptions, ImageGenerationError,
    ImageJobTelegramSender, build_image_generation_caption,
};
use crate::permissions::{ChatPermissionPolicy, ChatPermissionStore};
use crate::telegram_activity::{TelegramActivityAction, TelegramActivityPulse};

const VIDEO_FILE_NAME: &str = "video.mp4";

pub type VideoJobFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait VideoPromptOptimizer: Send + Sync {
    /// `target.sound` selects the MiniMax-H3 prompt (speech, soundscape, music) over
    /// FastFrames'; its optimizer also returns the frame it composed for.
    fn optimize_video_prompt<'a>(
        &'a self,
        request: &'a str,
        brief: &'a str,
        target: VideoPromptTarget,
    ) -> VideoJobFuture<'a, Result<VideoOptimize, String>>;
}

impl VideoPromptOptimizer for crate::media::RoutedMediaPromptOptimizer {
    fn optimize_video_prompt<'a>(
        &'a self,
        request: &'a str,
        brief: &'a str,
        target: VideoPromptTarget,
    ) -> VideoJobFuture<'a, Result<VideoOptimize, String>> {
        Box::pin(async move {
            crate::media::RoutedMediaPromptOptimizer::optimize_video_prompt(
                self, request, brief, target,
            )
            .await
            .map_err(|error| format!("video prompt optimizer: {error}"))
        })
    }
}

/// Size of a video with sound. 576p is not ordered.
const MOVIE_SIZE: &str = "480p";
/// Length of a 480p video with sound.
const MOVIE_SECONDS: u8 = 10;

/// What the farm renders: a silent FastFrames clip, or a MiniMax-H3 video with sound and its
/// options, where zero steps and no frame keep the farm's defaults.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct VideoRender {
    pub sound: bool,
    pub steps: u8,
    /// `None` leaves the frame to the farm: landscape, or the first picture's shape.
    pub orientation: Option<VideoOrientation>,
    /// Data URL of the picture the video starts from.
    pub first_frame: Option<String>,
    /// Data URL of the picture the video ends on.
    pub last_frame: Option<String>,
    /// Data URLs of the pictures whose subjects the video shows in a new scene.
    pub references: Vec<String>,
}

impl VideoRender {
    fn endpoint(&self) -> &'static str {
        if self.sound {
            crate::image_jobs::AIFARM_DRAW_API_H3VIDEO_ENDPOINT_NAME
        } else {
            crate::image_jobs::AIFARM_DRAW_API_FASTFRAMES_ENDPOINT_NAME
        }
    }

    fn options(&self) -> DrawApiVideoOptions<'_> {
        if !self.sound {
            return DrawApiVideoOptions::default();
        }
        DrawApiVideoOptions {
            steps: (self.steps > 0).then_some(self.steps),
            size: Some(MOVIE_SIZE),
            seconds: Some(MOVIE_SECONDS),
            orientation: self.orientation.map(VideoOrientation::as_str),
            image_b64: self.first_frame.as_deref(),
            last_image_b64: self.last_frame.as_deref(),
            reference_b64: (!self.references.is_empty()).then_some(self.references.as_slice()),
        }
    }
}

pub trait VideoGenerator: Send + Sync {
    /// Render one clip; `job_id` makes the farm submission idempotent.
    fn generate_video<'a>(
        &'a self,
        prompt: &'a str,
        job_id: i64,
        render: &'a VideoRender,
    ) -> VideoJobFuture<'a, Result<DrawApiVideo, String>>;
}

impl<T> VideoGenerator for AifarmDrawApiImageGenerator<T>
where
    T: AifarmHttpTransport + Send + Sync,
{
    fn generate_video<'a>(
        &'a self,
        prompt: &'a str,
        job_id: i64,
        render: &'a VideoRender,
    ) -> VideoJobFuture<'a, Result<DrawApiVideo, String>> {
        Box::pin(async move {
            let (endpoint, options) = (render.endpoint(), render.options());
            let first = self
                .generate_video_with_job_id(endpoint, prompt, options, &format!("video-{job_id}"))
                .await;
            let error = match first {
                Err(error) if video_render_retryable(&error) => error,
                other => return other.map_err(|error| error.message()),
            };
            tracing::warn!(
                job_id,
                error = %error.message(),
                "clip render failed on the farm; submitting it once more"
            );
            self.generate_video_with_job_id(
                endpoint,
                prompt,
                options,
                &format!("video-{job_id}-retry"),
            )
            .await
            .map_err(|error| error.message())
        })
    }
}

/// A second farm job can render the clip when the first one met a draw-api server error
/// (a worker that died is loaded again), an unreachable farm or a result lost in transfer; a
/// bad request, a safety refusal or a watchdog timeout ends the clip.
fn video_render_retryable(error: &ImageGenerationError) -> bool {
    let ImageGenerationError::Provider(message) = error else {
        return false;
    };
    if message.starts_with(crate::image_jobs::DRAW_API_RESULT_LOST) {
        return true;
    }
    let server_error = message
        .split("draw-api status ")
        .skip(1)
        .any(|rest| rest.starts_with('5'));
    server_error
        || retryable_reason_from_message(message) == Some(FailureReason::ProviderUnavailable)
}

/// One clip ready for the chat.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VideoDelivery {
    pub chat_id: i64,
    pub thread_id: Option<i32>,
    pub reply_to_message_id: i32,
    pub caption: String,
    pub video: DrawApiVideo,
    pub spoiler: bool,
    /// A video with sound goes out as a Telegram video; a silent clip as an animation (GIF).
    pub sound: bool,
}

/// A picture of a video with sound, ready for draw-api and the prompt writer.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LoadedVideoFrame {
    /// `data:image/...;base64,...`.
    pub data_url: String,
    /// What the picture shows.
    pub description: String,
}

pub trait VideoJobEffects: Send + Sync {
    /// Download and describe one picture of a video with sound.
    fn load_frame<'a>(
        &'a self,
        _params: &'a VideoGenJobParams,
        _frame: &'a VideoFrameRef,
    ) -> VideoJobFuture<'a, Result<LoadedVideoFrame, String>> {
        Box::pin(async { Err("video frames are not supported here".to_owned()) })
    }

    fn can_send_video<'a>(&'a self, chat_id: i64) -> VideoJobFuture<'a, bool>;

    /// Best-effort: mark the trigger message with the "generating" reaction.
    fn signal_progress<'a>(&'a self, chat_id: i64, message_id: i32) -> VideoJobFuture<'a, ()>;

    /// Best-effort: remove the lifecycle reaction after the clip or the refusal is sent.
    fn clear_signal<'a>(&'a self, chat_id: i64, message_id: i32) -> VideoJobFuture<'a, ()>;

    /// Tell the requester that the request was blocked by the safety verdict.
    /// Returns the refusal's message id.
    fn send_blocked<'a>(
        &'a self,
        chat_id: i64,
        message_id: i32,
        thread_id: Option<i32>,
    ) -> VideoJobFuture<'a, Option<i32>>;

    /// Returns the sent animation's or video's message id.
    fn send_video<'a>(
        &'a self,
        delivery: VideoDelivery,
    ) -> VideoJobFuture<'a, Result<Option<i32>, String>>;
}

/// Longest side of a picture sent to draw-api: frames are cover-cropped to at most 1024×576,
/// Telegram photos are rarely larger, and the farm link is slow.
const VIDEO_FRAME_MAX_SIDE: u32 = 1280;

/// Downloads the pictures of a video with sound and describes them for the prompt writer.
#[derive(Clone)]
pub struct TelegramVideoFrames {
    data_urls: crate::vision::TelegramClientVisionDataUrlProvider,
    describer: Arc<dyn crate::dialog_tools::VisionDescriber>,
    files: Option<openplotva_storage::PostgresTelegramFileStore>,
}

impl TelegramVideoFrames {
    #[must_use]
    pub fn new(
        telegram: TelegramClient,
        describer: Arc<dyn crate::dialog_tools::VisionDescriber>,
    ) -> Self {
        Self {
            data_urls: crate::vision::TelegramClientVisionDataUrlProvider::new(telegram)
                .with_max_side(VIDEO_FRAME_MAX_SIDE),
            describer,
            files: None,
        }
    }

    /// Find the file id of a quoted picture, which the dialog knows only by its unique id.
    #[must_use]
    pub fn with_files(mut self, files: openplotva_storage::PostgresTelegramFileStore) -> Self {
        self.files = Some(files);
        self
    }

    async fn file_id(&self, frame: &VideoFrameRef) -> Result<String, String> {
        let file_id = frame.file_id.trim();
        if !file_id.is_empty() {
            return Ok(file_id.to_owned());
        }
        let Some(files) = &self.files else {
            return Err("the picture has no file id".to_owned());
        };
        files
            .list_files_by_unique_ids(&[frame.file_unique_id.trim().to_owned()])
            .await
            .map_err(|error| format!("look up the picture: {error}"))?
            .into_iter()
            .map(|record| record.latest_file_id.trim().to_owned())
            .find(|file_id| !file_id.is_empty())
            .ok_or_else(|| "the picture has no known file id".to_owned())
    }

    async fn load(
        &self,
        params: &VideoGenJobParams,
        frame: &VideoFrameRef,
    ) -> Result<LoadedVideoFrame, String> {
        use crate::vision::TelegramVisionDataUrlProvider as _;

        let file_id = self.file_id(frame).await?;
        let data_url = self
            .data_urls
            .telegram_file_data_url(&file_id, "photo", None)
            .await
            .map_err(|error| format!("download the picture: {error}"))?;
        let picture = openplotva_core::ChatAttachment {
            kind: "image".to_owned(),
            source: "message".to_owned(),
            file_id,
            file_unique_id: frame.file_unique_id.clone(),
            ..openplotva_core::ChatAttachment::default()
        };
        let described = self
            .describer
            .describe_image(crate::dialog_tools::VisionDescribeRequest {
                file_id: frame.file_unique_id.clone(),
                chat_id: params.chat_id,
                message_id: params.message_id,
                thread_id: params.thread_id,
                message_meta: openplotva_core::ChatMessageMeta {
                    attachments: vec![picture],
                    ..openplotva_core::ChatMessageMeta::default()
                },
            })
            .await
            .map_err(|error| format!("describe the picture: {error}"))?;
        let description = described.caption.trim();
        if description.is_empty()
            || description == crate::vision::VISION_UNAVAILABLE_CAPTION
            || !described.visual_error.trim().is_empty()
            || described.download_unavailable
        {
            return Err("the picture has no description".to_owned());
        }
        Ok(LoadedVideoFrame {
            data_url,
            description: description.to_owned(),
        })
    }
}

/// Telegram effects: permission policy, reaction lifecycle, `sendAnimation` and `sendVideo`.
pub struct TelegramVideoJobEffects<Store> {
    permissions: Arc<ChatPermissionPolicy<Store>>,
    telegram: TelegramClient,
    reactions: Option<crate::reactions::GenerationReactions>,
    frames: Option<TelegramVideoFrames>,
}

impl<Store> TelegramVideoJobEffects<Store> {
    #[must_use]
    pub fn new(permissions: Arc<ChatPermissionPolicy<Store>>, telegram: TelegramClient) -> Self {
        Self {
            permissions,
            telegram,
            reactions: None,
            frames: None,
        }
    }

    #[must_use]
    pub fn with_reaction_ux(mut self, reactions: crate::reactions::GenerationReactions) -> Self {
        self.reactions = Some(reactions);
        self
    }

    /// Let videos with sound use chat pictures.
    #[must_use]
    pub fn with_frames(mut self, frames: TelegramVideoFrames) -> Self {
        self.frames = Some(frames);
        self
    }

    async fn react(&self, chat_id: i64, message_id: i32, progress: bool) {
        let Some(reactions) = self.reactions.as_deref() else {
            return;
        };
        let target = crate::reactions::GenerationReactionTarget {
            chat_id,
            message_id,
        };
        if progress {
            reactions.set_progress(target).await;
        } else {
            reactions.clear(target).await;
        }
    }
}

impl<Store> VideoJobEffects for TelegramVideoJobEffects<Store>
where
    Store: ChatPermissionStore + Send + Sync,
{
    fn load_frame<'a>(
        &'a self,
        params: &'a VideoGenJobParams,
        frame: &'a VideoFrameRef,
    ) -> VideoJobFuture<'a, Result<LoadedVideoFrame, String>> {
        Box::pin(async move {
            match &self.frames {
                Some(frames) => frames.load(params, frame).await,
                None => Err("video frames are not configured".to_owned()),
            }
        })
    }

    fn can_send_video<'a>(&'a self, chat_id: i64) -> VideoJobFuture<'a, bool> {
        Box::pin(async move {
            self.permissions
                .can_perform_action_at(chat_id, None, ACTION_SEND_VIDEO, OffsetDateTime::now_utc())
                .await
                .allowed
        })
    }

    fn signal_progress<'a>(&'a self, chat_id: i64, message_id: i32) -> VideoJobFuture<'a, ()> {
        Box::pin(self.react(chat_id, message_id, true))
    }

    fn clear_signal<'a>(&'a self, chat_id: i64, message_id: i32) -> VideoJobFuture<'a, ()> {
        Box::pin(self.react(chat_id, message_id, false))
    }

    fn send_blocked<'a>(
        &'a self,
        chat_id: i64,
        message_id: i32,
        thread_id: Option<i32>,
    ) -> VideoJobFuture<'a, Option<i32>> {
        Box::pin(async move {
            let (request, reply_to) =
                crate::image_jobs::nsfw_blocked_message_request(chat_id, message_id, thread_id);
            let methods = build_text_message_methods(&request, Some(&reply_to)).ok()?;
            let mut first_message_id = None;
            for method in methods {
                if let Ok(response) = self
                    .telegram
                    .send_image_job_method(TelegramOutboundMethod::from(method))
                    .await
                {
                    first_message_id = first_message_id.or_else(|| {
                        crate::image_jobs::image_job_response_message_ids(&response)
                            .first()
                            .copied()
                    });
                }
            }
            first_message_id
        })
    }

    fn send_video<'a>(
        &'a self,
        delivery: VideoDelivery,
    ) -> VideoJobFuture<'a, Result<Option<i32>, String>> {
        Box::pin(async move {
            let uploaded_bytes = delivery.video.bytes.len();
            let sent = if delivery.sound {
                let method = video_method(&delivery)?;
                crate::image_jobs::within_media_job_telegram_timeout(self.telegram.execute(method))
                    .await
            } else {
                let method = animation_method(&delivery)?;
                crate::image_jobs::within_media_job_telegram_timeout(self.telegram.execute(method))
                    .await
            };
            let message = sent
                .map_err(|error| format!("send video: {error}"))?
                .map_err(|error| format!("send video: {error}"))?;
            log_stored_clip(&message, uploaded_bytes);
            Ok(i32::try_from(message.id).ok())
        })
    }
}

/// What Telegram stored for an upload: the same size means it kept the file as sent, and
/// `qualities` counts the versions it transcoded besides the original.
fn log_stored_clip(message: &carapax::types::Message, uploaded_bytes: usize) {
    let (kind, stored_bytes, qualities) = match &message.data {
        carapax::types::MessageData::Video(video) => (
            "video",
            video.data.file_size,
            video.data.qualities.as_ref().map_or(0, Vec::len),
        ),
        carapax::types::MessageData::Animation(animation) => ("animation", animation.file_size, 0),
        _ => return,
    };
    tracing::info!(
        message_id = message.id,
        kind,
        uploaded_bytes,
        stored_bytes,
        qualities,
        "Telegram stored the clip"
    );
}

fn upload_request(delivery: &VideoDelivery) -> UploadMessageRequest {
    let thread_id = i64::from(delivery.thread_id.unwrap_or_default());
    UploadMessageRequest {
        chat: ChatRef {
            direct_messages_topic_id: None,
            id: delivery.chat_id,
            is_forum: thread_id != 0,
        },
        message_thread_id: thread_id,
        disable_notification: false,
        file_name: VIDEO_FILE_NAME.to_owned(),
        bytes: delivery.video.bytes.clone(),
        caption: delivery.caption.clone(),
        render_as: TELEGRAM_PARSE_MODE_HTML.to_owned(),
        reply_parameters: Some(ReplyParametersPlan {
            message_id: i64::from(delivery.reply_to_message_id),
            chat_id: delivery.chat_id,
            allow_sending_without_reply: true,
        }),
    }
}

/// Whole seconds of the clip, rounded.
fn clip_duration(video: &DrawApiVideo) -> Option<i64> {
    (video.frames > 0 && video.fps > 0).then(|| (video.frames + video.fps / 2) / video.fps)
}

fn video_method(delivery: &VideoDelivery) -> Result<carapax::types::SendVideo, String> {
    let mut method = build_video_message_method(&upload_request(delivery))
        .map_err(|error| format!("build sendVideo: {error}"))?
        .with_has_spoiler(delivery.spoiler);
    let video = &delivery.video;
    if video.width > 0 && video.height > 0 {
        method = method.with_width(video.width).with_height(video.height);
    }
    if let Some(duration) = clip_duration(video) {
        method = method.with_duration(duration);
    }
    Ok(method)
}

fn animation_method(delivery: &VideoDelivery) -> Result<carapax::types::SendAnimation, String> {
    let mut method = build_animation_message_method(&upload_request(delivery))
        .map_err(|error| format!("build sendAnimation: {error}"))?
        .with_has_spoiler(delivery.spoiler);
    let video = &delivery.video;
    if video.width > 0 && video.height > 0 {
        method = method.with_width(video.width).with_height(video.height);
    }
    if let Some(duration) = clip_duration(video) {
        method = method.with_duration(duration);
    }
    Ok(method)
}

/// What one video job ended with. The message ids become the ticket's result
/// message, which the delivery obligation watcher needs to stay silent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VideoJobOutcome {
    Delivered {
        message_id: Option<i32>,
    },
    /// The optimizer classified the request as forbidden; the refusal was sent.
    Blocked {
        message_id: Option<i32>,
    },
    SkippedPermission,
}

impl VideoJobOutcome {
    #[must_use]
    pub fn result_message_id(self) -> Option<i32> {
        match self {
            Self::Delivered { message_id } | Self::Blocked { message_id } => message_id,
            Self::SkippedPermission => None,
        }
    }
}

pub async fn execute_video_gen_job<Optimizer, Generator, Effects>(
    optimizer: &Optimizer,
    generator: &Generator,
    effects: &Effects,
    params: &VideoGenJobParams,
    job_id: i64,
    vip: bool,
) -> Result<VideoJobOutcome, String>
where
    Optimizer: VideoPromptOptimizer + ?Sized,
    Generator: VideoGenerator + ?Sized,
    Effects: VideoJobEffects + ?Sized,
{
    if !effects.can_send_video(params.chat_id).await {
        return Ok(VideoJobOutcome::SkippedPermission);
    }
    effects
        .signal_progress(params.chat_id, params.message_id)
        .await;
    let requested_orientation = VideoOrientation::parse(&params.orientation);
    let pictures = load_video_pictures(effects, params).await?;
    if !pictures.loaded.is_empty() {
        tracing::info!(
            job_id,
            references = pictures.role == VideoPictureRole::References,
            pictures = pictures.loaded.len(),
            "loaded all video pictures"
        );
    }
    let optimized = optimizer
        .optimize_video_prompt(
            &params.request_text,
            &params.brief,
            VideoPromptTarget {
                sound: params.sound,
                orientation: requested_orientation,
                pictures: pictures
                    .loaded
                    .iter()
                    .map(|picture| picture.description.clone())
                    .collect(),
                picture_role: pictures.role,
            },
        )
        .await?;
    if optimized.nsfw_result == NsfwResult::Forbidden {
        let message_id = effects
            .send_blocked(params.chat_id, params.message_id, params.thread_id)
            .await;
        effects
            .clear_signal(params.chat_id, params.message_id)
            .await;
        return Ok(VideoJobOutcome::Blocked { message_id });
    }
    // A first frame sets the frame unless the user asked for one. Otherwise the optimizer infers
    // it (references do not shape the video), and only portrait differs from the farm's default.
    let from_frames = pictures.role == VideoPictureRole::Frames && !pictures.loaded.is_empty();
    let orientation = if from_frames {
        requested_orientation
    } else {
        requested_orientation
            .or(optimized.orientation)
            .filter(|orientation| *orientation == VideoOrientation::Portrait)
    };
    let mut data_urls = pictures.loaded.into_iter().map(|picture| picture.data_url);
    let render = match pictures.role {
        VideoPictureRole::Frames => VideoRender {
            sound: params.sound,
            steps: params.steps,
            orientation,
            first_frame: data_urls.next(),
            last_frame: data_urls.next(),
            references: Vec::new(),
        },
        VideoPictureRole::References => VideoRender {
            sound: params.sound,
            steps: params.steps,
            orientation,
            references: data_urls.collect(),
            ..VideoRender::default()
        },
    };
    let video = generator
        .generate_video(&optimized.prompt, job_id, &render)
        .await?;
    let adult = optimized.nsfw_result == NsfwResult::Adult;
    let message_id = effects
        .send_video(VideoDelivery {
            chat_id: params.chat_id,
            thread_id: params.thread_id,
            reply_to_message_id: params.message_id,
            caption: build_image_generation_caption(
                video_caption_text(params),
                &params.user_full_name,
                vip,
                adult,
            ),
            video,
            spoiler: adult,
            sound: params.sound,
        })
        .await?;
    effects
        .clear_signal(params.chat_id, params.message_id)
        .await;
    Ok(VideoJobOutcome::Delivered { message_id })
}

/// The pictures of a video with sound and how the video uses them.
#[derive(Default)]
struct VideoPictures {
    role: VideoPictureRole,
    loaded: Vec<LoadedVideoFrame>,
}

pub(crate) const VIDEO_PICTURE_UNAVAILABLE: &str = "video source picture unavailable";

async fn load_video_pictures<Effects>(
    effects: &Effects,
    params: &VideoGenJobParams,
) -> Result<VideoPictures, String>
where
    Effects: VideoJobEffects + ?Sized,
{
    if !params.sound {
        return Ok(VideoPictures::default());
    }
    let (role, sources, limit) = if params.references.is_empty() {
        (VideoPictureRole::Frames, &params.frames, 2)
    } else {
        (
            VideoPictureRole::References,
            &params.references,
            openplotva_media::video::MAX_VIDEO_REFERENCES,
        )
    };
    let mut loaded = Vec::new();
    for (index, source) in sources.iter().take(limit).enumerate() {
        let failure = || format!("{VIDEO_PICTURE_UNAVAILABLE} at position {}", index + 1);
        let mut picture = match effects.load_frame(params, source).await {
            Ok(picture) => picture,
            Err(_) => {
                // Retry only this slot. A stale Telegram handle can be replaced from the file store.
                tracing::warn!(
                    message_id = params.message_id,
                    position = index + 1,
                    "retrying video picture"
                );
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let mut retry = source.clone();
                if !retry.file_unique_id.trim().is_empty() {
                    retry.file_id.clear();
                }
                effects
                    .load_frame(params, &retry)
                    .await
                    .map_err(|_| failure())?
            }
        };
        if role == VideoPictureRole::References {
            fit_video_reference(&mut picture.data_url).ok_or_else(failure)?;
        }
        loaded.push(picture);
    }
    Ok(VideoPictures { role, loaded })
}

/// H3 accepts aspect ratios from 1:4 to 4:1. Center an outlier on the smallest
/// valid canvas so every subject keeps its original pixels and picture number.
fn fit_video_reference(data_url: &mut String) -> Option<()> {
    use base64::Engine as _;

    let (width, height) = data_url_dimensions(data_url)?;
    if width.max(height) > VIDEO_FRAME_MAX_SIDE {
        return None;
    }
    let short_side = width.max(height).div_ceil(4);
    if width.min(height) >= short_side {
        return Some(());
    }
    let base64 = base64::engine::general_purpose::STANDARD;
    let bytes = base64.decode(data_url.split_once(";base64,")?.1).ok()?;
    let image = image::load_from_memory(&bytes).ok()?.to_rgb8();
    let mut canvas = image::RgbImage::new(width.max(short_side), height.max(short_side));
    let x = (canvas.width() - width) / 2;
    let y = (canvas.height() - height) / 2;
    image::imageops::replace(&mut canvas, &image, x.into(), y.into());
    let mut png = std::io::Cursor::new(Vec::new());
    canvas.write_to(&mut png, image::ImageFormat::Png).ok()?;
    *data_url = format!("data:image/png;base64,{}", base64.encode(png.into_inner()));
    Some(())
}

/// Width and height of a `data:image/...;base64,...` picture.
fn data_url_dimensions(data_url: &str) -> Option<(u32, u32)> {
    use base64::Engine as _;

    let (_, payload) = data_url.split_once(";base64,")?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(payload)
        .ok()?;
    image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .ok()?
        .into_dimensions()
        .ok()
        .filter(|(width, height)| *width > 0 && *height > 0)
}

fn video_caption_text(params: &VideoGenJobParams) -> &str {
    [&params.caption, &params.brief, &params.request_text]
        .into_iter()
        .map(|text| text.trim())
        .find(|text| !text.is_empty())
        .unwrap_or_default()
}

/// What one video ticket ended with.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VideoQueuePoll {
    Finished {
        job_id: i64,
        outcome: VideoJobOutcome,
    },
    Failed {
        job_id: i64,
        error: String,
    },
}

/// Runs video tickets that a shared image-queue worker dequeued.
pub trait VideoJobRunner: Send + Sync {
    /// Run one dequeued `VideoGen` ticket to a terminal state. `vip` marks a ticket
    /// from the VIP queue, which gets the VIP caption.
    fn run_video_job<'a>(
        &'a self,
        queue: &'a InMemoryTaskQueue,
        work: TaskQueueWorkItem,
        vip: bool,
        activity_pulse: Option<&'a TelegramActivityPulse>,
    ) -> VideoJobFuture<'a, VideoQueuePoll>;
}

/// The clip pipeline: FastFrames clips and MiniMax-H3 videos with sound.
pub struct VideoPipeline<Optimizer, Generator, Effects> {
    pub optimizer: Optimizer,
    pub generator: Generator,
    pub effects: Effects,
}

impl<Optimizer, Generator, Effects> VideoJobRunner for VideoPipeline<Optimizer, Generator, Effects>
where
    Optimizer: VideoPromptOptimizer,
    Generator: VideoGenerator,
    Effects: VideoJobEffects,
{
    fn run_video_job<'a>(
        &'a self,
        queue: &'a InMemoryTaskQueue,
        work: TaskQueueWorkItem,
        vip: bool,
        activity_pulse: Option<&'a TelegramActivityPulse>,
    ) -> VideoJobFuture<'a, VideoQueuePoll> {
        Box::pin(run_dequeued_video_job(
            queue,
            work,
            vip,
            &self.optimizer,
            &self.generator,
            &self.effects,
            activity_pulse,
        ))
    }
}

/// Run one dequeued video ticket and record its terminal state.
pub async fn run_dequeued_video_job<Optimizer, Generator, Effects>(
    queue: &InMemoryTaskQueue,
    work: TaskQueueWorkItem,
    vip: bool,
    optimizer: &Optimizer,
    generator: &Generator,
    effects: &Effects,
    activity_pulse: Option<&TelegramActivityPulse>,
) -> VideoQueuePoll
where
    Optimizer: VideoPromptOptimizer + ?Sized,
    Generator: VideoGenerator + ?Sized,
    Effects: VideoJobEffects + ?Sized,
{
    let started_at = OffsetDateTime::now_utc();
    let params = match video_gen_job_params_from_payload(&work.job.data) {
        Ok(params) => params,
        Err(error) => {
            let error = error.to_string();
            let _ = queue.fail(work.id, error.clone(), started_at);
            tracing::warn!(job_id = work.id, %error, "video job payload is invalid");
            return VideoQueuePoll::Failed {
                job_id: work.id,
                error,
            };
        }
    };
    let _ = queue.set_execution_started(work.id, started_at);
    let activity = activity_pulse.map(|pulse| {
        pulse.start(
            params.chat_id,
            params.thread_id,
            TelegramActivityAction::UploadVideo,
        )
    });
    let result = execute_video_gen_job(optimizer, generator, effects, &params, work.id, vip).await;
    drop(activity);
    let finished_at = OffsetDateTime::now_utc();
    match result {
        Ok(outcome) => {
            if let Some(message_id) = outcome.result_message_id() {
                let _ = queue.update_job_result_message(work.id, Some(message_id));
            }
            let _ = queue.complete(work.id, finished_at);
            tracing::info!(job_id = work.id, vip, ?outcome, "video job finished");
            VideoQueuePoll::Finished {
                job_id: work.id,
                outcome,
            }
        }
        Err(error) => {
            let _ = queue.fail(work.id, error.clone(), finished_at);
            tracing::warn!(job_id = work.id, vip, %error, "video job failed");
            VideoQueuePoll::Failed {
                job_id: work.id,
                error,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use openplotva_taskman::{IMAGE_REGULAR_QUEUE_NAME, JobType, new_video_gen_job_at};

    use super::*;

    struct FixedOptimizer {
        result: Result<VideoOptimize, String>,
        targets: Mutex<Vec<VideoPromptTarget>>,
    }

    impl FixedOptimizer {
        fn new(result: Result<VideoOptimize, String>) -> Self {
            Self {
                result,
                targets: Mutex::default(),
            }
        }
    }

    impl VideoPromptOptimizer for FixedOptimizer {
        fn optimize_video_prompt<'a>(
            &'a self,
            _request: &'a str,
            _brief: &'a str,
            target: VideoPromptTarget,
        ) -> VideoJobFuture<'a, Result<VideoOptimize, String>> {
            self.targets.lock().expect("targets").push(target);
            let result = self.result.clone();
            Box::pin(async move { result })
        }
    }

    #[derive(Default)]
    struct RecordingGenerator {
        prompts: Mutex<Vec<(String, i64)>>,
        renders: Mutex<Vec<VideoRender>>,
        fail: bool,
    }

    impl VideoGenerator for RecordingGenerator {
        fn generate_video<'a>(
            &'a self,
            prompt: &'a str,
            job_id: i64,
            render: &'a VideoRender,
        ) -> VideoJobFuture<'a, Result<DrawApiVideo, String>> {
            self.prompts
                .lock()
                .expect("prompts")
                .push((prompt.to_owned(), job_id));
            self.renders.lock().expect("renders").push(render.clone());
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    return Err("draw-api provider timeout".to_owned());
                }
                Ok(clip())
            })
        }
    }

    fn clip() -> DrawApiVideo {
        DrawApiVideo {
            bytes: b"mp4".to_vec(),
            mime_type: "video/mp4".to_owned(),
            width: 832,
            height: 480,
            frames: 81,
            fps: 16,
        }
    }

    #[derive(Default)]
    struct RecordingEffects {
        denied: bool,
        missing_frames: bool,
        miss_once: Option<&'static str>,
        events: Mutex<Vec<String>>,
        sent: Mutex<Vec<VideoDelivery>>,
        loaded_frames: Mutex<Vec<String>>,
    }

    impl RecordingEffects {
        fn events(&self) -> Vec<String> {
            self.events.lock().expect("events").clone()
        }
    }

    impl VideoJobEffects for RecordingEffects {
        fn load_frame<'a>(
            &'a self,
            _params: &'a VideoGenJobParams,
            frame: &'a VideoFrameRef,
        ) -> VideoJobFuture<'a, Result<LoadedVideoFrame, String>> {
            let id = frame.file_unique_id.clone();
            let mut attempts = self.loaded_frames.lock().expect("frames");
            let missing = (self.missing_frames && id == "last")
                || (self.miss_once == Some(id.as_str()) && !attempts.contains(&id));
            attempts.push(id.clone());
            Box::pin(async move {
                if missing {
                    return Err("file is gone".to_owned());
                }
                let data_url = match id.strip_prefix("png-") {
                    Some(size) => png_data_url(size),
                    None => format!("data:image/jpeg;base64,{id}"),
                };
                Ok(LoadedVideoFrame {
                    data_url,
                    description: format!("What {id} shows"),
                })
            })
        }

        fn can_send_video<'a>(&'a self, _chat_id: i64) -> VideoJobFuture<'a, bool> {
            let allowed = !self.denied;
            Box::pin(async move { allowed })
        }

        fn signal_progress<'a>(
            &'a self,
            _chat_id: i64,
            _message_id: i32,
        ) -> VideoJobFuture<'a, ()> {
            self.events
                .lock()
                .expect("events")
                .push("progress".to_owned());
            Box::pin(async {})
        }

        fn clear_signal<'a>(&'a self, _chat_id: i64, _message_id: i32) -> VideoJobFuture<'a, ()> {
            self.events.lock().expect("events").push("clear".to_owned());
            Box::pin(async {})
        }

        fn send_blocked<'a>(
            &'a self,
            _chat_id: i64,
            _message_id: i32,
            _thread_id: Option<i32>,
        ) -> VideoJobFuture<'a, Option<i32>> {
            self.events
                .lock()
                .expect("events")
                .push("blocked".to_owned());
            Box::pin(async { Some(BLOCKED_MESSAGE_ID) })
        }

        fn send_video<'a>(
            &'a self,
            delivery: VideoDelivery,
        ) -> VideoJobFuture<'a, Result<Option<i32>, String>> {
            self.events.lock().expect("events").push("video".to_owned());
            self.sent.lock().expect("sent").push(delivery);
            Box::pin(async { Ok(Some(VIDEO_MESSAGE_ID)) })
        }
    }

    const VIDEO_MESSAGE_ID: i32 = 501;
    const BLOCKED_MESSAGE_ID: i32 = 502;

    fn optimized(nsfw_result: NsfwResult) -> FixedOptimizer {
        FixedOptimizer::new(Ok(VideoOptimize {
            prompt: "A grey cat catches a snowflake.".to_owned(),
            nsfw_result,
            orientation: None,
        }))
    }

    fn params() -> VideoGenJobParams {
        VideoGenJobParams {
            chat_id: -100,
            message_id: 42,
            user_id: 7,
            user_full_name: "Alice".to_owned(),
            thread_id: Some(3),
            request_text: "сделай видео: кот ловит снежинку".to_owned(),
            brief: "кот ловит снежинку".to_owned(),
            caption: "Кот и снежинка".to_owned(),
            sound: false,
            steps: 0,
            orientation: String::new(),
            frames: Vec::new(),
            references: Vec::new(),
        }
    }

    /// A real PNG of `"<width>x<height>"` pixels as a data URL.
    fn png_data_url(size: &str) -> String {
        use base64::Engine as _;

        let (width, height) = size.split_once('x').expect("WxH");
        let picture = image::RgbImage::new(
            width.parse().expect("width"),
            height.parse().expect("height"),
        );
        let mut bytes = Vec::new();
        image::DynamicImage::ImageRgb8(picture)
            .write_to(
                &mut std::io::Cursor::new(&mut bytes),
                image::ImageFormat::Png,
            )
            .expect("encode png");
        format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(bytes)
        )
    }

    fn queue_with_job() -> (InMemoryTaskQueue, i64) {
        let queue = InMemoryTaskQueue::new();
        let job_id = queue.assign(
            IMAGE_REGULAR_QUEUE_NAME,
            new_video_gen_job_at(params(), OffsetDateTime::UNIX_EPOCH),
        );
        (queue, job_id)
    }

    async fn run_next(
        queue: &InMemoryTaskQueue,
        optimizer: &FixedOptimizer,
        generator: &RecordingGenerator,
        effects: &RecordingEffects,
    ) -> VideoQueuePoll {
        let work = queue
            .dequeue_matching(
                IMAGE_REGULAR_QUEUE_NAME,
                "image-regular-worker",
                OffsetDateTime::now_utc(),
                |job| job.data.job_type == JobType::VideoGen,
            )
            .expect("queued clip");
        run_dequeued_video_job(queue, work, false, optimizer, generator, effects, None).await
    }

    #[tokio::test]
    async fn a_clip_is_rendered_from_the_optimized_prompt_and_replies_to_the_request() {
        let (queue, job_id) = queue_with_job();
        let generator = RecordingGenerator::default();
        let effects = RecordingEffects::default();

        let poll = run_next(&queue, &optimized(NsfwResult::Safe), &generator, &effects).await;

        assert_eq!(
            poll,
            VideoQueuePoll::Finished {
                job_id,
                outcome: VideoJobOutcome::Delivered {
                    message_id: Some(VIDEO_MESSAGE_ID)
                }
            }
        );
        assert_eq!(
            generator.prompts.lock().expect("prompts").as_slice(),
            [("A grey cat catches a snowflake.".to_owned(), job_id)]
        );
        assert_eq!(effects.events(), ["progress", "video", "clear"]);
        let sent = effects.sent.lock().expect("sent");
        assert_eq!(sent.len(), 1);
        let delivery = &sent[0];
        assert_eq!(
            (
                delivery.chat_id,
                delivery.thread_id,
                delivery.reply_to_message_id
            ),
            (-100, Some(3), 42)
        );
        assert_eq!(delivery.video, clip());
        assert!(!delivery.spoiler);
        assert!(
            delivery
                .caption
                .starts_with("<code>Кот и снежинка</code> \nза авторством <i>Alice</i>\n<a href=\"https://t.me/PlotvoBot?start=donate\">"),
            "{}",
            delivery.caption
        );
        let record = queue.record(job_id).expect("video job");
        assert_eq!(record.status, openplotva_taskman::JobStatus::Completed);
        assert_eq!(record.result_message_id, Some(VIDEO_MESSAGE_ID));
    }

    #[tokio::test]
    async fn a_blocked_request_records_the_refusal_as_the_result_message() {
        let (queue, job_id) = queue_with_job();
        let poll = run_next(
            &queue,
            &optimized(NsfwResult::Forbidden),
            &RecordingGenerator::default(),
            &RecordingEffects::default(),
        )
        .await;

        assert_eq!(
            poll,
            VideoQueuePoll::Finished {
                job_id,
                outcome: VideoJobOutcome::Blocked {
                    message_id: Some(BLOCKED_MESSAGE_ID)
                }
            }
        );
        let record = queue.record(job_id).expect("video job");
        assert_eq!(record.status, openplotva_taskman::JobStatus::Completed);
        assert_eq!(record.result_message_id, Some(BLOCKED_MESSAGE_ID));
    }

    #[tokio::test]
    async fn an_adult_vip_clip_is_sent_under_a_spoiler_with_the_drawing_tags() {
        let effects = RecordingEffects::default();
        let outcome = execute_video_gen_job(
            &optimized(NsfwResult::Adult),
            &RecordingGenerator::default(),
            &effects,
            &params(),
            9,
            true,
        )
        .await;
        assert_eq!(
            outcome,
            Ok(VideoJobOutcome::Delivered {
                message_id: Some(VIDEO_MESSAGE_ID)
            })
        );
        let sent = effects.sent.lock().expect("sent");
        assert!(sent[0].spoiler);
        assert!(sent[0].caption.contains(
            "за авторством <i><a href=\"https://t.me/PlotvoBot?start=vip\">VIP-персоны  👑</a> Alice\n#nsfw 18+</i>"
        ));
    }

    #[test]
    fn a_clip_without_a_dialog_caption_is_titled_by_its_brief() {
        let untitled = VideoGenJobParams {
            caption: " ".to_owned(),
            ..params()
        };
        assert_eq!(video_caption_text(&untitled), "кот ловит снежинку");
    }

    #[tokio::test]
    async fn a_forbidden_request_is_refused_without_rendering() {
        let generator = RecordingGenerator::default();
        let effects = RecordingEffects::default();
        let outcome = execute_video_gen_job(
            &optimized(NsfwResult::Forbidden),
            &generator,
            &effects,
            &params(),
            9,
            false,
        )
        .await;
        assert_eq!(
            outcome,
            Ok(VideoJobOutcome::Blocked {
                message_id: Some(BLOCKED_MESSAGE_ID)
            })
        );
        assert!(generator.prompts.lock().expect("prompts").is_empty());
        assert_eq!(effects.events(), ["progress", "blocked", "clear"]);
    }

    #[tokio::test]
    async fn a_chat_that_forbids_videos_is_skipped() {
        let generator = RecordingGenerator::default();
        let effects = RecordingEffects {
            denied: true,
            ..RecordingEffects::default()
        };
        let outcome = execute_video_gen_job(
            &optimized(NsfwResult::Safe),
            &generator,
            &effects,
            &params(),
            9,
            false,
        )
        .await;
        assert_eq!(outcome, Ok(VideoJobOutcome::SkippedPermission));
        assert!(effects.events().is_empty());
    }

    #[tokio::test]
    async fn optimizer_and_render_failures_fail_the_job_and_keep_the_progress_signal() {
        let (queue, job_id) = queue_with_job();
        let effects = RecordingEffects::default();
        let poll = run_next(
            &queue,
            &FixedOptimizer::new(Err("video prompt optimizer: all attempts failed".to_owned())),
            &RecordingGenerator::default(),
            &effects,
        )
        .await;
        assert_eq!(
            poll,
            VideoQueuePoll::Failed {
                job_id,
                error: "video prompt optimizer: all attempts failed".to_owned()
            }
        );
        assert_eq!(effects.events(), ["progress"]);
        assert_eq!(
            queue.record(job_id).map(|record| record.status),
            Some(openplotva_taskman::JobStatus::Failed)
        );

        let render_failure = execute_video_gen_job(
            &optimized(NsfwResult::Safe),
            &RecordingGenerator {
                fail: true,
                ..RecordingGenerator::default()
            },
            &RecordingEffects::default(),
            &params(),
            9,
            false,
        )
        .await;
        assert_eq!(render_failure, Err("draw-api provider timeout".to_owned()));
    }

    #[test]
    fn the_animation_carries_the_clip_shape_and_spoiler() {
        let method = animation_method(&VideoDelivery {
            chat_id: -100,
            thread_id: Some(3),
            reply_to_message_id: 42,
            caption: "Кот и снежинка".to_owned(),
            video: clip(),
            spoiler: true,
            sound: false,
        })
        .expect("method");
        let debug = format!("{method:?}");
        for expected in [
            "has_spoiler: Some(true)",
            "width: Some(832)",
            "height: Some(480)",
            "duration: Some(5)",
            "message_thread_id: Some(3)",
            "parse_mode: Some(Html)",
        ] {
            assert!(debug.contains(expected), "missing {expected} in {debug}");
        }
    }

    #[test]
    fn a_video_with_sound_goes_out_as_a_streamable_video() {
        let method = video_method(&VideoDelivery {
            chat_id: -100,
            thread_id: None,
            reply_to_message_id: 42,
            caption: "Бабушка и пирожки".to_owned(),
            video: DrawApiVideo {
                frames: 124,
                fps: 24,
                ..clip()
            },
            spoiler: false,
            sound: true,
        })
        .expect("method");
        let debug = format!("{method:?}");
        for expected in [
            "supports_streaming: Some(true)",
            "width: Some(832)",
            "height: Some(480)",
            "duration: Some(5)",
            "parse_mode: Some(Html)",
        ] {
            assert!(debug.contains(expected), "missing {expected} in {debug}");
        }
    }

    #[tokio::test]
    async fn a_video_with_sound_renders_on_the_sound_model_and_is_sent_as_a_video() {
        let generator = RecordingGenerator::default();
        let effects = RecordingEffects::default();
        let outcome = execute_video_gen_job(
            &optimized(NsfwResult::Safe),
            &generator,
            &effects,
            &VideoGenJobParams {
                sound: true,
                ..params()
            },
            9,
            true,
        )
        .await;
        assert!(matches!(outcome, Ok(VideoJobOutcome::Delivered { .. })));
        assert_eq!(
            generator.renders.lock().expect("renders").as_slice(),
            [VideoRender {
                sound: true,
                ..VideoRender::default()
            }]
        );
        let sent = effects.sent.lock().expect("sent");
        assert_eq!(sent.len(), 1);
        assert!(sent[0].sound);
    }

    async fn rendered_orientation(
        requested: &str,
        inferred: Option<VideoOrientation>,
        sound: bool,
    ) -> (VideoPromptTarget, VideoRender) {
        rendered_with(
            &RecordingEffects::default(),
            requested,
            inferred,
            VideoGenJobParams { sound, ..params() },
        )
        .await
    }

    async fn rendered_with(
        effects: &RecordingEffects,
        requested: &str,
        inferred: Option<VideoOrientation>,
        params: VideoGenJobParams,
    ) -> (VideoPromptTarget, VideoRender) {
        let optimizer = FixedOptimizer::new(Ok(VideoOptimize {
            prompt: "A fox runs through snow.".to_owned(),
            nsfw_result: NsfwResult::Safe,
            orientation: inferred,
        }));
        let generator = RecordingGenerator::default();
        execute_video_gen_job(
            &optimizer,
            &generator,
            effects,
            &VideoGenJobParams {
                steps: 4,
                orientation: requested.to_owned(),
                ..params
            },
            9,
            true,
        )
        .await
        .expect("delivered");
        let target = optimizer.targets.lock().expect("targets")[0].clone();
        let render = generator.renders.lock().expect("renders")[0].clone();
        (target, render)
    }

    #[tokio::test]
    async fn the_dialog_frame_wins_and_the_optimizer_fills_it_in_when_the_dialog_gave_none() {
        use VideoOrientation::{Landscape, Portrait};

        let (target, render) = rendered_orientation("portrait", Some(Landscape), true).await;
        assert_eq!(
            target.orientation,
            Some(Portrait),
            "the optimizer composes for it"
        );
        assert_eq!(render.orientation, Some(Portrait));

        let (target, render) = rendered_orientation("", Some(Portrait), true).await;
        assert_eq!(target.orientation, None, "the optimizer infers the frame");
        assert_eq!(render.orientation, Some(Portrait));

        let (_, render) = rendered_orientation("", None, true).await;
        assert_eq!(render.orientation, None, "the farm's landscape default");
        assert_eq!(
            serde_json::to_value(render.options()).expect("options"),
            serde_json::json!({"steps": 4, "size": "480p", "seconds": 10}),
            "a video with sound is ten seconds at 480p"
        );
    }

    #[tokio::test]
    async fn a_silent_clip_sends_no_video_options() {
        let (target, render) =
            rendered_orientation("portrait", Some(VideoOrientation::Portrait), false).await;
        assert!(!target.sound);
        assert_eq!(render.options(), DrawApiVideoOptions::default());
        assert_eq!(
            render.endpoint(),
            crate::image_jobs::AIFARM_DRAW_API_FASTFRAMES_ENDPOINT_NAME
        );
        let portrait_movie = VideoRender {
            sound: true,
            orientation: Some(VideoOrientation::Portrait),
            ..VideoRender::default()
        };
        assert_eq!(
            portrait_movie.options(),
            DrawApiVideoOptions {
                orientation: Some("portrait"),
                ..movie_options()
            }
        );
    }

    fn movie_options() -> DrawApiVideoOptions<'static> {
        DrawApiVideoOptions {
            size: Some(MOVIE_SIZE),
            seconds: Some(MOVIE_SECONDS),
            ..DrawApiVideoOptions::default()
        }
    }

    fn frame(id: &str) -> VideoFrameRef {
        VideoFrameRef {
            file_id: format!("{id}-file"),
            file_unique_id: id.to_owned(),
        }
    }

    #[tokio::test]
    async fn pictures_become_the_first_and_last_frame_and_the_optimizer_sees_them() {
        let effects = RecordingEffects::default();
        let (target, render) = rendered_with(
            &effects,
            "",
            Some(VideoOrientation::Portrait),
            VideoGenJobParams {
                sound: true,
                frames: vec![frame("first"), frame("last")],
                ..params()
            },
        )
        .await;
        assert_eq!(target.pictures, ["What first shows", "What last shows"]);
        assert_eq!(
            render.options(),
            DrawApiVideoOptions {
                steps: Some(4),
                orientation: None,
                image_b64: Some("data:image/jpeg;base64,first"),
                last_image_b64: Some("data:image/jpeg;base64,last"),
                ..movie_options()
            },
            "a picture sets the frame; the optimizer's guess is not sent"
        );

        let (_, render) = rendered_with(
            &effects,
            "landscape",
            None,
            VideoGenJobParams {
                sound: true,
                frames: vec![frame("first")],
                ..params()
            },
        )
        .await;
        assert_eq!(render.orientation, Some(VideoOrientation::Landscape));
        assert_eq!(
            render.first_frame.as_deref(),
            Some("data:image/jpeg;base64,first")
        );
        assert_eq!(render.last_frame, None);
    }

    #[tokio::test]
    async fn references_go_whole_to_draw_api_and_the_optimizer_writes_for_them() {
        let effects = RecordingEffects::default();
        let (target, render) = rendered_with(
            &effects,
            "",
            Some(VideoOrientation::Portrait),
            VideoGenJobParams {
                sound: true,
                references: vec![
                    frame("png-8x8"),
                    frame("png-20x4"),
                    frame("png-4x12"),
                    frame("png-6x6"),
                ],
                ..params()
            },
        )
        .await;
        assert_eq!(
            *effects.loaded_frames.lock().expect("frames"),
            ["png-8x8", "png-20x4", "png-4x12"],
            "draw-api takes three references"
        );
        assert_eq!(target.picture_role, VideoPictureRole::References);
        assert_eq!(
            target.pictures,
            [
                "What png-8x8 shows",
                "What png-20x4 shows",
                "What png-4x12 shows"
            ],
            "a wide picture keeps its slot"
        );
        assert_eq!(
            render.orientation,
            Some(VideoOrientation::Portrait),
            "references do not set the frame; the optimizer's guess is sent"
        );
        let body = serde_json::to_value(render.options()).expect("options");
        assert_eq!(body["reference_b64"].as_array().map(Vec::len), Some(3));
        assert_eq!(body["reference_b64"][0], png_data_url("8x8"));
        assert_eq!(data_url_dimensions(&render.references[1]), Some((20, 5)));
        assert_eq!(body["reference_b64"][2], png_data_url("4x12"));
        assert!(body.get("image_b64").is_none() && body.get("last_image_b64").is_none());
        assert_eq!(body["seconds"], 10);
    }

    #[tokio::test]
    async fn album_video_retries_only_the_missing_picture_without_changing_slots() {
        let effects = RecordingEffects {
            miss_once: Some("png-6x6"),
            ..RecordingEffects::default()
        };
        let (target, render) = rendered_with(
            &effects,
            "",
            None,
            VideoGenJobParams {
                sound: true,
                references: vec![frame("png-4x4"), frame("png-6x6")],
                ..params()
            },
        )
        .await;
        assert_eq!(
            target.pictures,
            ["What png-4x4 shows", "What png-6x6 shows"]
        );
        assert_eq!(
            render.references,
            [png_data_url("4x4"), png_data_url("6x6")]
        );
        assert_eq!(
            *effects.loaded_frames.lock().expect("frames"),
            ["png-4x4", "png-6x6", "png-6x6"]
        );
    }

    #[tokio::test]
    async fn album_video_never_renders_with_missing_references_or_frames() {
        for as_frames in [false, true] {
            let effects = RecordingEffects {
                missing_frames: true,
                ..Default::default()
            };
            let generator = RecordingGenerator::default();
            let optimizer = optimized(NsfwResult::Safe);
            let mut request = VideoGenJobParams {
                sound: true,
                ..params()
            };
            let pictures = vec![frame("png-8x8"), frame("last")];
            if as_frames {
                request.frames = pictures;
            } else {
                request.references = pictures;
            }
            let result =
                execute_video_gen_job(&optimizer, &generator, &effects, &request, 8, true).await;
            assert!(result.is_err());
            assert!(optimizer.targets.lock().expect("targets").is_empty());
            assert!(generator.renders.lock().expect("renders").is_empty());
            assert!(effects.sent.lock().expect("sent").is_empty());
        }
    }

    #[tokio::test]
    async fn a_silent_clip_ignores_pictures() {
        let effects = RecordingEffects::default();
        let (target, render) = rendered_with(
            &effects,
            "",
            None,
            VideoGenJobParams {
                frames: vec![frame("first")],
                ..params()
            },
        )
        .await;
        assert!(target.pictures.is_empty());
        assert_eq!(render.options(), DrawApiVideoOptions::default());
        assert!(effects.loaded_frames.lock().expect("frames").is_empty());
    }

    #[test]
    fn only_farm_side_render_failures_get_a_second_submission() {
        use crate::image_jobs::ImageGenerationError::{Forbidden, Provider};

        for retried in [
            r#"job failed: draw-api status 500: {"detail":"fastframes worker is not running"}"#,
            r#"job failed: draw-api status 503: {"detail":"service unavailable: fastframes is not loaded"}"#,
            "submit draw job: error sending request for url (http://farm.test/v1/jobs)",
        ] {
            assert!(
                video_render_retryable(&Provider(retried.to_owned())),
                "{retried}"
            );
        }
        for final_failure in [
            r#"job failed: draw-api status 400: {"detail":"fastframes needs a prompt"}"#,
            "draw-api provider timeout: inference watchdog expired while waiting to poll draw job video-1",
            "job completed but produced no video",
        ] {
            assert!(
                !video_render_retryable(&Provider(final_failure.to_owned())),
                "{final_failure}"
            );
        }
        assert!(!video_render_retryable(&Forbidden));
    }
}
