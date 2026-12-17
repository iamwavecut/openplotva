//! Provider-neutral dispatch of one parsed tool step to the dialog toolbox.
//!
//! Pure trait dispatch plus argument mapping: invalid or missing arguments
//! come back as failed tool results the model can react to; only toolbox
//! transport failures surface as errors.

use openplotva_core::ChatMessageMeta;

use crate::{
    DialogToolbox, DrawRequest, HistorySearchRequest, HistorySummaryRequest, PythonRunRequest,
    RatesRequest, STEP_CANCEL_DRAWING, STEP_CHAT_HISTORY_SUMMARY, STEP_CRAWL_URL,
    STEP_CURRENCY_RATES, STEP_DRAW_IMAGE, STEP_GENERATE_SONG, STEP_HISTORY_SEARCH, STEP_MAKE_MOVIE,
    STEP_MAKE_VIDEO, STEP_QUEUE_STATUS, STEP_RUN_PYTHON, STEP_TRANSLATE_TEXT,
    STEP_UNDERSTAND_MEDIA, STEP_WEB_SEARCH, STEP_YOUTUBE_SEARCH, STEP_YOUTUBE_SUMMARY, SongRequest,
    ToolContext, ToolError, ToolResult, ToolStep, ToolboxError, VideoRequest, VisionRequest,
    YouTubeRequest,
};

/// Longest explicit draw request, in words, that is shown as the caption unchanged.
pub const VERBATIM_DRAW_CAPTION_MAX_WORDS: usize = 10;

/// Caption for a short explicit draw request: the user's own words, unchanged.
///
/// Longer requests return `None`; the model writes a concise caption for them.
#[must_use]
pub fn verbatim_draw_caption(meta: &ChatMessageMeta) -> Option<String> {
    let request = crate::sanitize_tool_text(&meta.draw_request);
    let words = request.split_whitespace().count();
    (words > 0 && words <= VERBATIM_DRAW_CAPTION_MAX_WORDS).then_some(request)
}

/// Caption for a short explicit clip request such as `!видео кот`: the user's own words,
/// unchanged, by the same rule as drawings.
#[must_use]
pub fn verbatim_video_caption(meta: &ChatMessageMeta) -> Option<String> {
    if meta.requested_tool != STEP_MAKE_VIDEO && meta.requested_tool != STEP_MAKE_MOVIE {
        return None;
    }
    verbatim_draw_caption(meta)
}

/// Dispatch one tool step to the toolbox.
pub async fn dispatch_dialog_tool(
    toolbox: &dyn DialogToolbox,
    meta: &ToolContext,
    step: &ToolStep,
) -> Result<ToolResult, ToolboxError> {
    if matches!(step.step.as_str(), STEP_DRAW_IMAGE | "draw_api")
        && crate::sanitize_tool_text(&step.caption).is_empty()
        && verbatim_draw_caption(&meta.message_meta).is_none()
    {
        return Ok(ToolResult::failed(ToolError::retryable(
            "image_caption_required",
            "The picture was not started: the caption argument is empty.",
            "Retry with a nonempty caption describing the requested image in the user's language. Remove the bot address and the request to draw. Keep generation instructions in prompt.",
        )));
    }
    match step.step.as_str() {
        "draw_api" | "get_messages" | "get_user_status" | "get_job_status" | "memory_search"
        | "memory_manage" => toolbox.agent_tool(meta.clone(), step.clone()).await,

        STEP_HISTORY_SEARCH if step.author_id != 0 => {
            toolbox.agent_tool(meta.clone(), step.clone()).await
        }
        STEP_DRAW_IMAGE => {
            if step.prompt.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "draw_image_prompt_empty",
                    "The picture was not started: the prompt argument is empty.",
                    "Call draw_image again with a prompt that describes the picture the user asked for. If it is unclear what to draw, ask the user.",
                )));
            }
            toolbox
                .draw_image(DrawRequest {
                    context: meta.clone(),
                    prompt: step.prompt.clone(),
                    caption: step.caption.clone(),
                    file_ids: step.file_ids.clone(),
                    album_selection: step.album_selection.clone(),
                    negative_prompt: step.negative_prompt.clone(),
                    aspect_ratio: step.aspect_ratio.clone(),
                    seed: step.seed.clone(),
                })
                .await
        }
        STEP_GENERATE_SONG => {
            // Small dialog models sometimes call the tool with no topic at all
            // (observed live: input {"step": "generate_song"}) and then narrate
            // a phantom success over the failure. The user's own message is a
            // perfectly good topic, so fall back to it like web_search does.
            let topic = non_empty_or(&step.topic, &meta.message_text);
            if topic.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "generate_song_topic_empty",
                    "The song was not started: the topic argument is empty, and the user's message has no text to use instead.",
                    "Call generate_song again with the topic and the wishes the user stated. If they stated none, ask what the song should be about.",
                )));
            }
            toolbox
                .generate_song(SongRequest {
                    context: meta.clone(),
                    topic,
                })
                .await
        }
        STEP_MAKE_VIDEO | STEP_MAKE_MOVIE => {
            let movie = step.step == STEP_MAKE_MOVIE;
            let prompt = non_empty_or(&step.prompt, &meta.message_text);
            if prompt.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    if movie {
                        "make_movie_prompt_empty"
                    } else {
                        "make_video_prompt_empty"
                    },
                    "The video was not started: the prompt argument is empty, and the user's message has no text to use instead.",
                    "Call the tool again with a prompt that says who or what the video shows and what happens. If the user did not say, ask them.",
                )));
            }
            if crate::sanitize_tool_text(&step.caption).is_empty()
                && verbatim_video_caption(&meta.message_meta).is_none()
            {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "video_caption_required",
                    "The video was not started: the caption argument is empty.",
                    "Retry with a nonempty caption naming the requested clip in the user's language. Remove the bot address and the request to make a video. Keep generation instructions in prompt.",
                )));
            }
            let request = VideoRequest {
                context: meta.clone(),
                prompt,
                caption: step.caption.clone(),
                quality: step.quality.trim().to_lowercase(),
                orientation: step.orientation.trim().to_lowercase(),
                file_ids: step.file_ids.clone(),
                album_selection: step.album_selection.clone(),
            };
            if movie {
                toolbox.make_movie(request).await
            } else {
                toolbox.make_video(request).await
            }
        }
        STEP_UNDERSTAND_MEDIA => {
            let Some(file_id) = vision_tool_file_id(&step.file_id, meta) else {
                return Ok(ToolResult::failed(understand_media_file_empty(
                    &meta.message_meta,
                )));
            };
            toolbox
                .understand_media(VisionRequest {
                    context: meta.clone(),
                    file_id,
                })
                .await
        }
        STEP_CURRENCY_RATES => {
            toolbox
                .currency_rates(RatesRequest {
                    context: meta.clone(),
                    pairs: step.pairs.clone(),
                })
                .await
        }
        STEP_WEB_SEARCH => {
            let query = non_empty_or(&step.query, &meta.message_text);
            if query.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "web_search_query_empty",
                    "Nothing was searched: the query argument is empty, and the user's message has no text to use instead.",
                    "Call web_search again with a query. If it is unclear what to look for, ask the user.",
                )));
            }
            toolbox.web_search(query).await
        }
        STEP_CRAWL_URL => {
            if step.url.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "crawl_url_url_empty",
                    "No page was opened: the url argument is empty.",
                    "Call crawl_url again with the full address in the url argument, copied from the dialog or from search results. If there is no address, use web_search instead.",
                )));
            }
            toolbox.crawl_url(step.url.clone()).await
        }
        STEP_YOUTUBE_SUMMARY => {
            if step.video.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "youtube_summary_video_empty",
                    "No video was read: the video argument is empty.",
                    "Call youtube_summary again with the YouTube link in the video argument. If the dialog has no link, ask the user for it.",
                )));
            }
            toolbox
                .youtube_summary(YouTubeRequest {
                    video: step.video.clone(),
                    comments: step.comments,
                })
                .await
        }
        STEP_YOUTUBE_SEARCH => {
            let query = step.query.trim();
            if query.is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "youtube_search_query_empty",
                    "Nothing was searched: the query argument is empty.",
                    "Call youtube_search again with the words to look for in the query argument.",
                )));
            }
            toolbox.youtube_search(query.to_owned()).await
        }
        STEP_QUEUE_STATUS => toolbox.queue_status(meta.user_id).await,
        STEP_CANCEL_DRAWING => toolbox.cancel_drawing(meta.user_id, meta.chat_id).await,
        STEP_TRANSLATE_TEXT => {
            if step.text.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "translate_text_empty",
                    "Nothing was translated: the text argument is empty.",
                    "Call translate_text again with the source text in the text argument, or translate it yourself.",
                )));
            }
            let target_lang = non_empty_or(&step.target_lang, "ru");
            toolbox.translate_text(step.text.clone(), target_lang).await
        }
        STEP_CHAT_HISTORY_SUMMARY => {
            toolbox
                .chat_history_summary(HistorySummaryRequest {
                    context: meta.clone(),
                    window: step.window.clone(),
                    hours: step.hours,
                    message_count: step.message_count,
                    since: step.since.clone(),
                    scope: step.scope.clone(),
                })
                .await
        }
        STEP_HISTORY_SEARCH => {
            if step.query.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "history_search_query_empty",
                    "The chat history was not searched: the query argument is empty.",
                    "Call history_search again with a few keywords from the messages you need, or with author_id to find messages of one person.",
                )));
            }
            toolbox
                .history_search(HistorySearchRequest {
                    context: meta.clone(),
                    query: step.query.clone(),
                })
                .await
        }
        STEP_RUN_PYTHON => {
            if step.code.trim().is_empty() {
                return Ok(ToolResult::failed(ToolError::retryable(
                    "run_python_code_empty",
                    "No script ran: the code argument is empty or missing.",
                    "Call run_python again with the complete script in the code argument.",
                )));
            }
            toolbox
                .run_python(PythonRunRequest {
                    context: meta.clone(),
                    code: step.code.clone(),
                    file_ids: step
                        .file_ids
                        .iter()
                        .map(|file_id| resolve_reference_id(file_id, meta))
                        .filter(|file_id| !file_id.is_empty())
                        .collect(),
                    send_files: step
                        .send_files
                        .iter()
                        .map(|path| path.trim().to_owned())
                        .filter(|path| !path.is_empty())
                        .collect(),
                    caption: step.caption.trim().to_owned(),
                    withhold_delivery: false,
                })
                .await
        }
        other => Ok(ToolResult::failed(ToolError::permanent(
            "unsupported_tool",
            format!("There is no tool named {other:?}."),
            "Use one of the tools offered in this dialog, or answer without a tool.",
        ))),
    }
}

/// Map a dialog-scoped media handle to its stored reference.
fn resolve_reference_id(file_id: &str, meta: &ToolContext) -> String {
    let normalized = file_id.trim().replace("\\_", "_");
    meta.image_reference_ids
        .get(&normalized)
        .cloned()
        .unwrap_or(normalized)
}

/// Resolve an explicit handle, or the single media attachment on the trigger.
fn vision_tool_file_id(file_id: &str, meta: &ToolContext) -> Option<String> {
    if !file_id.trim().is_empty() {
        return Some(resolve_reference_id(file_id, meta));
    }
    single_current_media_file_id(&meta.message_meta)
}

fn single_current_media_file_id(meta: &ChatMessageMeta) -> Option<String> {
    let mut files = current_media_file_ids(meta);
    let file_id = files.next()?;
    files.next().is_none().then(|| file_id.to_owned())
}

fn current_media_file_ids(meta: &ChatMessageMeta) -> impl Iterator<Item = &str> {
    meta.attachments
        .iter()
        .filter(|attachment| {
            matches!(
                attachment.kind.trim().to_ascii_lowercase().as_str(),
                "image"
                    | "video"
                    | "animation"
                    | "video_note"
                    | "voice"
                    | "audio"
                    | "sticker"
                    | "document"
            )
        })
        .map(|attachment| attachment.file_unique_id.trim())
        .filter(|file_id| !file_id.is_empty())
}

fn understand_media_file_empty(meta: &ChatMessageMeta) -> ToolError {
    let files = current_media_file_ids(meta).count();
    ToolError::retryable(
        "understand_media_file_empty",
        if files == 0 {
            "No media was read: the file_id argument is empty, and the current message has no attachment.".to_owned()
        } else {
            format!(
                "No media was read: the file_id argument is empty, and the current message has {files} attachments, so it is unclear which one to read."
            )
        },
        "Call understand_media again with the file_id of the attachment the user means, copied from the dialog. If the dialog shows no such attachment, ask the user to send the file again or to reply to the message that has it.",
    )
}

fn non_empty_or(value: &str, fallback: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        fallback.trim().to_owned()
    } else {
        value.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    use super::*;
    use crate::{DialogToolbox, SongRequest, ToolResult, ToolboxFuture};

    /// The dispatch path with a mock toolbox never actually suspends.
    fn poll_ready<T>(future: impl Future<Output = T>) -> T {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("dispatch future suspended in a sync test"),
        }
    }

    #[derive(Default)]
    struct TopicRecorder {
        topics: Mutex<Vec<String>>,
    }

    impl DialogToolbox for TopicRecorder {
        fn generate_song<'a>(&'a self, req: SongRequest) -> ToolboxFuture<'a> {
            self.topics.lock().expect("recorder lock").push(req.topic);
            Box::pin(async {
                Ok(ToolResult::failed(ToolError::permanent(
                    "test_sink",
                    "recorded",
                    "none",
                )))
            })
        }
    }

    #[derive(Default)]
    struct ImageRecorder(Mutex<Vec<(String, String)>>);

    impl DialogToolbox for ImageRecorder {
        fn draw_image<'a>(&'a self, req: DrawRequest) -> ToolboxFuture<'a> {
            self.0
                .lock()
                .expect("images")
                .push((req.prompt, req.caption));
            Box::pin(async { Ok(ToolResult::default()) })
        }

        fn agent_tool<'a>(&'a self, _: ToolContext, step: ToolStep) -> ToolboxFuture<'a> {
            self.0
                .lock()
                .expect("images")
                .push((step.prompt, step.caption));
            Box::pin(async { Ok(ToolResult::default()) })
        }
    }

    #[test]
    fn image_dispatch_requires_a_separate_caption_before_generation() {
        let toolbox = ImageRecorder::default();
        let meta = ToolContext {
            message_text: "Плотва, нарисуй собаквака".to_owned(),
            ..ToolContext::default()
        };
        for tool in [STEP_DRAW_IMAGE, "draw_api"] {
            for caption in [
                "",
                "  ",
                "<tool_call>private generation instructions</tool_call>",
            ] {
                let result = poll_ready(dispatch_dialog_tool(
                    &toolbox,
                    &meta,
                    &ToolStep {
                        step: tool.to_owned(),
                        prompt: "A dog-frog hybrid, cinematic lighting".to_owned(),
                        caption: caption.to_owned(),
                        ..ToolStep::default()
                    },
                ))
                .expect("image dispatch");
                assert_eq!(
                    result.error.expect("missing caption").code,
                    "image_caption_required"
                );
            }
        }
        assert!(toolbox.0.lock().expect("images").is_empty());
        for tool in [STEP_DRAW_IMAGE, "draw_api"] {
            poll_ready(dispatch_dialog_tool(
                &toolbox,
                &meta,
                &ToolStep {
                    step: tool.to_owned(),
                    prompt: "A dog-frog hybrid, cinematic lighting".to_owned(),
                    caption: "Собака-квака".to_owned(),
                    ..ToolStep::default()
                },
            ))
            .expect("corrected image dispatch");
        }
        assert_eq!(
            *toolbox.0.lock().expect("images"),
            vec![
                (
                    "A dog-frog hybrid, cinematic lighting".to_owned(),
                    "Собака-квака".to_owned()
                );
                2
            ]
        );
    }

    fn draw_request_meta(request: &str) -> ChatMessageMeta {
        ChatMessageMeta {
            draw_request: request.to_owned(),
            ..ChatMessageMeta::default()
        }
    }

    #[test]
    fn verbatim_draw_caption_keeps_requests_up_to_ten_words() {
        for (request, expected) in [
            ("собаквака", Some("собаквака")),
            ("  кот   в сапогах  ", Some("кот   в сапогах")),
            (
                "раз два три четыре пять шесть семь восемь девять десять",
                Some("раз два три четыре пять шесть семь восемь девять десять"),
            ),
            (
                "раз два три четыре пять шесть семь восемь девять десять одиннадцать",
                None,
            ),
            ("   ", None),
            ("", None),
        ] {
            assert_eq!(
                verbatim_draw_caption(&draw_request_meta(request)).as_deref(),
                expected,
                "{request:?}"
            );
        }
    }

    #[test]
    fn short_explicit_draw_request_does_not_need_a_model_caption() {
        let toolbox = ImageRecorder::default();
        let meta = ToolContext {
            message_text: "Плотва, нарисуй собаквака".to_owned(),
            message_meta: draw_request_meta("собаквака"),
            ..ToolContext::default()
        };
        for tool in [STEP_DRAW_IMAGE, "draw_api"] {
            let result = poll_ready(dispatch_dialog_tool(
                &toolbox,
                &meta,
                &ToolStep {
                    step: tool.to_owned(),
                    prompt: "A dog-frog hybrid, cinematic lighting".to_owned(),
                    ..ToolStep::default()
                },
            ))
            .expect("image dispatch");
            assert!(result.error.is_none(), "{tool}: {:?}", result.error);
        }
        assert_eq!(toolbox.0.lock().expect("images").len(), 2);
    }

    #[derive(Default)]
    struct MediaRecorder(Mutex<Vec<String>>);

    impl DialogToolbox for MediaRecorder {
        fn understand_media<'a>(&'a self, req: VisionRequest) -> ToolboxFuture<'a> {
            self.0.lock().expect("media").push(req.file_id);
            Box::pin(async { Ok(ToolResult::default()) })
        }
    }

    #[test]
    fn media_dispatch_resolves_previous_message_handles_without_guessing() {
        use openplotva_core::ChatAttachment;
        let attachments = ["voice", "image", "audio", "video"]
            .into_iter()
            .map(|kind| ChatAttachment {
                kind: kind.to_owned(),
                file_unique_id: format!("stable-{kind}"),
                ..ChatAttachment::default()
            })
            .collect();
        let input = crate::DialogInput {
            history: vec![crate::HistoryMessage {
                message_id: 77,
                meta: ChatMessageMeta {
                    attachments,
                    ..ChatMessageMeta::default()
                },
                ..crate::HistoryMessage::default()
            }],
            ..crate::DialogInput::default()
        };
        let meta = crate::dialog_tool_context(&input);
        let toolbox = MediaRecorder::default();
        for reference in [
            "message_77_voice_1",
            "message_77_audio_1",
            "message_77_image_1",
            "message\\_77\\_video\\_2",
            "message_78_voice_1",
        ] {
            poll_ready(dispatch_dialog_tool(
                &toolbox,
                &meta,
                &ToolStep {
                    step: STEP_UNDERSTAND_MEDIA.to_owned(),
                    file_id: reference.to_owned(),
                    ..ToolStep::default()
                },
            ))
            .expect("media dispatch");
        }
        assert_eq!(
            *toolbox.0.lock().expect("media"),
            [
                "stable-voice",
                "stable-audio",
                "stable-image",
                "stable-video",
                "message_78_voice_1"
            ]
        );
        assert_eq!(meta.image_attachments.len(), 1);
    }

    #[test]
    fn omitted_media_reference_requires_one_current_attachment() {
        let voice = openplotva_core::ChatAttachment {
            kind: "voice".to_owned(),
            file_unique_id: "stable-voice".to_owned(),
            ..openplotva_core::ChatAttachment::default()
        };
        let mut meta = ChatMessageMeta {
            attachments: vec![voice.clone()],
            ..ChatMessageMeta::default()
        };
        assert_eq!(
            single_current_media_file_id(&meta).as_deref(),
            Some("stable-voice")
        );
        meta.attachments.push(voice);
        assert_eq!(single_current_media_file_id(&meta), None);
        assert_eq!(
            single_current_media_file_id(&ChatMessageMeta::default()),
            None
        );
    }

    #[test]
    fn generate_song_falls_back_to_the_message_text() {
        let toolbox = TopicRecorder::default();
        let meta = ToolContext {
            message_text: "напиши драмнбейс трек про колобка".to_owned(),
            ..ToolContext::default()
        };
        let step = ToolStep {
            step: STEP_GENERATE_SONG.to_owned(),
            ..ToolStep::default()
        };
        poll_ready(dispatch_dialog_tool(&toolbox, &meta, &step)).expect("dispatch");
        assert_eq!(
            toolbox.topics.lock().expect("recorder lock").as_slice(),
            ["напиши драмнбейс трек про колобка"]
        );
    }

    #[test]
    fn generate_song_still_fails_with_no_topic_anywhere() {
        let toolbox = TopicRecorder::default();
        let result = poll_ready(dispatch_dialog_tool(
            &toolbox,
            &ToolContext::default(),
            &ToolStep {
                step: STEP_GENERATE_SONG.to_owned(),
                ..ToolStep::default()
            },
        ))
        .expect("dispatch");
        assert_eq!(
            result.error.as_ref().map(|e| e.code.as_str()),
            Some("generate_song_topic_empty")
        );
        assert!(toolbox.topics.lock().expect("recorder lock").is_empty());
    }

    #[derive(Default)]
    struct VideoRecorder(Mutex<Vec<(String, String)>>);

    impl DialogToolbox for VideoRecorder {
        fn make_video<'a>(&'a self, req: VideoRequest) -> ToolboxFuture<'a> {
            self.0
                .lock()
                .expect("videos")
                .push((req.prompt, req.caption));
            Box::pin(async { Ok(ToolResult::default()) })
        }
    }

    #[derive(Default)]
    struct MovieRecorder(Mutex<Vec<(&'static str, String, String, String)>>);

    impl DialogToolbox for MovieRecorder {
        fn make_video<'a>(&'a self, req: VideoRequest) -> ToolboxFuture<'a> {
            self.0.lock().expect("movies").push((
                STEP_MAKE_VIDEO,
                req.prompt,
                req.quality,
                req.orientation,
            ));
            Box::pin(async { Ok(ToolResult::default()) })
        }

        fn make_movie<'a>(&'a self, req: VideoRequest) -> ToolboxFuture<'a> {
            self.0.lock().expect("movies").push((
                STEP_MAKE_MOVIE,
                req.prompt,
                req.quality,
                req.orientation,
            ));
            Box::pin(async { Ok(ToolResult::default()) })
        }
    }

    #[test]
    fn both_video_tools_pass_the_brief_quality_and_orientation() {
        let toolbox = MovieRecorder::default();
        let meta = ToolContext {
            message_text: "сгенерируй видео: бабушка печёт пирожки".to_owned(),
            ..ToolContext::default()
        };
        for (tool, quality, orientation) in [
            (STEP_MAKE_MOVIE, "", ""),
            (STEP_MAKE_MOVIE, " High ", " Portrait "),
            (STEP_MAKE_VIDEO, "high", "portrait"),
        ] {
            poll_ready(dispatch_dialog_tool(
                &toolbox,
                &meta,
                &ToolStep {
                    step: tool.to_owned(),
                    prompt: "Grandma bakes pies".to_owned(),
                    caption: "Бабушка и пирожки".to_owned(),
                    quality: quality.to_owned(),
                    orientation: orientation.to_owned(),
                    ..ToolStep::default()
                },
            ))
            .expect("dispatch");
        }
        let brief = || "Grandma bakes pies".to_owned();
        assert_eq!(
            toolbox.0.lock().expect("movies").as_slice(),
            [
                (STEP_MAKE_MOVIE, brief(), String::new(), String::new()),
                (
                    STEP_MAKE_MOVIE,
                    brief(),
                    "high".to_owned(),
                    "portrait".to_owned()
                ),
                (
                    STEP_MAKE_VIDEO,
                    brief(),
                    "high".to_owned(),
                    "portrait".to_owned()
                ),
            ]
        );
        let empty = poll_ready(dispatch_dialog_tool(
            &toolbox,
            &ToolContext::default(),
            &ToolStep {
                step: STEP_MAKE_MOVIE.to_owned(),
                caption: "Бабушка".to_owned(),
                ..ToolStep::default()
            },
        ))
        .expect("dispatch");
        assert_eq!(
            empty.error.as_ref().map(|e| e.code.as_str()),
            Some("make_movie_prompt_empty")
        );
    }

    #[test]
    fn make_video_passes_the_brief_and_falls_back_to_the_message_text() {
        let toolbox = VideoRecorder::default();
        let meta = ToolContext {
            message_text: "сделай видео как кот ловит снежинку".to_owned(),
            ..ToolContext::default()
        };
        for step in [
            ToolStep {
                step: STEP_MAKE_VIDEO.to_owned(),
                prompt: "A grey cat catches a snowflake".to_owned(),
                caption: "Кот и снежинка".to_owned(),
                ..ToolStep::default()
            },
            ToolStep {
                step: STEP_MAKE_VIDEO.to_owned(),
                caption: "Кот ловит снежинку".to_owned(),
                ..ToolStep::default()
            },
        ] {
            poll_ready(dispatch_dialog_tool(&toolbox, &meta, &step)).expect("dispatch");
        }
        assert_eq!(
            toolbox.0.lock().expect("videos").as_slice(),
            [
                (
                    "A grey cat catches a snowflake".to_owned(),
                    "Кот и снежинка".to_owned()
                ),
                (
                    "сделай видео как кот ловит снежинку".to_owned(),
                    "Кот ловит снежинку".to_owned()
                ),
            ]
        );

        let untitled = poll_ready(dispatch_dialog_tool(
            &toolbox,
            &meta,
            &ToolStep {
                step: STEP_MAKE_VIDEO.to_owned(),
                prompt: "A grey cat catches a snowflake".to_owned(),
                ..ToolStep::default()
            },
        ))
        .expect("dispatch");
        assert_eq!(
            untitled.error.as_ref().map(|e| e.code.as_str()),
            Some("video_caption_required")
        );

        let shortcut = ToolContext {
            message_meta: ChatMessageMeta {
                requested_tool: STEP_MAKE_VIDEO.to_owned(),
                draw_request: "кот ловит снежинку".to_owned(),
                ..ChatMessageMeta::default()
            },
            ..meta.clone()
        };
        poll_ready(dispatch_dialog_tool(
            &toolbox,
            &shortcut,
            &ToolStep {
                step: STEP_MAKE_VIDEO.to_owned(),
                prompt: "A grey cat catches a snowflake".to_owned(),
                ..ToolStep::default()
            },
        ))
        .expect("dispatch");
        assert_eq!(toolbox.0.lock().expect("videos").len(), 3);
        assert_eq!(
            verbatim_video_caption(&shortcut.message_meta).as_deref(),
            Some("кот ловит снежинку")
        );
        assert_eq!(
            verbatim_video_caption(&draw_request_meta("кот ловит снежинку")),
            None,
            "a drawing shortcut does not title a clip"
        );

        let empty = poll_ready(dispatch_dialog_tool(
            &toolbox,
            &ToolContext::default(),
            &ToolStep {
                step: STEP_MAKE_VIDEO.to_owned(),
                ..ToolStep::default()
            },
        ))
        .expect("dispatch");
        assert_eq!(
            empty.error.as_ref().map(|e| e.code.as_str()),
            Some("make_video_prompt_empty")
        );
    }
}
