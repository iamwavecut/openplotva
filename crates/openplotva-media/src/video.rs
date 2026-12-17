//! Prompt optimizers for text-to-video: FastFrames silent clips and MiniMax-H3 videos with sound.

use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;

use crate::NsfwResult;

pub const VIDEO_OPTIMIZER_PROMPT_NAME: &str = "video/optimizer";
/// MiniMax-H3 prompt (speech, soundscape, music) for videos with sound.
pub const MOVIE_OPTIMIZER_PROMPT_NAME: &str = "video/movie_optimizer";
/// MiniMax-H3 reference prompt for a video with sound that shows pictured subjects in a new scene.
pub const MOVIE_REFERENCE_OPTIMIZER_PROMPT_NAME: &str = "video/movie_reference_optimizer";
pub const MAX_VIDEO_REFERENCES: usize = 3;
pub const VIDEO_OPTIMIZER_TOOL_NAME: &str = "optimize_video_prompt";

/// Frame of a video with sound. FastFrames renders landscape only.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VideoOrientation {
    #[default]
    Landscape,
    Portrait,
}

impl VideoOrientation {
    /// `"landscape"` or `"portrait"`, any case; anything else is `None`.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "landscape" => Some(Self::Landscape),
            "portrait" => Some(Self::Portrait),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Landscape => "landscape",
            Self::Portrait => "portrait",
        }
    }
}

/// How a video with sound uses its pictures.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VideoPictureRole {
    /// The first frame and, with a second picture, the last one.
    #[default]
    Frames,
    /// People, animals, objects or places shown in a new scene.
    References,
}

/// The clip the optimizer writes a prompt for.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct VideoPromptTarget {
    /// A video with sound (MiniMax-H3) instead of a silent clip (FastFrames).
    pub sound: bool,
    /// The frame the dialog asked for; `None` lets the optimizer of a video with sound infer it.
    pub orientation: Option<VideoOrientation>,
    /// What the pictures of a video with sound show, in order.
    pub pictures: Vec<String>,
    pub picture_role: VideoPictureRole,
}

impl VideoPromptTarget {
    /// A video with sound whose pictures are references rather than frames.
    #[must_use]
    pub fn uses_references(&self) -> bool {
        self.sound && !self.pictures.is_empty() && self.picture_role == VideoPictureRole::References
    }

    /// Several pictures may describe one subject. Each source needs its own picture link.
    pub fn decode_prompt(&self, content: &str) -> Result<VideoOptimize, VideoOptimizeError> {
        let result = decode_video_optimize_payload(content)?;
        if self.uses_references()
            && self.pictures.len() > 1
            && result.nsfw_result != NsfwResult::Forbidden
        {
            for index in 1..=self.pictures.len().min(MAX_VIDEO_REFERENCES) {
                if !result.prompt.contains(&format!("<Picture {index}>")) {
                    return Err(VideoOptimizeError::MissingPicture(index));
                }
            }
        }
        Ok(result)
    }
}

/// One optimized clip prompt with the safety verdict for the request.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct VideoOptimize {
    /// English prompt for the video model.
    pub prompt: String,
    pub nsfw_result: NsfwResult,
    /// Frame the prompt was composed for; `None` when the optimizer did not return one.
    pub orientation: Option<VideoOrientation>,
}

#[derive(Debug, Error)]
pub enum VideoOptimizeError {
    #[error("decode video optimizer payload: {0}")]
    Json(#[from] serde_json::Error),
    #[error("video optimizer returned an empty prompt")]
    EmptyPrompt,
    #[error("video optimizer omitted <Picture {0}>")]
    MissingPicture(usize),
}

#[derive(Deserialize)]
struct VideoOptimizePayload {
    #[serde(default)]
    nsfw_result: NsfwResult,
    #[serde(default)]
    prompt: String,
    #[serde(default)]
    orientation: Option<String>,
}

/// FastFrames for a silent clip; MiniMax-H3 for a video with sound, in its reference format when
/// the pictures are references.
fn optimizer_prompt_name(target: &VideoPromptTarget) -> &'static str {
    if target.uses_references() {
        MOVIE_REFERENCE_OPTIMIZER_PROMPT_NAME
    } else if target.sound {
        MOVIE_OPTIMIZER_PROMPT_NAME
    } else {
        VIDEO_OPTIMIZER_PROMPT_NAME
    }
}

pub fn render_video_optimizer_messages(
    request: &str,
    brief: &str,
    target: &VideoPromptTarget,
) -> Result<Vec<openplotva_prompts::PromptMessage>, openplotva_prompts::PromptError> {
    openplotva_prompts::render_messages(
        optimizer_prompt_name(target),
        &video_optimizer_template_data(request, brief, target),
    )
}

pub fn render_video_optimizer_messages_with(
    prompts: &openplotva_prompts::PromptStore,
    request: &str,
    brief: &str,
    target: &VideoPromptTarget,
) -> Result<Vec<openplotva_prompts::PromptMessage>, openplotva_prompts::PromptError> {
    prompts.render_messages(
        optimizer_prompt_name(target),
        &video_optimizer_template_data(request, brief, target),
    )
}

/// The brief is shown only when it adds something to the request. The requested frame and the
/// pictures go to the user message, so the system prompt stays the same for every request.
fn video_optimizer_template_data(request: &str, brief: &str, target: &VideoPromptTarget) -> Value {
    let request = request.trim();
    let brief = brief.trim();
    let (request, brief) = if request.is_empty() {
        (brief, "")
    } else if brief == request {
        (request, "")
    } else {
        (request, brief)
    };
    let frame = target
        .orientation
        .filter(|_| target.sound)
        .map_or("", VideoOrientation::as_str);
    let pictures = if !target.sound {
        Vec::new()
    } else if target.uses_references() {
        reference_lines(&target.pictures)
    } else {
        picture_lines(&target.pictures)
    };
    json!({ "request": request, "brief": brief, "frame": frame, "pictures": pictures })
}

/// "Picture 1, the first frame: …" and, with two pictures, "Picture 2, the last frame: …".
fn picture_lines(pictures: &[String]) -> Vec<String> {
    pictures
        .iter()
        .take(2)
        .enumerate()
        .map(|(index, description)| {
            let role = if index == 0 { "first" } else { "last" };
            format!(
                "Picture {}, the {role} frame: {}",
                index + 1,
                description.split_whitespace().collect::<Vec<_>>().join(" ")
            )
        })
        .collect()
}

/// "Picture 1: …", "Picture 2: …" and "Picture 3: …" for the references of a video with sound.
fn reference_lines(pictures: &[String]) -> Vec<String> {
    pictures
        .iter()
        .take(MAX_VIDEO_REFERENCES)
        .enumerate()
        .map(|(index, description)| {
            format!(
                "Picture {}: {}",
                index + 1,
                description.split_whitespace().collect::<Vec<_>>().join(" ")
            )
        })
        .collect()
}

/// A video with sound also returns its frame, before the prompt written for it.
#[must_use]
pub fn video_optimizer_schema(target: &VideoPromptTarget) -> Value {
    if target.sound {
        let prompt = if target.uses_references() {
            "the six MiniMax-H3 reference sections, 280-450 words in total. Link every supplied picture in subject_definitions with its exact <Picture N> tag."
        } else {
            "the three MiniMax-H3 fields, 120-220 words in total"
        };
        return json!({
            "type": "object",
            "properties": {
                "input": { "type": "string", "description": "the request, copied" },
                "orientation": { "type": "string", "enum": ["landscape", "portrait"] },
                "nsfw_result": { "type": "string", "enum": ["safe", "adult", "forbidden"] },
                "prompt": { "type": "string", "description": prompt }
            },
            "required": ["input", "orientation", "nsfw_result", "prompt"],
            "additionalProperties": false
        });
    }
    json!({
        "type": "object",
        "properties": {
            "input": { "type": "string", "description": "the request, copied" },
            "nsfw_result": { "type": "string", "enum": ["safe", "adult", "forbidden"] },
            "prompt": {
                "type": "string",
                "description": "one English paragraph of 80-120 words for the video model"
            }
        },
        "required": ["input", "nsfw_result", "prompt"],
        "additionalProperties": false
    })
}

pub fn decode_video_optimize_payload(content: &str) -> Result<VideoOptimize, VideoOptimizeError> {
    let payload: VideoOptimizePayload = serde_json::from_str(content.trim())?;
    let prompt = payload.prompt.trim().to_owned();
    if prompt.is_empty() && payload.nsfw_result != NsfwResult::Forbidden {
        return Err(VideoOptimizeError::EmptyPrompt);
    }
    Ok(VideoOptimize {
        prompt,
        nsfw_result: payload.nsfw_result,
        orientation: payload
            .orientation
            .as_deref()
            .and_then(VideoOrientation::parse),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_the_request_and_a_distinct_brief() {
        let messages = render_video_optimizer_messages(
            "@plotva_bot сделай видео: корги на сёрфе",
            "A corgi surfing a wave at sunset",
            &VideoPromptTarget::default(),
        )
        .expect("render");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, "system");
        assert!(messages[0].content.contains("FastFrames"));
        assert!(messages[0].content.contains("\"First ... Then ...\""));
        assert_eq!(messages[1].role, "user");
        assert_eq!(
            messages[1].content,
            "Request: @plotva_bot сделай видео: корги на сёрфе\nBrief from the conversation: A corgi surfing a wave at sunset"
        );
    }

    #[test]
    fn a_video_with_sound_renders_the_minimax_h3_prompt() {
        let messages = render_video_optimizer_messages(
            "бабушка зовёт внука есть пирожки",
            "Grandma calls her grandson to eat pies",
            &VideoPromptTarget {
                sound: true,
                ..VideoPromptTarget::default()
            },
        )
        .expect("render");

        assert_eq!(messages.len(), 2);
        assert!(messages[0].content.contains("MiniMax-H3"));
        assert!(
            messages[0]
                .content
                .contains("integrated_multimodal_description")
        );
        assert!(messages[0].content.contains("non_diegetic_music"));
        assert_eq!(
            messages[1].content,
            "Request: бабушка зовёт внука есть пирожки\nBrief from the conversation: Grandma calls her grandson to eat pies"
        );
    }

    #[test]
    fn the_requested_frame_goes_to_the_user_message_of_a_video_with_sound_only() {
        let target = |sound| VideoPromptTarget {
            sound,
            orientation: Some(VideoOrientation::Portrait),
            ..VideoPromptTarget::default()
        };
        let movie = render_video_optimizer_messages("кот на крыше", "", &target(true))
            .expect("render a video with sound");
        assert_eq!(movie[1].content, "Request: кот на крыше\nFrame: portrait");
        let inferred = render_video_optimizer_messages(
            "кот на крыше",
            "",
            &VideoPromptTarget {
                sound: true,
                ..VideoPromptTarget::default()
            },
        )
        .expect("render without a frame");
        assert_eq!(
            inferred[0].content, movie[0].content,
            "the system prompt does not change"
        );
        assert_eq!(inferred[1].content, "Request: кот на крыше");
        let clip = render_video_optimizer_messages("кот на крыше", "", &target(false))
            .expect("render a silent clip");
        assert_eq!(clip[1].content, "Request: кот на крыше");
    }

    #[test]
    fn the_pictures_of_a_video_with_sound_follow_the_request_as_first_and_last_frame() {
        let pictures = vec![
            "Рыжий кот\nсидит на подоконнике.".to_owned(),
            "Кот спит на диване.".to_owned(),
        ];
        let movie = render_video_optimizer_messages(
            "оживи: кот перебирается на диван",
            "",
            &VideoPromptTarget {
                sound: true,
                pictures: pictures.clone(),
                ..VideoPromptTarget::default()
            },
        )
        .expect("render a video from pictures");
        assert_eq!(
            movie[1].content,
            "Request: оживи: кот перебирается на диван\nPicture 1, the first frame: Рыжий кот сидит на подоконнике.\nPicture 2, the last frame: Кот спит на диване."
        );
        let clip = render_video_optimizer_messages(
            "оживи: кот перебирается на диван",
            "",
            &VideoPromptTarget {
                pictures,
                ..VideoPromptTarget::default()
            },
        )
        .expect("render a silent clip");
        assert_eq!(clip[1].content, "Request: оживи: кот перебирается на диван");
    }

    #[test]
    fn reference_pictures_get_the_reference_prompt_and_numbered_lines() {
        let target = VideoPromptTarget {
            sound: true,
            pictures: vec![
                "Рыжий кот\nс белой грудкой.".to_owned(),
                "Пожилая женщина в платке.".to_owned(),
                "Деревенская кухня.".to_owned(),
                "Лишняя картинка.".to_owned(),
            ],
            picture_role: VideoPictureRole::References,
            orientation: Some(VideoOrientation::Portrait),
        };
        let messages = render_video_optimizer_messages("бабушка кормит этого кота", "", &target)
            .expect("render a video from references");
        assert!(messages[0].content.contains("subject_definitions"));
        assert!(messages[0].content.contains("[reference generation]"));
        assert_eq!(
            messages[1].content,
            "Request: бабушка кормит этого кота\nFrame: portrait\nPicture 1: Рыжий кот с белой грудкой.\nPicture 2: Пожилая женщина в платке.\nPicture 3: Деревенская кухня."
        );
        assert!(
            video_optimizer_schema(&target)["properties"]["prompt"]["description"]
                .as_str()
                .is_some_and(|description| description.contains("six"))
        );

        let text_only = VideoPromptTarget {
            pictures: Vec::new(),
            ..target.clone()
        };
        assert!(!text_only.uses_references());
        let messages = render_video_optimizer_messages("кот", "", &text_only).expect("render");
        assert!(
            messages[0]
                .content
                .contains("integrated_multimodal_description"),
            "without pictures the reference role changes nothing"
        );
        let silent = VideoPromptTarget {
            sound: false,
            ..target
        };
        let messages = render_video_optimizer_messages("кот", "", &silent).expect("render");
        assert!(messages[0].content.contains("FastFrames"));
        assert_eq!(messages[1].content, "Request: кот");
    }

    #[test]
    fn only_videos_with_sound_ask_the_optimizer_for_a_frame() {
        let movie = VideoPromptTarget {
            sound: true,
            ..VideoPromptTarget::default()
        };
        assert_eq!(
            video_optimizer_schema(&movie)["required"],
            json!(["input", "orientation", "nsfw_result", "prompt"])
        );
        assert!(
            video_optimizer_schema(&VideoPromptTarget::default())["properties"]["orientation"]
                .is_null()
        );
    }

    #[test]
    fn a_brief_equal_to_the_request_or_alone_is_shown_once() {
        for (request, brief) in [("кот и снег", "кот и снег"), ("", "кот и снег")]
        {
            let messages =
                render_video_optimizer_messages(request, brief, &VideoPromptTarget::default())
                    .expect("render");
            assert_eq!(messages[1].content, "Request: кот и снег");
        }
    }

    #[test]
    fn decodes_the_prompt_and_verdict() {
        let decoded = decode_video_optimize_payload(
            r#"{"input": "кот", "nsfw_result": "safe", "prompt": " A grey cat yawns. "}"#,
        )
        .expect("decode");
        assert_eq!(
            decoded,
            VideoOptimize {
                prompt: "A grey cat yawns.".to_owned(),
                nsfw_result: NsfwResult::Safe,
                orientation: None,
            }
        );
        let vertical = decode_video_optimize_payload(
            r#"{"input": "кот для сторис", "orientation": "Portrait", "nsfw_result": "safe", "prompt": "A cat."}"#,
        )
        .expect("decode a video with sound");
        assert_eq!(vertical.orientation, Some(VideoOrientation::Portrait));
        let odd = decode_video_optimize_payload(r#"{"orientation": "square", "prompt": "A cat."}"#)
            .expect("decode an unknown frame");
        assert_eq!(odd.orientation, None);

        let unknown = decode_video_optimize_payload(r#"{"prompt": "Rain on a window."}"#)
            .expect("decode without a verdict");
        assert_eq!(unknown.nsfw_result, NsfwResult::Adult);
    }

    #[test]
    fn an_empty_prompt_is_an_error_unless_the_request_is_forbidden() {
        assert!(matches!(
            decode_video_optimize_payload(r#"{"nsfw_result": "safe", "prompt": " "}"#),
            Err(VideoOptimizeError::EmptyPrompt)
        ));
        let blocked = decode_video_optimize_payload(r#"{"nsfw_result": "forbidden"}"#)
            .expect("forbidden decodes");
        assert_eq!(blocked.nsfw_result, NsfwResult::Forbidden);
        assert!(decode_video_optimize_payload("not json").is_err());
    }
}
