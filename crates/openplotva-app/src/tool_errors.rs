//! Turns failures behind the dialog tools into errors the model can act on.
//!
//! Every error says what happened and why, and what to do next. Raw provider and database text
//! goes to the log: it can hold internal addresses, and the model cannot use it.

use std::fmt::Display;

use openplotva_dialog::{ToolContext, ToolError, ToolResult, ToolboxError};

use crate::{
    deepseek::DeepSeekError, history_summary::HistorySummaryInputError,
    history_summary::HistorySummaryServiceError, serper::SerperError, vision::VisionDescribeError,
    youtube::YouTubeSummaryError, youtube_farm::YouTubeFarmError,
};

const LISTED_MEDIA_HANDLES: usize = 12;

/// The runtime does not have the service behind this tool.
pub(crate) fn unavailable(code: impl Into<String>, what: &str) -> ToolResult {
    ToolResult::failed(ToolError::permanent(
        code,
        format!("{what} is switched off on the bot's side, so the request was not carried out."),
        "Do not call this tool again in this turn. Tell the user that this function is not available now, and help in another way if you can.",
    ))
}

/// A fault of the bot's own services, not of the request.
pub(crate) fn internal_fault(
    code: impl Into<String>,
    what: &str,
    error: &dyn Display,
) -> ToolResult {
    let code = code.into();
    let detail = error.to_string();
    tracing::warn!(code, error = %detail, "dialog tool failed");
    let cause = if is_timeout(&detail) {
        "a service on the bot's side did not answer in time"
    } else {
        "a service on the bot's side failed"
    };
    ToolResult::failed(ToolError::permanent(
        code,
        format!("{what}: {cause}. The request itself is fine."),
        "Do not repeat this call in this turn. Use another tool if it can do the job. Otherwise tell the user that this is a technical fault on the bot's side, not a mistake in the request, and that it is worth asking again later.",
    ))
}

pub(crate) fn web_search(query: &str, error: &ToolboxError) -> ToolResult {
    match error.downcast_ref::<DeepSeekError>() {
        Some(DeepSeekError::InvalidQuery) => {
            return ToolResult::failed(ToolError::retryable(
                "web_search_query_too_long",
                format!(
                    "Nothing was searched: the query has {} characters, and the search service accepts 1 to 128.",
                    query.chars().count()
                ),
                "Call web_search again with a shorter query that keeps only the key words. Split a question with several parts into separate searches.",
            ));
        }
        Some(DeepSeekError::Status(status)) if status.as_u16() == 429 => {
            tracing::warn!(%error, "web search is rate limited");
            return ToolResult::failed(ToolError::permanent(
                "web_search_rate_limited",
                "Nothing was searched: the search service accepts no more requests from the bot right now.",
                "Do not search again in this turn. Say that the current data could not be checked; do not present what you remember as checked.",
            ));
        }
        _ => {}
    }
    if matches!(
        error.downcast_ref::<SerperError>(),
        Some(SerperError::EmptySearchResult)
    ) {
        return ToolResult::failed(ToolError::retryable(
            "web_search_no_results",
            "The search found no pages for this query.",
            "Call web_search again with other words or in another language. If it still finds nothing, tell the user so.",
        ));
    }
    internal_fault("web_search_failed", "Nothing was searched", error)
}

pub(crate) fn crawl_url(url: &str, error: &ToolboxError) -> ToolResult {
    let host = url::Url::parse(url)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .unwrap_or_else(|| "the site".to_owned());
    const FIND_ELSEWHERE: &str = "Do not open this address again in this turn. Use web_search to find the same information on another page. If the user needs exactly this page, tell them the cause and ask them to paste its text.";
    let Some(error) = error.downcast_ref::<SerperError>() else {
        return internal_fault("crawl_url_failed", "The page was not opened", error);
    };
    ToolResult::failed(match error {
        SerperError::EmptyUrl | SerperError::InvalidUrl(_) => ToolError::retryable(
            "crawl_url_invalid",
            format!("The page was not opened: {url:?} is not a full public http or https address."),
            "Call crawl_url again with the full address, copied from the dialog or from search results. If there is no such address, use web_search.",
        ),
        SerperError::HostLookup => ToolError::retryable(
            "crawl_url_host_not_found",
            format!(
                "The page was not opened: no site answers to the name {host}. The address is misspelled, or the site no longer exists."
            ),
            "Check the address against the user's message and call crawl_url with the corrected one, or find the page with web_search. Otherwise tell the user that there is no site at this address.",
        ),
        SerperError::NonPublicAddress => ToolError::permanent(
            "crawl_url_not_public",
            format!(
                "The page was not opened: {host} leads to a private or local network address. The bot opens only sites on the public internet."
            ),
            "Do not open this address again. Tell the user that the bot cannot reach it, and ask them to paste the text they need.",
        ),
        SerperError::CrawlTimeout { seconds } => ToolError::permanent(
            "crawl_url_timeout",
            format!(
                "{host} did not send the page within {seconds} seconds: the site is slow or overloaded."
            ),
            FIND_ELSEWHERE,
        ),
        SerperError::CrawlStatus(status @ (401 | 402 | 403 | 451)) => ToolError::permanent(
            "crawl_url_access_denied",
            format!(
                "{host} refused to show the page to the bot (HTTP {status}). The page can exist and open in a browser: the site blocks automated readers, needs a sign-in or a subscription, or closes the page for this region."
            ),
            FIND_ELSEWHERE,
        ),
        SerperError::CrawlStatus(status @ (404 | 410)) => ToolError::retryable(
            "crawl_url_page_not_found",
            format!(
                "{host} has no page at this address (HTTP {status}): the page was moved or removed, or the address is wrong."
            ),
            "If you shortened or guessed the address, call crawl_url with the exact one. Otherwise look for the page with web_search, or tell the user that the page no longer exists.",
        ),
        SerperError::CrawlStatus(429) => ToolError::permanent(
            "crawl_url_rate_limited",
            format!("{host} accepts no more requests from the bot right now (HTTP 429)."),
            FIND_ELSEWHERE,
        ),
        SerperError::CrawlStatus(status) if *status >= 500 => ToolError::permanent(
            "crawl_url_site_error",
            format!("{host} itself is failing (HTTP {status}). The address can be right."),
            FIND_ELSEWHERE,
        ),
        SerperError::CrawlStatus(status) => ToolError::permanent(
            "crawl_url_http_error",
            format!("{host} answered with HTTP {status} instead of the page."),
            FIND_ELSEWHERE,
        ),
        SerperError::Redirects(detail) => ToolError::permanent(
            "crawl_url_redirect_failed",
            format!(
                "{host} keeps redirecting to other addresses and never shows the page ({detail})."
            ),
            FIND_ELSEWHERE,
        ),
        SerperError::PageTooLarge => ToolError::permanent(
            "crawl_url_page_too_large",
            "The page is larger than 2 MB, which is the most the bot reads.",
            FIND_ELSEWHERE,
        ),
        SerperError::NotText(_) => ToolError::permanent(
            "crawl_url_not_text",
            "The address holds something other than readable text: a picture, a PDF or another file, or a page in an old text encoding.",
            "Do not open this address again. If the user needs the file read, ask them to send the file itself to the chat. Otherwise use web_search.",
        ),
        SerperError::EmptyPage => ToolError::permanent(
            "crawl_url_empty_page",
            format!(
                "{host} sent a page without any text: the site probably builds it with scripts that the bot does not run."
            ),
            FIND_ELSEWHERE,
        ),
        SerperError::Request(detail) | SerperError::ReadResponseBody(detail) => {
            tracing::warn!(error = %detail, "crawl connection failed");
            ToolError::permanent(
                "crawl_url_connection_failed",
                format!(
                    "The bot could not load the page from {host}: the site is down or drops connections from the bot's server."
                ),
                FIND_ELSEWHERE,
            )
        }
        SerperError::EmptySearchQuery
        | SerperError::EmptySearchResult
        | SerperError::HttpClient(_)
        | SerperError::ParseSearchUrl(_)
        | SerperError::Message(_) => {
            return internal_fault("crawl_url_failed", "The page was not opened", error);
        }
    })
}

pub(crate) fn youtube_summary(video: &str, error: &ToolboxError) -> ToolResult {
    let Some(error) = error.downcast_ref::<YouTubeSummaryError>() else {
        return internal_fault("youtube_summary_failed", "The video was not read", error);
    };
    ToolResult::failed(match error {
        YouTubeSummaryError::InvalidVideoIdentifier => ToolError::retryable(
            "youtube_video_invalid",
            format!("{video:?} is neither a YouTube link nor an 11-character video ID."),
            "Call youtube_summary again with the YouTube link copied from the dialog. This tool does not read videos on other sites: use crawl_url for their pages, and understand_media for a video sent to the chat.",
        ),
        YouTubeSummaryError::Farm(YouTubeFarmError::Refused { code, message }) => {
            match youtube_refusal(code, message) {
                Some(refusal) => refusal,
                None => {
                    return internal_fault(
                        "youtube_summary_failed",
                        "The video was not read",
                        error,
                    );
                }
            }
        }
        YouTubeSummaryError::Farm(YouTubeFarmError::Unreachable(_))
        | YouTubeSummaryError::MissingGoogleAiKey
        | YouTubeSummaryError::Prompt(_)
        | YouTubeSummaryError::Http(_)
        | YouTubeSummaryError::Decode(_) => {
            return internal_fault("youtube_summary_failed", "The video was not read", error);
        }
    })
}

/// Refusals of the farm's `youtube-api`; `message` is YouTube's own explanation.
fn youtube_refusal(code: &str, message: &str) -> Option<ToolError> {
    const OFFER_SEARCH: &str = "Do not call youtube_summary for this video again. Tell the user this cause, and do not guess what the video says. You can look for articles or descriptions of it with web_search.";
    const YOUTUBE_REFUSES_BOT: &str = "Do not call the YouTube tools again in this turn: YouTube will refuse again. Do not say that the video has no subtitles or does not exist. Tell the user that YouTube does not let the bot in right now and that it is worth trying in an hour. You can use web_search instead.";
    Some(match code {
        "bot_check" => ToolError::permanent(
            "youtube_blocked_bot",
            "YouTube refused the bot: it wants a sign-in to prove that the request does not come from a program. The video itself is most likely fine.",
            YOUTUBE_REFUSES_BOT,
        ),
        "rate_limited" => ToolError::permanent(
            "youtube_rate_limited",
            "YouTube refused the bot: too many requests came from it. The video itself is most likely fine.",
            YOUTUBE_REFUSES_BOT,
        ),
        "private" => ToolError::permanent(
            "youtube_video_private",
            "The video is private: only people invited by its author can watch it.",
            OFFER_SEARCH,
        ),
        "members_only" => ToolError::permanent(
            "youtube_members_only",
            "The video is open only to paying members of the channel. The bot has no YouTube account.",
            OFFER_SEARCH,
        ),
        "age_restricted" => ToolError::permanent(
            "youtube_age_restricted",
            "YouTube shows this video only after a sign-in that confirms the viewer's age. The bot has no YouTube account.",
            OFFER_SEARCH,
        ),
        "region_blocked" => ToolError::permanent(
            "youtube_region_blocked",
            "The author closed this video for the country the bot connects from. Users in other countries can have access.",
            OFFER_SEARCH,
        ),
        "unavailable" | "not_started" => ToolError::permanent(
            "youtube_video_unavailable",
            format!("YouTube does not play this video. Its explanation: {message:?}."),
            OFFER_SEARCH,
        ),
        "timeout" | "busy" => ToolError::permanent(
            "youtube_timeout",
            "YouTube did not answer in time. The video itself is most likely fine.",
            "Do not call the YouTube tools again in this turn. Tell the user that YouTube answers slowly now and that the request can be repeated in a few minutes.",
        ),
        _ => return None,
    })
}

pub(crate) fn youtube_search(error: &ToolboxError) -> ToolResult {
    if let Some(YouTubeSummaryError::Farm(YouTubeFarmError::Refused { code, message })) =
        error.downcast_ref::<YouTubeSummaryError>()
        && let Some(refusal) = youtube_refusal(code, message)
    {
        return ToolResult::failed(refusal);
    }
    internal_fault("youtube_search_failed", "YouTube was not searched", error)
}

pub(crate) fn youtube_search_empty(query: &str) -> ToolResult {
    ToolResult::failed(ToolError::retryable(
        "youtube_search_empty",
        format!("YouTube found no videos for {query:?}."),
        "Call youtube_search again with fewer or other words. If that finds nothing either, tell the user so and do not make up links.",
    ))
}

pub(crate) fn chat_history_summary(error: &ToolboxError) -> ToolResult {
    match error.downcast_ref::<HistorySummaryServiceError>() {
        Some(HistorySummaryServiceError::Since(_)) => ToolResult::failed(ToolError::retryable(
            "chat_history_summary_since_invalid",
            "No summary was made: the since argument is not a date and time in RFC 3339 form.",
            "Call chat_history_summary again with since written like 2026-01-31T18:00:00Z, or use the hours or message_count window instead.",
        )),
        Some(HistorySummaryServiceError::Input(HistorySummaryInputError::NoMessages)) => {
            ToolResult::failed(ToolError::retryable(
                "chat_history_summary_no_messages",
                "The bot has no stored messages of this chat for the requested period.",
                "Call chat_history_summary again with a longer period, or tell the user that there was nothing to summarise in this period.",
            ))
        }
        _ => internal_fault(
            "chat_history_summary_failed",
            "The summary was not made",
            error,
        ),
    }
}

pub(crate) fn understand_media(
    context: &ToolContext,
    file_id: &str,
    error: &ToolboxError,
) -> ToolResult {
    const SEND_AGAIN: &str =
        "Do not call understand_media for this file again. Ask the user to send the file again.";
    let Some(error) = error.downcast_ref::<VisionDescribeError>() else {
        return internal_fault("understand_media_failed", "The file was not read", error);
    };
    ToolResult::failed(match error {
        VisionDescribeError::NotFound | VisionDescribeError::EmptyFileId => {
            media_not_found("media_ref_not_found", context, file_id)
        }
        VisionDescribeError::UnsupportedMedia { kind, mime_type } => ToolError::permanent(
            "unsupported_media",
            format!(
                "The bot cannot look at or listen to this file: it is a {} of type {}. The bot reads pictures, videos, animations, voice messages, audio and stickers, except vector-animated ones.",
                or_unknown(kind),
                or_unknown(mime_type)
            ),
            "Do not call understand_media for this file again. Tell the user which types the bot reads. A table, a PDF or another document can be opened with run_python by its file_id.",
        ),
        VisionDescribeError::DownloadUnavailable => media_too_large(),
        VisionDescribeError::EmptyFileUniqueId | VisionDescribeError::EmptyLatestFileId => {
            ToolError::permanent(
                "invalid_media_reference",
                "The bot's record of this file is incomplete, so the bot cannot download it from Telegram.",
                SEND_AGAIN,
            )
        }
        VisionDescribeError::CaptionPending => ToolError::permanent(
            "media_still_processing",
            "The bot is already recognising this file, and the result is not ready yet.",
            "Do not guess what the file shows. Tell the user that the file is still being processed, and ask them to repeat the request in a minute.",
        ),
        VisionDescribeError::EmptyCaption => ToolError::permanent(
            "understand_media_no_description",
            "The recogniser looked at the file but gave no usable description.",
            "Do not guess what the file shows. Tell the user that the file could not be recognised, and ask what it shows.",
        ),
        VisionDescribeError::Caption { message } if message.contains("AV1 video") => {
            ToolError::permanent(
                "unsupported_video_codec",
                "The picture track of this video is stored in the AV1 format, which the bot's recogniser cannot decode.",
                "Do not call understand_media for this file again. Tell the user that the bot cannot see this video because of its AV1 format, and ask for a screenshot or for a copy in the usual H.264 format.",
            )
        }
        VisionDescribeError::Caption { message } if message.contains("unsupported image data") => {
            ToolError::permanent(
                "unsupported_media",
                "The bot cannot look at this file: it is not a picture the bot can decode. Most often it is a vector-animated sticker.",
                "Do not call understand_media for this file again. Tell the user that the bot does not see animated stickers, and ask for a screenshot or an ordinary picture.",
            )
        }
        VisionDescribeError::Storage { .. } | VisionDescribeError::Caption { .. } => {
            return internal_fault("understand_media_failed", "The file was not read", error);
        }
    })
}

/// The bot can send files of any size it receives, but downloads at most 20 MB.
pub(crate) fn media_too_large() -> ToolError {
    ToolError::permanent(
        "understand_media_download_unavailable",
        "The file is larger than 20 MB. Telegram does not let bots download larger files, so the bot cannot see or hear it.",
        "Do not call understand_media for this file again. Tell the user about the 20 MB limit, and ask for a shorter or compressed copy, a screenshot, or a quote of the part that matters.",
    )
}

pub(crate) fn media_not_found(
    code: impl Into<String>,
    context: &ToolContext,
    file_id: &str,
) -> ToolError {
    let handles = media_handles(context, |_| true);
    let reason = format!("The dialog has no file with file_id {file_id:?}.");
    if handles.is_empty() {
        return ToolError::permanent(
            code,
            format!("{reason} It shows no other files either."),
            "Do not invent a file_id. If the user points at an earlier message, read it with get_messages. Otherwise ask the user to send the file again or to reply to the message that has it.",
        );
    }
    ToolError::retryable(
        code,
        format!(
            "{reason} Files the dialog shows, newest first: {}.",
            handles.join(", ")
        ),
        "If one of these is the file the user means, call the same tool again with exactly that file_id. If not, do not guess: ask the user to send the file again or to reply to the message that has it.",
    )
}

/// The reference a generation was given does not name a picture of this dialog.
pub(crate) fn picture_not_found(
    code: impl Into<String>,
    context: &ToolContext,
    id: &str,
) -> ToolError {
    let written = id.trim();
    let known_other_kind = context
        .image_reference_ids
        .keys()
        .any(|handle| handle == written);
    let cause = if known_other_kind {
        format!("{written:?} in file_ids is not a picture, and only pictures can be used here.")
    } else if written.chars().all(|ch| !ch.is_alphanumeric()) {
        format!(
            "file_ids arrived broken: its first value is {written:?}. file_ids must be a list of strings, one file_id in each."
        )
    } else {
        format!("The dialog has no picture with file_id {written:?}.")
    };
    let handles = media_handles(context, |handle| handle.contains("_image_"));
    if handles.is_empty() {
        return ToolError::permanent(
            code,
            format!("Not started. {cause} The dialog shows no pictures."),
            "Do not invent a file_id. If the user points at an earlier message, read it with get_messages. Otherwise ask the user to send the picture or to reply to the message that has it.",
        );
    }
    ToolError::retryable(
        code,
        format!(
            "Not started. {cause} Pictures the dialog shows, newest first: {}.",
            handles.join(", ")
        ),
        "Call the same tool again with the file_ids of the pictures the user means, copied exactly from this list. If none of them fits, ask the user to send the picture.",
    )
}

/// Message-scoped handles the model can pass, newest message first.
fn media_handles(context: &ToolContext, wanted: impl Fn(&str) -> bool) -> Vec<&str> {
    let mut handles = context
        .image_reference_ids
        .keys()
        .map(String::as_str)
        .filter(|handle| wanted(handle))
        .collect::<Vec<_>>();
    handles.sort_by_key(|handle| std::cmp::Reverse(handle_message_id(handle)));
    handles.truncate(LISTED_MEDIA_HANDLES);
    handles
}

fn handle_message_id(handle: &str) -> i64 {
    handle
        .strip_prefix("message_")
        .and_then(|rest| rest.split('_').next())
        .and_then(|id| id.parse().ok())
        .unwrap_or_default()
}

/// Why speech recognition gave no transcript, in the words of the other recognition notes.
pub(crate) fn transcript_failure(detail: &str) -> &'static str {
    let detail = detail.to_ascii_lowercase();
    if detail.contains("failed to decode audio") {
        "звуковую дорожку не удалось декодировать: её нет в файле или она в неподдерживаемом формате"
    } else if detail.contains("file is too big") || detail.contains("exceeds 20 mib") {
        "файл превышает лимит Telegram Bot API (20 МБ)"
    } else if is_timeout(&detail) {
        "распознавание речи не успело закончиться"
    } else {
        "сбой распознавания речи на стороне бота"
    }
}

pub(crate) fn is_timeout(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    [
        "timed out",
        "timeout",
        "deadline",
        "did not complete within",
    ]
    .iter()
    .any(|marker| detail.contains(marker))
}

fn or_unknown(value: &str) -> &str {
    match value.trim() {
        "" => "unknown",
        value => value,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn error(result: ToolResult) -> ToolError {
        assert_eq!(result.status, openplotva_dialog::TOOL_RESULT_STATUS_FAILED);
        let error = result.error.expect("a failure carries its error");
        assert!(!error.code.is_empty());
        assert!(!error.reason.is_empty(), "{}", error.code);
        assert!(!error.next_step.is_empty(), "{}", error.code);
        error
    }

    fn crawl(error_value: SerperError) -> ToolError {
        error(crawl_url(
            "https://example.test/page",
            &(Box::new(error_value) as ToolboxError),
        ))
    }

    #[test]
    fn a_vector_sticker_is_named_as_such_and_not_as_a_fault() {
        let error: ToolboxError = Box::new(VisionDescribeError::Caption {
            message: "build vision data URL: unsupported image data".to_owned(),
        });
        let error = understand_media(&ToolContext::default(), "message_1_sticker_1", &error)
            .error
            .expect("failure");
        assert_eq!(error.code, "unsupported_media");
        assert!(error.reason.contains("vector-animated"), "{}", error.reason);
    }

    #[test]
    fn a_refused_page_is_told_apart_from_a_missing_one() {
        let refused = crawl(SerperError::CrawlStatus(403));
        assert_eq!(refused.code, "crawl_url_access_denied");
        assert!(refused.reason.contains("example.test"));
        assert!(refused.reason.contains("403"));
        assert!(refused.next_step.contains("web_search"));
        assert!(!refused.retryable);

        let missing = crawl(SerperError::CrawlStatus(404));
        assert_eq!(missing.code, "crawl_url_page_not_found");
        assert!(missing.retryable, "a corrected address can work");

        let down = crawl(SerperError::CrawlStatus(503));
        assert_eq!(down.code, "crawl_url_site_error");
        assert!(!down.retryable, "the same address gives the same result");
    }

    #[test]
    fn every_crawl_failure_has_its_own_code() {
        let failures = [
            SerperError::EmptyUrl,
            SerperError::HostLookup,
            SerperError::NonPublicAddress,
            SerperError::CrawlTimeout { seconds: 15 },
            SerperError::CrawlStatus(403),
            SerperError::CrawlStatus(404),
            SerperError::CrawlStatus(429),
            SerperError::CrawlStatus(418),
            SerperError::CrawlStatus(500),
            SerperError::Redirects("crawl exceeded 5 redirects"),
            SerperError::PageTooLarge,
            SerperError::NotText("page is not UTF-8 text"),
            SerperError::EmptyPage,
        ];
        let total = failures.len();
        let codes = failures
            .into_iter()
            .map(|failure| crawl(failure).code)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(codes.len(), total, "{codes:?}");
    }

    #[test]
    fn internal_addresses_stay_out_of_the_models_error() {
        let failure = error(internal_fault(
            "understand_media_failed",
            "The file was not read",
            &"error sending request for url (http://10.0.0.7:8090/v1/jobs)",
        ));
        let shown = format!("{} {}", failure.reason, failure.next_step);
        assert!(!shown.contains("10.0.0.7"), "{shown}");
        assert!(!shown.contains("http"), "{shown}");
        assert!(!failure.retryable);

        let slow = error(internal_fault(
            "web_search_failed",
            "Nothing was searched",
            &"DeepSeek search timed out",
        ));
        assert!(slow.reason.contains("did not answer in time"));
    }

    #[test]
    fn youtubes_bot_check_is_not_reported_as_missing_subtitles() {
        let youtube = |failure: YouTubeSummaryError| {
            error(youtube_summary(
                "https://youtu.be/jNQXAC9IVRw",
                &(Box::new(failure) as ToolboxError),
            ))
        };
        let refused = |code: &str, message: &str| {
            youtube(YouTubeSummaryError::Farm(YouTubeFarmError::Refused {
                code: code.to_owned(),
                message: message.to_owned(),
            }))
        };
        let blocked = refused("bot_check", "Sign in to confirm you’re not a bot.");
        assert_eq!(blocked.code, "youtube_blocked_bot");
        assert!(!blocked.retryable);
        assert!(
            blocked
                .next_step
                .contains("Do not say that the video has no subtitles")
        );
        let removed = refused("unavailable", "Video unavailable");
        assert_eq!(removed.code, "youtube_video_unavailable");
        assert!(removed.reason.contains("Video unavailable"));
        assert_eq!(
            refused("failed", "KeyError in extractor").code,
            "youtube_summary_failed"
        );
        let unreachable = youtube(YouTubeSummaryError::Farm(YouTubeFarmError::Unreachable(
            "http://10.0.0.1 refused".to_owned(),
        )));
        assert_eq!(unreachable.code, "youtube_summary_failed");
        assert!(!unreachable.reason.contains("10.0.0.1"));
        assert!(youtube(YouTubeSummaryError::InvalidVideoIdentifier).retryable);
    }

    fn dialog_with_files() -> ToolContext {
        ToolContext {
            image_reference_ids: BTreeMap::from([
                ("message_9_image_1".to_owned(), "photo-9".to_owned()),
                ("message_100_video_1".to_owned(), "video-100".to_owned()),
                ("message_101_image_1".to_owned(), "photo-101".to_owned()),
            ]),
            ..ToolContext::default()
        }
    }

    #[test]
    fn an_unknown_file_reference_lists_the_files_the_model_can_use() {
        let not_found = |context: &ToolContext| {
            error(understand_media(
                context,
                "message_5_image_1",
                &(Box::new(VisionDescribeError::NotFound) as ToolboxError),
            ))
        };
        let listed = not_found(&dialog_with_files());
        assert_eq!(listed.code, "media_ref_not_found");
        assert!(listed.reason.contains("message_5_image_1"));
        assert!(
            listed
                .reason
                .contains("message_101_image_1, message_100_video_1, message_9_image_1"),
            "newest first: {}",
            listed.reason
        );
        assert!(listed.retryable);

        let none = not_found(&ToolContext::default());
        assert_eq!(none.code, "media_ref_not_found");
        assert!(!none.retryable, "nothing to choose from");
        assert!(none.next_step.contains("ask the user"));
    }

    #[test]
    fn a_wrong_picture_reference_says_what_is_wrong_with_it() {
        let context = dialog_with_files();
        let video = picture_not_found("draw_image_source_invalid", &context, "message_100_video_1");
        assert!(video.reason.contains("is not a picture"));
        assert!(!video.reason.contains("message_100_video_1,"));

        let broken = picture_not_found("draw_image_source_invalid", &context, "[");
        assert!(broken.reason.contains("arrived broken"));
        assert!(
            broken
                .reason
                .contains("message_101_image_1, message_9_image_1")
        );
        assert!(broken.retryable);

        let unknown = picture_not_found("draw_image_source_invalid", &context, "message_5_image_1");
        assert!(unknown.reason.contains("no picture with file_id"));
    }

    #[test]
    fn a_long_search_query_names_the_limit() {
        let query = "к".repeat(150);
        let failure = error(web_search(
            &query,
            &(Box::new(DeepSeekError::InvalidQuery) as ToolboxError),
        ));
        assert_eq!(failure.code, "web_search_query_too_long");
        assert!(failure.reason.contains("150"));
        assert!(failure.reason.contains("128"));
        assert!(failure.retryable);
    }
}
