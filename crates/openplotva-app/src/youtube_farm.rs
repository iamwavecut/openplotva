//! Client of the farm's `youtube-api`, which reads YouTube through yt-dlp.
//!
//! YouTube asks the bot server's address to sign in, so the bot does not call
//! YouTube itself.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose};
use openplotva_llm::aifarm::{
    DiscoveryInvocation, DiscoveryJobEnvelope, DiscoveryJobRequest, decode_discovery_body,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use thiserror::Error;
use time::OffsetDateTime;

const SERVICE_NAME: &str = "youtube-api";
/// Time the service may spend on one video, speech recognition included. With
/// the summary it has to fit into a dialog turn.
const VIDEO_BUDGET: Duration = Duration::from_secs(40);
const SEARCH_BUDGET: Duration = Duration::from_secs(20);
const STATUS_BUDGET: Duration = Duration::from_secs(10);
const CAPACITY_WAIT: Duration = Duration::from_secs(5);
/// Transfer and queueing on top of the service's own budget.
const TRANSPORT_RESERVE: Duration = Duration::from_secs(5);
const COMMENT_COUNT: u32 = 10;
const SEARCH_RESULTS: u32 = 5;

#[derive(Debug, Error)]
pub enum YouTubeFarmError {
    /// The service answered that it cannot read the video; `message` holds YouTube's words.
    #[error("youtube-api refused ({code}): {message}")]
    Refused { code: String, message: String },
    /// No usable answer from the service.
    #[error("youtube-api is unreachable: {0}")]
    Unreachable(String),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeVideo {
    pub video_id: String,
    pub url: String,
    pub title: String,
    pub channel: String,
    /// `YYYY-MM-DD`.
    pub published: Option<String>,
    pub duration_seconds: Option<f64>,
    pub language: Option<String>,
    pub live_status: Option<String>,
    #[serde(default)]
    pub age_limit: i32,
    pub view_count: Option<i64>,
    pub like_count: Option<i64>,
    pub comment_count: Option<i64>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub chapters: Vec<YouTubeChapter>,
    pub comments: Option<Vec<YouTubeComment>>,
    pub transcript: Option<YouTubeTranscript>,
    pub transcript_error: Option<YouTubeGap>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeChapter {
    pub start: f64,
    pub title: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct YouTubeComment {
    pub author: String,
    pub text: String,
    #[serde(default)]
    pub like_count: i64,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeTranscript {
    /// `subtitles`, `auto_captions` or `speech_recognition`.
    pub source: String,
    pub language: String,
    /// False when speech recognition ran out of time.
    pub complete: bool,
    pub covered_seconds: Option<f64>,
    pub lines: Vec<TranscriptLine>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct TranscriptLine {
    pub start: f64,
    pub text: String,
}

/// Why a video has no transcript.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeGap {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeSearchHit {
    pub url: String,
    pub title: String,
    pub channel: String,
    pub duration_seconds: Option<f64>,
    pub live_status: Option<String>,
    #[serde(default)]
    pub description: String,
}

#[derive(Deserialize)]
struct SearchAnswer {
    results: Vec<YouTubeSearchHit>,
}

/// Result of the service's scheduled control videos.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct YouTubeFarmStatus {
    pub ok: bool,
    pub passed: u32,
    pub total: u32,
    pub error: Option<String>,
    pub failing_since: Option<String>,
    pub engine_version: Option<String>,
    pub update_result: Option<String>,
}

#[derive(Deserialize)]
struct Refusal {
    detail: YouTubeGap,
}

#[derive(Clone, Debug)]
pub struct YouTubeFarmClient {
    jobs_url: String,
    http: reqwest::Client,
}

impl YouTubeFarmClient {
    /// `None` when Discovery is not configured.
    pub fn new(discovery_base_url: &str) -> Result<Option<Self>, reqwest::Error> {
        let base_url = discovery_base_url.trim().trim_end_matches('/');
        if base_url.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            jobs_url: format!("{base_url}/v1/jobs/sync"),
            http: reqwest::Client::builder().build()?,
        }))
    }

    pub async fn video(
        &self,
        video_id: &str,
        comments: bool,
    ) -> Result<YouTubeVideo, YouTubeFarmError> {
        let request = json!({
            "video_id": video_id,
            "comments": if comments { COMMENT_COUNT } else { 0 },
            "budget_seconds": VIDEO_BUDGET.as_secs(),
        });
        self.call("video", Some(request), VIDEO_BUDGET).await
    }

    pub async fn search(&self, query: &str) -> Result<Vec<YouTubeSearchHit>, YouTubeFarmError> {
        let request = json!({
            "query": query.chars().take(200).collect::<String>(),
            "limit": SEARCH_RESULTS,
            "budget_seconds": SEARCH_BUDGET.as_secs(),
        });
        let answer: SearchAnswer = self.call("search", Some(request), SEARCH_BUDGET).await?;
        Ok(answer.results)
    }

    pub async fn status(&self) -> Result<YouTubeFarmStatus, YouTubeFarmError> {
        self.call("status", None, STATUS_BUDGET).await
    }

    async fn call<T: DeserializeOwned>(
        &self,
        endpoint: &str,
        body: Option<Value>,
        budget: Duration,
    ) -> Result<T, YouTubeFarmError> {
        let unreachable = |error: String| YouTubeFarmError::Unreachable(error);
        let job_timeout = budget + TRANSPORT_RESERVE;
        let job = DiscoveryJobRequest {
            invocation: DiscoveryInvocation {
                service_name: SERVICE_NAME.to_owned(),
                endpoint_name: endpoint.to_owned(),
                headers: BTreeMap::new(),
                query: BTreeMap::new(),
                body: body
                    .map(|body| general_purpose::STANDARD.encode(body.to_string()))
                    .unwrap_or_default(),
                content_type: "application/json".to_owned(),
                timeout_ms: millis(job_timeout),
            },
            idempotency_key: next_job_id(),
            priority: 0,
            wait_for_capacity_ms: millis(CAPACITY_WAIT),
            capacity_poll_ms: 100,
            wait_for_result_ms: millis(job_timeout),
        };
        let response = self
            .http
            .post(&self.jobs_url)
            .timeout(CAPACITY_WAIT + job_timeout + TRANSPORT_RESERVE)
            .json(&job)
            .send()
            .await
            .map_err(|error| unreachable(error.to_string()))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| unreachable(error.to_string()))?;
        if !status.is_success() {
            return Err(unreachable(format!(
                "discovery status {}: {}",
                status.as_u16(),
                String::from_utf8_lossy(&bytes)
            )));
        }
        let job = serde_json::from_slice::<DiscoveryJobEnvelope>(&bytes)
            .map_err(|error| unreachable(format!("decode discovery job: {error}")))?
            .resolve_job();
        let state = job.resolved_status();
        let answer = job
            .result
            .and_then(|result| result.response)
            .ok_or_else(|| unreachable(format!("discovery job {state} without an answer")))?;
        let body = decode_discovery_body(&answer.body)
            .map_err(|error| unreachable(format!("decode answer body: {error}")))?;
        if answer.status_code != 200 {
            return Err(match serde_json::from_slice::<Refusal>(&body) {
                Ok(Refusal { detail }) => YouTubeFarmError::Refused {
                    code: detail.code,
                    message: detail.message,
                },
                Err(_) => unreachable(format!("status {}", answer.status_code)),
            });
        }
        serde_json::from_slice(&body)
            .map_err(|error| unreachable(format!("decode {endpoint} answer: {error}")))
    }
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

fn next_job_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "youtube-{}-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{Json, Router, routing::post};

    use super::*;

    async fn farm(status_code: u16, answer: Value) -> (YouTubeFarmClient, Arc<Mutex<Vec<Value>>>) {
        let jobs = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&jobs);
        let app = Router::new().route(
            "/v1/jobs/sync",
            post(move |Json(job): Json<Value>| async move {
                seen.lock().expect("jobs").push(job);
                Json(json!({"job": {
                    "state": "JOB_STATE_SUCCEEDED",
                    "result": {"response": {
                        "status_code": status_code,
                        "body": general_purpose::URL_SAFE.encode(answer.to_string()),
                    }},
                }}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        tokio::spawn(async move { axum::serve(listener, app).await });
        let client = YouTubeFarmClient::new(&format!("http://{address}/"))
            .expect("client")
            .expect("configured");
        (client, jobs)
    }

    #[tokio::test]
    async fn a_video_is_asked_for_by_id_and_decoded_with_its_gaps() {
        let (client, jobs) = farm(
            200,
            json!({
                "video_id": "jNQXAC9IVRw",
                "url": "https://www.youtube.com/watch?v=jNQXAC9IVRw",
                "title": "Эфир",
                "channel": "Канал",
                "published": null,
                "duration_seconds": null,
                "language": null,
                "live_status": "is_live",
                "view_count": 10,
                "like_count": null,
                "comment_count": null,
                "chapters": [{"start": 0, "title": "Начало"}],
                "comments": null,
                "transcript": null,
                "transcript_error": {"code": "not_finished", "message": "Not ended."},
                "engine_version": "2026.12.12",
            }),
        )
        .await;

        let video = client.video("jNQXAC9IVRw", true).await.expect("video");

        assert_eq!(video.title, "Эфир");
        assert_eq!(video.chapters[0].title, "Начало");
        assert_eq!(video.transcript_error.expect("gap").code, "not_finished");
        let job = jobs.lock().expect("jobs")[0].clone();
        assert_eq!(job["invocation"]["service_name"], "youtube-api");
        assert_eq!(job["invocation"]["endpoint_name"], "video");
        let body: Value = serde_json::from_slice(
            &decode_discovery_body(job["invocation"]["body"].as_str().expect("body"))
                .expect("base64"),
        )
        .expect("request");
        assert_eq!(body["video_id"], "jNQXAC9IVRw");
        assert_eq!(body["comments"], 10);
    }

    #[tokio::test]
    async fn a_refusal_is_told_apart_from_a_broken_service() {
        let (refusing, _) = farm(
            422,
            json!({"detail": {"code": "private", "message": "Private video"}}),
        )
        .await;
        assert!(matches!(
            refusing.video("jNQXAC9IVRw", false).await,
            Err(YouTubeFarmError::Refused { code, message })
                if code == "private" && message == "Private video"
        ));

        let (broken, _) = farm(500, json!("Internal Server Error")).await;
        assert!(matches!(
            broken.search("борщ").await,
            Err(YouTubeFarmError::Unreachable(_))
        ));
    }

    #[test]
    fn no_client_without_discovery() {
        assert!(YouTubeFarmClient::new("  ").expect("client").is_none());
    }
}
