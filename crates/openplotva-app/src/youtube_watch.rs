//! Tells the admins when the farm stops reading YouTube and when it recovers.

use std::{sync::Arc, time::Duration};

use openplotva_telegram::DispatcherQueue;
use time::OffsetDateTime;
use tokio::sync::watch;

use crate::{
    routing_admin_reports::{
        AdminReportDeliveryPlan, FormattedIncidentDigest, build_admin_report_dispatch,
    },
    youtube_farm::{YouTubeFarmClient, YouTubeFarmError, YouTubeFarmStatus},
};

const POLL_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// A single missed answer can be a restart of the service.
const MISSES_BEFORE_REPORT: u32 = 2;

#[derive(Debug, Default)]
struct YouTubeWatch {
    failing: bool,
    misses: u32,
}

impl YouTubeWatch {
    /// The message for the admins when the state changes.
    fn observe(&mut self, answer: &Result<YouTubeFarmStatus, YouTubeFarmError>) -> Option<String> {
        let failure = match answer {
            Ok(status) => {
                self.misses = 0;
                (!status.ok).then(|| failure_text(status))
            }
            Err(error) => {
                self.misses = self.misses.saturating_add(1);
                tracing::warn!(%error, misses = self.misses, "youtube-api did not give its status");
                if self.misses < MISSES_BEFORE_REPORT {
                    return None;
                }
                Some("<b>YouTube не работает</b>\nСервис youtube-api на ферме не отвечает. Бот не может читать и искать видео.".to_owned())
            }
        };
        match (self.failing, failure) {
            (false, Some(text)) => {
                self.failing = true;
                Some(text)
            }
            (true, None) => {
                self.failing = false;
                Some("<b>YouTube снова работает</b>\nКонтрольные видео читаются.".to_owned())
            }
            _ => None,
        }
    }
}

fn failure_text(status: &YouTubeFarmStatus) -> String {
    let escape = openplotva_telegram::escape_telegram_html_text;
    let mut text = format!(
        "<b>YouTube не работает</b>\nПрочитано контрольных видео: {} из {}. Бот не может читать видео.",
        status.passed, status.total
    );
    if let Some(error) = &status.error {
        text.push_str(&format!("\nПричина: {}", escape(error)));
    }
    if let Some(version) = &status.engine_version {
        text.push_str(&format!("\nВерсия yt-dlp: {}", escape(version)));
    }
    if let Some(update) = &status.update_result {
        text.push_str(&format!("\nПоследнее обновление: {}", escape(update)));
    }
    text
}

pub async fn run_until(
    farm: YouTubeFarmClient,
    queue: Arc<DispatcherQueue>,
    admin_ids: Vec<i64>,
    mut stop: watch::Receiver<bool>,
) {
    let mut watch = YouTubeWatch::default();
    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return;
                }
            }
            _ = interval.tick() => {
                if let Some(text) = watch.observe(&farm.status().await) {
                    notify(&queue, &admin_ids, &text);
                }
            }
        }
    }
}

fn notify(queue: &DispatcherQueue, admin_ids: &[i64], text: &str) {
    let digest = FormattedIncidentDigest {
        text: text.to_owned(),
        fingerprint: String::new(),
        latest_occurrence: None,
        has_incidents: true,
    };
    let now = OffsetDateTime::now_utc().unix_timestamp_nanos();
    for admin_id in admin_ids.iter().copied() {
        let virtual_id = format!("youtube-watch:{admin_id}:{now}");
        match build_admin_report_dispatch(
            admin_id,
            &digest,
            AdminReportDeliveryPlan::Send,
            &virtual_id,
        ) {
            Ok(message) => {
                queue.enqueue(message, true);
            }
            Err(error) => tracing::warn!(%error, "failed to build the YouTube report"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(ok: bool) -> Result<YouTubeFarmStatus, YouTubeFarmError> {
        Ok(YouTubeFarmStatus {
            ok,
            passed: u32::from(ok) * 3,
            total: 3,
            error: (!ok).then(|| "Sign in <to> confirm".to_owned()),
            ..YouTubeFarmStatus::default()
        })
    }

    fn silence() -> Result<YouTubeFarmStatus, YouTubeFarmError> {
        Err(YouTubeFarmError::Unreachable("timeout".to_owned()))
    }

    #[test]
    fn admins_hear_about_a_change_once() {
        let mut watch = YouTubeWatch::default();
        assert_eq!(watch.observe(&status(true)), None);
        let failed = watch.observe(&status(false)).expect("failure");
        assert!(failed.contains("0 из 3"), "{failed}");
        assert!(failed.contains("Sign in &lt;to&gt; confirm"), "{failed}");
        assert_eq!(watch.observe(&status(false)), None);
        let recovered = watch.observe(&status(true)).expect("recovery");
        assert!(recovered.contains("снова работает"), "{recovered}");
        assert_eq!(watch.observe(&status(true)), None);
    }

    #[test]
    fn one_missed_answer_is_not_a_failure() {
        let mut watch = YouTubeWatch::default();
        assert_eq!(watch.observe(&silence()), None);
        assert_eq!(watch.observe(&status(true)), None);
        assert_eq!(watch.observe(&silence()), None);
        assert!(watch.observe(&silence()).is_some());
        assert_eq!(watch.observe(&silence()), None);
    }
}
