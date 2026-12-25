//! Durable Telegram outbox transport worker.
//!
//! The worker deliberately separates the durable request-start marker from the
//! network call. A create operation that loses its worker after that marker is
//! never replayed automatically: lease recovery moves it to `ambiguous` and an
//! idempotent terminal reaction is queued instead.

use openplotva_storage::database as sqlx;
/// Identity returned after all outbound parts were accepted by one queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueuedBatchReceipt {
    pub batch_id: String,
    pub operation_ids: Vec<String>,
    delivery: QueuedDelivery,
    delivery_complete: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QueuedDelivery {
    Dispatcher,
    DurableOutbox,
}

impl QueuedBatchReceipt {
    pub(crate) fn dispatcher(batch_id: String, operation_ids: Vec<String>) -> Self {
        Self {
            batch_id,
            operation_ids,
            delivery: QueuedDelivery::Dispatcher,
            delivery_complete: false,
        }
    }

    pub(crate) fn durable_outbox(
        batch_id: String,
        operation_ids: Vec<String>,
        delivery_complete: bool,
    ) -> Self {
        Self {
            batch_id,
            operation_ids,
            delivery: QueuedDelivery::DurableOutbox,
            delivery_complete,
        }
    }

    /// Whether taskman must wait for real Telegram receipts before completion.
    #[must_use]
    pub fn requires_delivery_wait(&self) -> bool {
        self.delivery == QueuedDelivery::DurableOutbox
    }

    /// Whether every durable part already has a real Telegram receipt.
    #[must_use]
    pub fn delivery_complete(&self) -> bool {
        self.requires_delivery_wait() && self.delivery_complete
    }
}

pub(crate) fn telegram_outbox_ordering_key(
    bot_id: i64,
    chat_id: i64,
    thread_id: Option<i32>,
) -> String {
    format!(
        "dialog:{bot_id}:{chat_id}:{}",
        thread_id.unwrap_or_default()
    )
}

use std::{
    convert::Infallible,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use carapax::{api::ExecuteError, types::EditMessageResult};
use futures_util::{StreamExt, stream};
use openplotva_storage::gradius_ads::PostgresGradiusAdStore;
use openplotva_storage::{
    ClaimedTelegramOutboxOperation, PostgresHistoryStore, PostgresTelegramOutboxStore,
    TelegramDeliveryPolicy, TelegramOutboxBatchInput, TelegramOutboxPartInput,
    TelegramReceiptHistoryEntry,
};
use openplotva_telegram::{
    OutboundCommand, OutboundSendErrorClass, RichApiClient, RichApiError, TelegramClient,
    TelegramOutboundExecuteError, TelegramOutboundMethod, TelegramOutboundMethodKind,
    TelegramOutboundResponse, build_message_reaction_method, execute_telegram_method_with_rich,
    replay_outbound_method_without_reply, snapshot_outbound_method,
};
use serde_json::{Value, json};
use sqlx::Row;
use time::OffsetDateTime;

use crate::task_queue::SharedTaskQueueRuntime;
use openplotva_updates::{build_fetcher_message_context, build_history_text_entry};

pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_CLAIM_LIMIT: usize = 32;
pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_MAX_ATTEMPTS: i32 = 8;
const TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT_SECS: u64 = 60;
pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT: Duration =
    Duration::from_secs(TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT_SECS);
pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_LEASE_RENEW_INTERVAL: Duration =
    Duration::from_secs(TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT_SECS / 3);
pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_IDLE_POLL_INTERVAL: Duration = Duration::from_millis(200);
pub const TELEGRAM_OUTBOX_WORKER_DEFAULT_MAINTENANCE_INTERVAL: Duration =
    Duration::from_secs(TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT_SECS / 2);

const OUTBOX_MAINTENANCE_LIMIT: usize = 1_000;
const DIALOG_DELIVERY_RECONCILE_LIMIT: i64 = 250;
const AMBIGUITY_REACTION_EMOJI: &str = "🤔";
const AMBIGUITY_REACTION_BATCH_PREFIX: &str = "tgamb:v1:";

pub type TelegramOutboxTransportFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<TelegramOutboundResponse, TelegramOutboundExecuteError>>
            + Send
            + 'a,
    >,
>;

/// Injectable network boundary used by the durable worker.
pub trait TelegramOutboxTransport: Send + Sync {
    fn execute<'a>(&'a self, command: OutboundCommand) -> TelegramOutboxTransportFuture<'a>;
}

/// Real Telegram transport, including the rich-message endpoint.
#[derive(Clone)]
pub struct TelegramApiOutboxTransport {
    telegram: TelegramClient,
    rich: RichApiClient,
}

impl TelegramApiOutboxTransport {
    #[must_use]
    pub fn new(telegram: TelegramClient, rich: RichApiClient) -> Self {
        Self { telegram, rich }
    }
}

impl TelegramOutboxTransport for TelegramApiOutboxTransport {
    fn execute<'a>(&'a self, command: OutboundCommand) -> TelegramOutboxTransportFuture<'a> {
        Box::pin(async move {
            execute_telegram_method_with_rich(&self.telegram, &self.rich, command.into_method())
                .await
        })
    }
}

pub type TelegramOutboxJobFuture<'a, E> = Pin<Box<dyn Future<Output = Result<(), E>> + Send + 'a>>;

/// Boundary that resolves the taskman job linked to a complete outbox batch.
pub trait TelegramOutboxJobResolver: Send + Sync {
    type Error: fmt::Display + Send + Sync + 'static;

    fn complete_job<'a>(
        &'a self,
        job_id: i64,
        batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error>;

    fn fail_job<'a>(
        &'a self,
        job_id: i64,
        batch_id: &'a str,
        error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error>;

    fn complete_unlinked_batch<'a>(
        &'a self,
        _batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async { Ok(()) })
    }

    fn fail_unlinked_batch<'a>(
        &'a self,
        _batch_id: &'a str,
        _error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async { Ok(()) })
    }
}

impl TelegramOutboxJobResolver for SharedTaskQueueRuntime {
    type Error = String;

    fn complete_job<'a>(
        &'a self,
        job_id: i64,
        _batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            self.queue()
                .complete(job_id, OffsetDateTime::now_utc())
                .map_err(|error| error.to_string())?;
            self.durability_barrier(job_id).await
        })
    }

    fn fail_job<'a>(
        &'a self,
        job_id: i64,
        _batch_id: &'a str,
        error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            self.queue()
                .fail(job_id, error, OffsetDateTime::now_utc())
                .map_err(|error| error.to_string())?;
            self.durability_barrier(job_id).await
        })
    }
}

#[derive(Clone)]
pub struct RunAwareTelegramOutboxJobResolver {
    jobs: SharedTaskQueueRuntime,
    runs: crate::runtime_llm_runs::RuntimeLlmRunBuffer,
    gradius: PostgresGradiusAdStore,
    songs: openplotva_storage::PostgresGeneratedSongStore,
    outbox: PostgresTelegramOutboxStore,
    reactions: Option<crate::reactions::GenerationReactions>,
}

impl RunAwareTelegramOutboxJobResolver {
    #[must_use]
    pub fn new(
        jobs: SharedTaskQueueRuntime,
        runs: crate::runtime_llm_runs::RuntimeLlmRunBuffer,
        gradius: PostgresGradiusAdStore,
        outbox: PostgresTelegramOutboxStore,
        reactions: Option<crate::reactions::GenerationReactions>,
    ) -> Self {
        Self {
            jobs,
            runs,
            gradius,
            songs: openplotva_storage::PostgresGeneratedSongStore::new(outbox.pool().clone()),
            outbox,
            reactions,
        }
    }
}

impl TelegramOutboxJobResolver for RunAwareTelegramOutboxJobResolver {
    type Error = String;

    fn complete_job<'a>(
        &'a self,
        job_id: i64,
        batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            let delivered_at = OffsetDateTime::now_utc();
            let gradius_delivered = if is_final_dialog_answer_batch(batch_id, job_id) {
                self.gradius
                    .reconcile_dialogue_delivered(job_id, batch_id, delivered_at)
                    .await
            } else {
                self.gradius
                    .mark_delivered_by_batch(batch_id, delivered_at)
                    .await
            }
            .map_err(|error| error.to_string())?;
            let music = batch_id.ends_with(&format!(
                ":{}",
                crate::music_jobs::music_delivery_source(job_id)
            ));
            if music {
                let message_id = self
                    .songs
                    .link_delivery_receipts(job_id, batch_id)
                    .await
                    .map_err(|error| error.to_string())?;
                self.jobs
                    .queue()
                    .update_job_result_message(job_id, Some(message_id))
                    .map_err(|error| error.to_string())?;
            }
            if batch_id.ends_with(&format!(
                ":{}",
                crate::checkin::checkin_delivery_source(job_id)
            )) {
                let message_id = self
                    .outbox
                    .confirmed_message_id(batch_id, job_id)
                    .await
                    .map_err(|error| error.to_string())?
                    .and_then(|id| i32::try_from(id).ok())
                    .ok_or_else(|| "check-in delivery has no confirmed message ID".to_owned())?;
                self.jobs
                    .queue()
                    .update_job_result_message(job_id, Some(message_id))
                    .map_err(|error| error.to_string())?;
            }
            self.jobs.complete_job(job_id, batch_id).await?;
            if music && let Some(reactions) = &self.reactions {
                let target = self.jobs.queue().inspect_records(|records| {
                    records
                        .iter()
                        .find(|record| record.id == job_id)
                        .and_then(|record| {
                            openplotva_taskman::music_gen_job_params_from_stateless_job(&record.job)
                                .ok()
                        })
                        .map(|params| crate::reactions::GenerationReactionTarget {
                            chat_id: params.chat_id,
                            message_id: params.message_id,
                        })
                });
                if let Some(target) = target {
                    reactions.clear(target).await;
                }
            }
            self.runs.mark_job_delivered(job_id);
            if gradius_delivered {
                tracing::info!(
                    job_id,
                    integration_kind = "native_dialogue",
                    delivery_state = "delivered",
                    "Gradius delivery audit reconciled after durable Telegram batch"
                );
            }
            Ok(())
        })
    }

    fn fail_job<'a>(
        &'a self,
        job_id: i64,
        batch_id: &'a str,
        error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            let failed_at = OffsetDateTime::now_utc();
            let gradius_failed = if is_final_dialog_answer_batch(batch_id, job_id) {
                self.gradius
                    .reconcile_dialogue_delivery_failed(job_id, batch_id, error, failed_at)
                    .await
            } else {
                self.gradius
                    .mark_delivery_failed_by_batch(batch_id, error, failed_at)
                    .await
            }
            .map_err(|store_error| store_error.to_string())?;
            self.jobs.fail_job(job_id, batch_id, error).await?;
            if gradius_failed {
                tracing::info!(
                    job_id,
                    integration_kind = "native_dialogue",
                    delivery_state = "failed",
                    "Gradius delivery audit reconciled after terminal Telegram batch"
                );
            }
            Ok(())
        })
    }

    fn complete_unlinked_batch<'a>(
        &'a self,
        batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            if !is_gradius_standalone_batch(batch_id) {
                return Ok(());
            }
            self.gradius
                .mark_delivered_by_batch(batch_id, OffsetDateTime::now_utc())
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
    }

    fn fail_unlinked_batch<'a>(
        &'a self,
        batch_id: &'a str,
        error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async move {
            if !is_gradius_standalone_batch(batch_id) {
                return Ok(());
            }
            self.gradius
                .mark_delivery_failed_by_batch(batch_id, error, OffsetDateTime::now_utc())
                .await
                .map(|_| ())
                .map_err(|store_error| store_error.to_string())
        })
    }
}

fn is_gradius_standalone_batch(batch_id: &str) -> bool {
    batch_id.starts_with("gradius-utility:v1:")
        || batch_id.starts_with(crate::gradius_ads::GRADIUS_BANNER_BATCH_PREFIX)
}

fn is_final_dialog_answer_batch(batch_id: &str, dialog_job_id: i64) -> bool {
    batch_id
        .strip_prefix("dialog-answer:v1:")
        .and_then(|value| value.rsplit_once(':'))
        .and_then(|(_, job_id)| job_id.parse::<i64>().ok())
        == Some(dialog_job_id)
}

/// Resolver for deployments that do not attach outbox rows to taskman jobs.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopTelegramOutboxJobResolver;

impl TelegramOutboxJobResolver for NoopTelegramOutboxJobResolver {
    type Error = Infallible;

    fn complete_job<'a>(
        &'a self,
        _job_id: i64,
        _batch_id: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async { Ok(()) })
    }

    fn fail_job<'a>(
        &'a self,
        _job_id: i64,
        _batch_id: &'a str,
        _error: &'a str,
    ) -> TelegramOutboxJobFuture<'a, Self::Error> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone, Debug)]
pub struct TelegramOutboxWorkerConfig {
    pub claim_limit: usize,
    pub max_attempts: i32,
    pub send_timeout: Duration,
    pub lease_renew_interval: Duration,
    pub idle_poll_interval: Duration,
    pub maintenance_interval: Duration,
}

impl Default for TelegramOutboxWorkerConfig {
    fn default() -> Self {
        Self {
            claim_limit: TELEGRAM_OUTBOX_WORKER_DEFAULT_CLAIM_LIMIT,
            max_attempts: TELEGRAM_OUTBOX_WORKER_DEFAULT_MAX_ATTEMPTS,
            send_timeout: TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT,
            lease_renew_interval: TELEGRAM_OUTBOX_WORKER_DEFAULT_LEASE_RENEW_INTERVAL,
            idle_poll_interval: TELEGRAM_OUTBOX_WORKER_DEFAULT_IDLE_POLL_INTERVAL,
            maintenance_interval: TELEGRAM_OUTBOX_WORKER_DEFAULT_MAINTENANCE_INTERVAL,
        }
    }
}

impl TelegramOutboxWorkerConfig {
    fn send_timeout(&self) -> Duration {
        if self.send_timeout.is_zero() {
            TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT
        } else {
            self.send_timeout
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TelegramOutboxWorkerReport {
    pub maintenance_passes: u64,
    pub recovered_retry_wait: u64,
    pub recovered_ambiguous: u64,
    pub recovered_expired: u64,
    pub expired: u64,
    pub claimed: u64,
    pub delivered: u64,
    pub retried: u64,
    pub ambiguous: u64,
    pub dead_lettered: u64,
    pub lease_lost: u64,
    pub ambiguity_reactions_queued: u64,
    pub jobs_completed: u64,
    pub jobs_failed: u64,
    pub delivery_outcomes_reconciled: u64,
    pub history_receipts_repaired: u64,
    pub errors: u64,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct TelegramOutboxWorkerMetrics {
    inner: Arc<Mutex<TelegramOutboxWorkerMetricsSnapshot>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TelegramOutboxWorkerMetricsSnapshot {
    pub running: bool,
    pub report: TelegramOutboxWorkerReport,
    pub last_error_unix_ms: Option<u64>,
}

impl TelegramOutboxWorkerMetrics {
    #[must_use]
    pub fn snapshot(&self) -> TelegramOutboxWorkerMetricsSnapshot {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn publish(&self, running: bool, report: &TelegramOutboxWorkerReport) {
        let mut snapshot = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if report.errors > snapshot.report.errors {
            snapshot.last_error_unix_ms =
                u64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).ok();
        }
        snapshot.running = running;
        snapshot.report = report.clone();
    }
}

/// Run a crash-recovering outbox worker until shutdown is requested.
///
/// Shutdown is observed between operations. Once `request_started_at` is
/// durable, the current network request is allowed to reach a durable outcome
/// until the configured send deadline. A deadline cut is persisted as
/// ambiguity for create/financial operations and as a retry for safe policies.
#[allow(clippy::too_many_arguments)]
pub async fn run_telegram_outbox_worker_until<Transport, Jobs>(
    store: PostgresTelegramOutboxStore,
    history: PostgresHistoryStore,
    transport: Transport,
    jobs: Jobs,
    worker_id: &str,
    expected_bot_id: i64,
    config: TelegramOutboxWorkerConfig,
    metrics: TelegramOutboxWorkerMetrics,
    stop: impl Future<Output = ()>,
) -> TelegramOutboxWorkerReport
where
    Transport: TelegramOutboxTransport,
    Jobs: TelegramOutboxJobResolver,
{
    let mut report = TelegramOutboxWorkerReport::default();
    metrics.publish(true, &report);
    let mut last_maintenance = None;
    tokio::pin!(stop);

    loop {
        if last_maintenance
            .is_none_or(|last: Instant| last.elapsed() >= config.maintenance_interval)
        {
            run_outbox_maintenance(&store, &history, &jobs, &mut report).await;
            metrics.publish(true, &report);
            last_maintenance = Some(Instant::now());
        }

        if stop_requested_now(&mut stop).await {
            break;
        }
        // Claiming commits fenced leases in PostgreSQL. Await the mutation so
        // shutdown cannot discard successfully claimed rows and hide them
        // until lease expiry.
        let claimed = store.claim_operations(worker_id, config.claim_limit).await;
        let operations = match claimed {
            Ok(operations) => operations,
            Err(error) => {
                record_worker_error(&mut report, format!("claim Telegram outbox: {error}"));
                metrics.publish(true, &report);
                tokio::select! {
                    () = &mut stop => break,
                    () = tokio::time::sleep(config.idle_poll_interval) => {}
                }
                continue;
            }
        };

        if operations.is_empty() {
            tokio::select! {
                () = &mut stop => break,
                () = tokio::time::sleep(config.idle_poll_interval) => {}
            }
            continue;
        }

        report.claimed = report
            .claimed
            .saturating_add(u64::try_from(operations.len()).unwrap_or(u64::MAX));
        let operation_reports = stream::iter(operations)
            .map(|operation| {
                let store = &store;
                let transport = &transport;
                let jobs = &jobs;
                let config = &config;
                let history = history.clone();
                async move {
                    let mut operation_report = TelegramOutboxWorkerReport::default();
                    if operation.bot_id != expected_bot_id {
                        let available_at = OffsetDateTime::now_utc() + time::Duration::seconds(30);
                        match store
                            .retry_operation(
                                operation.id,
                                operation.lease_token,
                                available_at,
                                "wrong_bot_worker",
                                "outbox operation was claimed by a worker for another bot",
                                None,
                                None,
                            )
                            .await
                        {
                            Ok(true) => {
                                operation_report.retried =
                                    operation_report.retried.saturating_add(1);
                            }
                            Ok(false) => {
                                operation_report.lease_lost =
                                    operation_report.lease_lost.saturating_add(1);
                            }
                            Err(error) => record_worker_error(
                                &mut operation_report,
                                format!("release wrong-bot outbox operation: {error}"),
                            ),
                        }
                    } else {
                        process_claimed_operation(
                            store,
                            &history,
                            transport,
                            jobs,
                            operation,
                            config,
                            &mut operation_report,
                        )
                        .await;
                    }
                    operation_report
                }
            })
            .buffer_unordered(config.claim_limit.max(1))
            .collect::<Vec<_>>()
            .await;
        for operation_report in operation_reports {
            merge_worker_report(&mut report, operation_report);
        }
        metrics.publish(true, &report);
    }

    metrics.publish(false, &report);
    report
}

async fn process_claimed_operation<Transport, Jobs>(
    store: &PostgresTelegramOutboxStore,
    history: &PostgresHistoryStore,
    transport: &Transport,
    jobs: &Jobs,
    operation: ClaimedTelegramOutboxOperation,
    config: &TelegramOutboxWorkerConfig,
    report: &mut TelegramOutboxWorkerReport,
) where
    Transport: TelegramOutboxTransport,
    Jobs: TelegramOutboxJobResolver,
{
    let command = match replay_claimed_operation(&operation) {
        Ok(command) => command,
        Err(error) => {
            match store
                .dead_letter_operation(
                    operation.id,
                    operation.lease_token,
                    "payload_not_replayable",
                    &error,
                    None,
                )
                .await
            {
                Ok(true) => {
                    report.dead_lettered = report.dead_lettered.saturating_add(1);
                    resolve_batch(store, jobs, &operation.batch_id, report).await;
                }
                Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
                Err(store_error) => record_worker_error(
                    report,
                    format!("dead-letter unreplayable outbox operation: {store_error}"),
                ),
            }
            return;
        }
    };

    let response_kind = response_kind_name(command.response_kind());
    let replacements = MissingTargetReplacements {
        reply: reply_missing_replacement_payload(command.method(), &operation.payload),
        topic: operation
            .chat_id
            .is_some_and(|chat_id| chat_id > 0)
            .then(|| topic_missing_replacement_payload(command.method(), &operation.payload))
            .flatten(),
    };
    match store
        .mark_request_started(operation.id, operation.lease_token)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            report.lease_lost = report.lease_lost.saturating_add(1);
            return;
        }
        Err(error) => {
            record_worker_error(report, format!("mark Telegram request started: {error}"));
            return;
        }
    }

    let response = execute_with_lease_renewal(
        store,
        transport,
        &operation,
        command,
        config.lease_renew_interval,
        config.send_timeout(),
        report,
    )
    .await;

    match response {
        LeasedExecution::LeaseLost => {
            report.lease_lost = report.lease_lost.saturating_add(1);
        }
        LeasedExecution::TimedOut => {
            handle_send_timeout(
                store,
                jobs,
                &operation,
                config.send_timeout(),
                config.max_attempts,
                report,
            )
            .await;
        }
        LeasedExecution::Response(Ok(response)) => {
            let history_entries = telegram_response_history_entries(&response, operation.bot_id);
            let receipt = telegram_response_receipt(response);
            match store
                .mark_delivered_with_history(
                    operation.id,
                    operation.lease_token,
                    response_kind,
                    &receipt.message_ids,
                    &receipt.value,
                    &history_entries,
                )
                .await
            {
                Ok(true) => {
                    let mut invalidated_chats = Vec::new();
                    for entry in &history_entries {
                        if invalidated_chats.contains(&entry.chat_id) {
                            continue;
                        }
                        invalidated_chats.push(entry.chat_id);
                        if let Err(error) =
                            history.invalidate_chat_history_cache(entry.chat_id).await
                        {
                            tracing::warn!(
                                %error,
                                chat_id = entry.chat_id,
                                outbox_id = operation.id,
                                "Telegram receipt history committed but cache invalidation failed"
                            );
                        }
                    }
                    report.delivered = report.delivered.saturating_add(1);
                    resolve_batch(store, jobs, &operation.batch_id, report).await;
                }
                Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
                Err(error) => {
                    record_worker_error(report, format!("record Telegram receipt: {error}"));
                }
            }
        }
        LeasedExecution::Response(Err(error)) => {
            handle_send_error(
                store,
                jobs,
                &operation,
                error,
                &replacements,
                config.max_attempts,
                report,
            )
            .await;
        }
    }
}

enum LeasedExecution {
    Response(Result<TelegramOutboundResponse, TelegramOutboundExecuteError>),
    TimedOut,
    LeaseLost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SendDeadlineExceeded;

async fn enforce_send_deadline<T>(
    deadline: Duration,
    future: impl Future<Output = T>,
) -> Result<T, SendDeadlineExceeded> {
    tokio::time::timeout(deadline, future)
        .await
        .map_err(|_| SendDeadlineExceeded)
}

async fn execute_with_lease_renewal<Transport>(
    store: &PostgresTelegramOutboxStore,
    transport: &Transport,
    operation: &ClaimedTelegramOutboxOperation,
    command: OutboundCommand,
    renew_interval: Duration,
    send_timeout: Duration,
    report: &mut TelegramOutboxWorkerReport,
) -> LeasedExecution
where
    Transport: TelegramOutboxTransport,
{
    let renewal = async {
        let mut ticker = tokio::time::interval(renew_interval.max(Duration::from_millis(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            match store
                .renew_operation_lease(operation.id, operation.lease_token)
                .await
            {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    record_worker_error(report, format!("renew Telegram outbox lease: {error}"))
                }
            }
        }
    };
    await_leased_response(transport.execute(command), renewal, send_timeout).await
}

async fn await_leased_response(
    response: TelegramOutboxTransportFuture<'_>,
    renewal: impl Future<Output = ()>,
    send_timeout: Duration,
) -> LeasedExecution {
    tokio::select! {
        response = enforce_send_deadline(send_timeout, response) => match response {
            Ok(response) => LeasedExecution::Response(response),
            Err(SendDeadlineExceeded) => LeasedExecution::TimedOut,
        },
        () = renewal => LeasedExecution::LeaseLost,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SendTimeoutDisposition {
    Retry,
    Ambiguous,
    DeadLetter,
}

fn send_timeout_disposition(
    delivery_policy: &str,
    attempt: i32,
    max_attempts: i32,
) -> SendTimeoutDisposition {
    match delivery_policy {
        "create" | "financial" => SendTimeoutDisposition::Ambiguous,
        "target_idempotent" | "ephemeral" if attempt < max_attempts.max(1) => {
            SendTimeoutDisposition::Retry
        }
        _ => SendTimeoutDisposition::DeadLetter,
    }
}

async fn handle_send_timeout<Jobs>(
    store: &PostgresTelegramOutboxStore,
    jobs: &Jobs,
    operation: &ClaimedTelegramOutboxOperation,
    send_timeout: Duration,
    max_attempts: i32,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    let error_class = "request_timeout";
    let error_text = format!(
        "Telegram request did not finish within {}ms",
        send_timeout.as_millis()
    );
    tracing::warn!(
        outbox_id = operation.id,
        operation_id = operation.operation_id,
        delivery_policy = operation.delivery_policy,
        timeout_ms = send_timeout.as_millis(),
        "Telegram outbox request exceeded its send deadline"
    );

    match send_timeout_disposition(
        operation.delivery_policy.as_str(),
        operation.attempt,
        max_attempts,
    ) {
        SendTimeoutDisposition::Retry => {
            let transitioned = store
                .retry_operation(
                    operation.id,
                    operation.lease_token,
                    retry_available_at(operation, OutboundSendErrorClass::RetryableTransient),
                    error_class,
                    &error_text,
                    None,
                    None,
                )
                .await;
            record_retry_transition(transitioned, report, "persist Telegram timeout retry");
        }
        SendTimeoutDisposition::Ambiguous => {
            mark_ambiguous_delivery(store, jobs, operation, error_class, &error_text, report).await;
        }
        SendTimeoutDisposition::DeadLetter => {
            match store
                .dead_letter_operation(
                    operation.id,
                    operation.lease_token,
                    error_class,
                    &error_text,
                    None,
                )
                .await
            {
                Ok(true) => {
                    report.dead_lettered = report.dead_lettered.saturating_add(1);
                    resolve_batch(store, jobs, &operation.batch_id, report).await;
                }
                Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
                Err(error) => record_worker_error(
                    report,
                    format!("dead-letter timed-out Telegram operation: {error}"),
                ),
            }
        }
    }
}

async fn handle_send_error<Jobs>(
    store: &PostgresTelegramOutboxStore,
    jobs: &Jobs,
    operation: &ClaimedTelegramOutboxOperation,
    error: TelegramOutboundExecuteError,
    replacements: &MissingTargetReplacements,
    max_attempts: i32,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    let http_status = telegram_error_status(&error);
    let error_text = error.diagnostic_message();

    if operation.batch_id.starts_with("gradius-utility:v1:")
        && operation.method_kind == "editMessageText"
        && operation.delivery_policy == "target_idempotent"
        && error_text
            .to_ascii_lowercase()
            .contains("message is not modified")
    {
        let receipt = telegram_response_receipt(TelegramOutboundResponse::EditMessage(
            EditMessageResult::Bool(true),
        ));
        match store
            .mark_delivered_with_history(
                operation.id,
                operation.lease_token,
                "edit_message",
                &receipt.message_ids,
                &receipt.value,
                &[],
            )
            .await
        {
            Ok(true) => {
                report.delivered = report.delivered.saturating_add(1);
                resolve_batch(store, jobs, &operation.batch_id, report).await;
            }
            Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
            Err(store_error) => record_worker_error(
                report,
                format!("confirm idempotent Gradius edit: {store_error}"),
            ),
        }
        return;
    }

    if error.is_reply_missing()
        && !(operation.batch_id.starts_with("gradius-utility:v1:")
            && operation.batch_id.split(':').nth(3) == Some("image-job"))
        && let Some(replacement) = &replacements.reply
    {
        let transitioned = store
            .retry_operation(
                operation.id,
                operation.lease_token,
                OffsetDateTime::now_utc(),
                "reply_missing_without_reply",
                &error_text,
                http_status,
                Some(replacement),
            )
            .await;
        record_retry_transition(transitioned, report, "persist reply-missing retry");
        return;
    }

    if error.is_topic_missing()
        && let Some(replacement) = &replacements.topic
    {
        let transitioned = store
            .retry_operation(
                operation.id,
                operation.lease_token,
                OffsetDateTime::now_utc(),
                "topic_missing_to_main_chat",
                &error_text,
                http_status,
                Some(replacement),
            )
            .await;
        record_retry_transition(transitioned, report, "persist topic-missing retry");
        return;
    }

    let class = error.classification();
    let retryable = matches!(
        class,
        OutboundSendErrorClass::RetryableRateLimited { .. }
            | OutboundSendErrorClass::RetryableTransient
    ) || (matches!(
        operation.delivery_policy.as_str(),
        "target_idempotent" | "ephemeral"
    ) && matches!(class, OutboundSendErrorClass::TerminalOther));

    if retryable && operation.attempt < max_attempts.max(1) {
        let available_at = retry_available_at(operation, class);
        let transitioned = store
            .retry_operation(
                operation.id,
                operation.lease_token,
                available_at,
                class.as_str(),
                &error_text,
                http_status,
                None,
            )
            .await;
        record_retry_transition(transitioned, report, "persist Telegram outbox retry");
        return;
    }

    if delivery_outcome_is_ambiguous(operation.delivery_policy.as_str(), class) {
        mark_ambiguous_delivery(store, jobs, operation, class.as_str(), &error_text, report).await;
        return;
    }

    match store
        .dead_letter_operation(
            operation.id,
            operation.lease_token,
            class.as_str(),
            &error_text,
            http_status,
        )
        .await
    {
        Ok(true) => {
            report.dead_lettered = report.dead_lettered.saturating_add(1);
            resolve_batch(store, jobs, &operation.batch_id, report).await;
        }
        Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
        Err(store_error) => record_worker_error(
            report,
            format!("dead-letter Telegram outbox operation: {store_error}"),
        ),
    }
}

async fn mark_ambiguous_delivery<Jobs>(
    store: &PostgresTelegramOutboxStore,
    jobs: &Jobs,
    operation: &ClaimedTelegramOutboxOperation,
    error_class: &str,
    error_text: &str,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    if operation.delivery_policy == "create" {
        match enqueue_ambiguity_reaction(store, operation).await {
            Ok(true) => {
                report.ambiguity_reactions_queued =
                    report.ambiguity_reactions_queued.saturating_add(1);
            }
            Ok(false) => {}
            Err(error) => {
                record_worker_error(
                    report,
                    format!("enqueue ambiguous-create reaction: {error}"),
                );
                return;
            }
        }
    }
    match store
        .mark_ambiguous(operation.id, operation.lease_token, error_class, error_text)
        .await
    {
        Ok(true) => {
            report.ambiguous = report.ambiguous.saturating_add(1);
            resolve_batch(store, jobs, &operation.batch_id, report).await;
        }
        Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
        Err(error) => {
            record_worker_error(report, format!("mark Telegram delivery ambiguous: {error}"))
        }
    }
}

fn delivery_outcome_is_ambiguous(delivery_policy: &str, class: OutboundSendErrorClass) -> bool {
    matches!(delivery_policy, "create" | "financial")
        && matches!(class, OutboundSendErrorClass::TerminalOther)
}

fn record_retry_transition(
    result: Result<bool, openplotva_storage::StorageError>,
    report: &mut TelegramOutboxWorkerReport,
    context: &str,
) {
    match result {
        Ok(true) => report.retried = report.retried.saturating_add(1),
        Ok(false) => report.lease_lost = report.lease_lost.saturating_add(1),
        Err(error) => record_worker_error(report, format!("{context}: {error}")),
    }
}

fn retry_available_at(
    operation: &ClaimedTelegramOutboxOperation,
    class: OutboundSendErrorClass,
) -> OffsetDateTime {
    let delay = match class {
        OutboundSendErrorClass::RetryableRateLimited { retry_after_secs } => {
            Duration::from_secs(retry_after_secs.max(1))
        }
        _ => {
            let exponent =
                u32::try_from(operation.attempt.saturating_sub(1).clamp(0, 6)).unwrap_or(0);
            let base = Duration::from_millis(500_u64.saturating_mul(1_u64 << exponent));
            let jitter = deterministic_retry_jitter_ms(&operation.operation_id);
            base.saturating_add(Duration::from_millis(jitter))
        }
    };
    OffsetDateTime::now_utc()
        + time::Duration::try_from(delay).unwrap_or(time::Duration::seconds(60))
}

fn deterministic_retry_jitter_ms(operation_id: &str) -> u64 {
    operation_id.bytes().fold(0_u64, |hash, byte| {
        hash.wrapping_mul(16_777_619) ^ u64::from(byte)
    }) % 250
}

struct TelegramReceipt {
    message_ids: Vec<i64>,
    value: Value,
}

fn telegram_response_history_entries(
    response: &TelegramOutboundResponse,
    bot_id: i64,
) -> Vec<TelegramReceiptHistoryEntry> {
    let messages: Vec<_> = match response {
        TelegramOutboundResponse::Message(message) => vec![message.as_ref()],
        TelegramOutboundResponse::Messages(messages) => messages.iter().collect(),
        TelegramOutboundResponse::EditMessage(EditMessageResult::Message(message)) => {
            vec![message.as_ref()]
        }
        TelegramOutboundResponse::EditMessage(EditMessageResult::Bool(_))
        | TelegramOutboundResponse::Boolean(_)
        | TelegramOutboundResponse::SentGuestMessage(_)
        | TelegramOutboundResponse::String(_) => Vec::new(),
    };
    messages
        .into_iter()
        .filter(|message| message.ephemeral_message_id.is_none() && message.receiver_user.is_none())
        .filter_map(|message| {
            let context = build_fetcher_message_context(message);
            build_history_text_entry(message, &context.original_text, context.meta, bot_id)
        })
        .map(|entry| TelegramReceiptHistoryEntry {
            bucket_day: entry.occurred_at.date(),
            chat_id: entry.chat_id,
            thread_id: entry.thread_id,
            message_id: entry.message_id,
            entry_id: entry.entry_id,
            kind: entry.kind,
            role: entry.role,
            occurred_at: entry.occurred_at,
            sender_id: entry.sender_id,
            payload: serde_json::from_slice(&entry.payload)
                .expect("history text entry payload is serialized JSON"),
        })
        .collect()
}

fn telegram_receipt_history_entries(
    receipt: &Value,
    bot_id: i64,
) -> Result<Vec<TelegramReceiptHistoryEntry>, serde_json::Error> {
    let kind = receipt
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let response = receipt.get("response").cloned().unwrap_or(Value::Null);
    let response = match kind {
        "message" => TelegramOutboundResponse::Message(Box::new(serde_json::from_value(response)?)),
        "messages" => TelegramOutboundResponse::Messages(serde_json::from_value(response)?),
        "edit_message" => TelegramOutboundResponse::EditMessage(serde_json::from_value(response)?),
        _ => return Ok(Vec::new()),
    };
    Ok(telegram_response_history_entries(&response, bot_id))
}

fn telegram_response_receipt(response: TelegramOutboundResponse) -> TelegramReceipt {
    match response {
        TelegramOutboundResponse::Message(message) => TelegramReceipt {
            message_ids: if message.ephemeral_message_id.is_none() && message.id > 0 {
                vec![message.id]
            } else {
                Vec::new()
            },
            value: json!({"kind": "message", "response": message}),
        },
        TelegramOutboundResponse::Messages(messages) => TelegramReceipt {
            message_ids: messages.iter().map(|message| message.id).collect(),
            value: json!({"kind": "messages", "response": messages}),
        },
        TelegramOutboundResponse::EditMessage(result) => {
            let message_ids = match &result {
                EditMessageResult::Message(message) => vec![message.id],
                EditMessageResult::Bool(_) => Vec::new(),
            };
            TelegramReceipt {
                message_ids,
                value: json!({"kind": "edit_message", "response": result}),
            }
        }
        TelegramOutboundResponse::Boolean(value) => TelegramReceipt {
            message_ids: Vec::new(),
            value: json!({"kind": "boolean", "response": value}),
        },
        TelegramOutboundResponse::SentGuestMessage(message) => TelegramReceipt {
            message_ids: Vec::new(),
            value: json!({"kind": "sent_guest_message", "response": message}),
        },
        TelegramOutboundResponse::String(value) => TelegramReceipt {
            message_ids: Vec::new(),
            value: json!({"kind": "string", "response": value}),
        },
    }
}

fn response_kind_name(kind: openplotva_telegram::TelegramOutboundResponseKind) -> &'static str {
    match kind {
        openplotva_telegram::TelegramOutboundResponseKind::Message => "message",
        openplotva_telegram::TelegramOutboundResponseKind::Messages => "messages",
        openplotva_telegram::TelegramOutboundResponseKind::EditMessage => "edit_message",
        openplotva_telegram::TelegramOutboundResponseKind::Boolean => "boolean",
        openplotva_telegram::TelegramOutboundResponseKind::SentGuestMessage => "sent_guest_message",
        openplotva_telegram::TelegramOutboundResponseKind::String => "string",
    }
}

fn telegram_error_status(error: &TelegramOutboundExecuteError) -> Option<i32> {
    match error {
        TelegramOutboundExecuteError::Telegram(ExecuteError::Response(response)) => response
            .error_code()
            .and_then(|code| i32::try_from(code).ok()),
        TelegramOutboundExecuteError::Rich(RichApiError::Api { code, .. }) => {
            i32::try_from(*code).ok()
        }
        TelegramOutboundExecuteError::Telegram(
            ExecuteError::Http(_) | ExecuteError::Payload(_),
        )
        | TelegramOutboundExecuteError::Rich(RichApiError::Http(_) | RichApiError::Decode(_)) => {
            None
        }
    }
}

fn replay_claimed_operation(
    operation: &ClaimedTelegramOutboxOperation,
) -> Result<OutboundCommand, String> {
    let payload = payload_with_blob(operation)?;
    let bytes = serde_json::to_vec(&payload)
        .map_err(|error| format!("serialize Telegram outbox payload: {error}"))?;
    OutboundCommand::decode(operation.payload_version, &operation.method_kind, &bytes)
        .map_err(|error| error.to_string())
}

fn payload_with_blob(operation: &ClaimedTelegramOutboxOperation) -> Result<Value, String> {
    let Some(blob) = operation.blob.as_ref() else {
        return Ok(operation.payload.clone());
    };
    let mut payload = operation.payload.clone();
    let file_name = blob.file_name.clone().unwrap_or_else(|| {
        format!(
            "{}.bin",
            hex::encode(&blob.sha256[..blob.sha256.len().min(8)])
        )
    });
    let upload = json!({
        "Name": file_name,
        "Bytes": BASE64_STANDARD.encode(&blob.bytes),
    });
    if let Some(pointer) = blob.metadata.get("payload_pointer").and_then(Value::as_str) {
        let target = payload
            .pointer_mut(pointer)
            .ok_or_else(|| format!("outbox blob payload pointer does not exist: {pointer}"))?;
        *target = upload;
        return Ok(payload);
    }

    let object = payload
        .as_object_mut()
        .ok_or_else(|| "outbox payload with a blob must be a JSON object".to_owned())?;
    let field = match TelegramOutboundMethodKind::from_storage_name(&operation.method_kind) {
        Some(TelegramOutboundMethodKind::SendPhoto) => {
            existing_field(object, &["File", "photo"]).unwrap_or("photo")
        }
        Some(TelegramOutboundMethodKind::SendAudio) => {
            existing_field(object, &["File", "audio"]).unwrap_or("audio")
        }
        Some(TelegramOutboundMethodKind::SendSticker) => {
            existing_field(object, &["File", "sticker"]).unwrap_or("sticker")
        }
        _ => {
            return Err(
                "outbox blob requires metadata.payload_pointer for this Telegram method".to_owned(),
            );
        }
    };
    object.insert(field.to_owned(), upload);
    Ok(payload)
}

fn existing_field<'a>(
    object: &serde_json::Map<String, Value>,
    names: &[&'a str],
) -> Option<&'a str> {
    names
        .iter()
        .copied()
        .find(|name| object.contains_key(*name))
}

fn reply_missing_replacement_payload(
    method: &TelegramOutboundMethod,
    current_payload: &Value,
) -> Option<Value> {
    if let Some(replacement) = replay_outbound_method_without_reply(method)
        && let Some((_, bytes)) = snapshot_outbound_method(&replacement)
        && let Ok(replacement) = serde_json::from_slice::<Value>(&bytes)
        && replacement != *current_payload
    {
        return Some(replacement);
    }

    let mut replacement = current_payload.clone();
    let object = replacement.as_object_mut()?;
    let mut changed = object.remove("ReplyParameters").is_some();
    changed |= object.remove("reply_parameters").is_some();
    changed |= object.remove("ReplyToMessageID").is_some();
    changed |= object.remove("reply_to_message_id").is_some();
    if let Some(options) = object.get_mut("options").and_then(Value::as_object_mut) {
        changed |= options.remove("reply_to_message_id").is_some();
        changed |= options.remove("reply_parameters").is_some();
        if options.contains_key("allow_sending_without_reply") {
            options.insert("allow_sending_without_reply".to_owned(), Value::Bool(false));
        }
    }
    changed.then_some(replacement)
}

/// Payloads for a second try when Telegram says that the target of the first is gone.
struct MissingTargetReplacements {
    reply: Option<Value>,
    /// Private chats only: a user who deleted a topic still gets the finished answer,
    /// outside the topics. In a group it would land in front of other people.
    topic: Option<Value>,
}

fn topic_missing_replacement_payload(
    method: &TelegramOutboundMethod,
    current_payload: &Value,
) -> Option<Value> {
    let mut replacement = reply_missing_replacement_payload(method, current_payload)
        .unwrap_or_else(|| current_payload.clone());
    let object = replacement.as_object_mut()?;
    let mut changed = object.remove("MessageThreadID").is_some();
    changed |= object.remove("message_thread_id").is_some();
    if let Some(options) = object.get_mut("options").and_then(Value::as_object_mut) {
        changed |= options.remove("message_thread_id").is_some();
    }
    changed.then_some(replacement)
}

async fn enqueue_ambiguity_reaction(
    store: &PostgresTelegramOutboxStore,
    operation: &ClaimedTelegramOutboxOperation,
) -> Result<bool, String> {
    let (Some(chat_id), Some(message_id)) = (operation.chat_id, operation.trigger_message_id)
    else {
        return Ok(false);
    };
    enqueue_ambiguity_reaction_fields(
        store,
        &operation.operation_id,
        operation.bot_id,
        chat_id,
        operation.thread_id,
        &operation.ordering_key,
        operation.causation_update_id,
        message_id,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_ambiguity_reaction_fields(
    store: &PostgresTelegramOutboxStore,
    source_operation_id: &str,
    bot_id: i64,
    chat_id: i64,
    thread_id: Option<i32>,
    ordering_key: &str,
    causation_update_id: Option<i64>,
    trigger_message_id: i64,
) -> Result<bool, String> {
    let method =
        build_message_reaction_method(chat_id, trigger_message_id, AMBIGUITY_REACTION_EMOJI);
    let command = OutboundCommand::try_from_method(method).map_err(|error| error.to_string())?;
    let (method_kind, payload_version, payload) = command
        .into_storage_parts()
        .map_err(|error| error.to_string())?;
    let batch_id = format!("{AMBIGUITY_REACTION_BATCH_PREFIX}{source_operation_id}");
    let queued = store
        .enqueue_batch(&TelegramOutboxBatchInput {
            content_policy: openplotva_storage::TelegramOutboxContentPolicy::Immutable,
            batch_id,
            bot_id,
            chat_id: Some(chat_id),
            thread_id,
            ordering_key: ordering_key.to_owned(),
            causation_update_id,
            dialog_job_id: None,
            trigger_message_id: Some(trigger_message_id),
            delivery_policy: TelegramDeliveryPolicy::TargetIdempotent,
            protected: true,
            priority: i32::MAX,
            parts: vec![TelegramOutboxPartInput {
                method_kind: method_kind.to_owned(),
                payload_version,
                payload,
                blob: None,
                available_at: OffsetDateTime::now_utc(),
                expires_at: None,
            }],
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(queued.parts.first().is_some_and(|part| part.inserted))
}

async fn run_outbox_maintenance<Jobs>(
    store: &PostgresTelegramOutboxStore,
    history: &PostgresHistoryStore,
    jobs: &Jobs,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    report.maintenance_passes = report.maintenance_passes.saturating_add(1);
    loop {
        match store.recover_expired_leases(OUTBOX_MAINTENANCE_LIMIT).await {
            Ok(recovered) => {
                report.recovered_retry_wait = report
                    .recovered_retry_wait
                    .saturating_add(recovered.retry_wait);
                report.recovered_ambiguous = report
                    .recovered_ambiguous
                    .saturating_add(recovered.ambiguous);
                report.recovered_expired =
                    report.recovered_expired.saturating_add(recovered.expired);
                let total = recovered
                    .retry_wait
                    .saturating_add(recovered.ambiguous)
                    .saturating_add(recovered.expired);
                if total < OUTBOX_MAINTENANCE_LIMIT as u64 {
                    break;
                }
            }
            Err(error) => {
                record_worker_error(report, format!("recover Telegram outbox leases: {error}"));
                break;
            }
        }
    }

    loop {
        match store.expire_due_operations(OUTBOX_MAINTENANCE_LIMIT).await {
            Ok(expired) => {
                report.expired = report.expired.saturating_add(expired);
                if expired < OUTBOX_MAINTENANCE_LIMIT as u64 {
                    break;
                }
            }
            Err(error) => {
                record_worker_error(report, format!("expire Telegram outbox rows: {error}"));
                break;
            }
        }
    }

    repair_pending_receipt_history(store, history, jobs, report).await;
    reconcile_ambiguity_reactions(store, report).await;
    reconcile_dialog_turn_delivery_states(store, report).await;
    reconcile_resolved_taskman_batches(store, jobs, report).await;
}

async fn repair_pending_receipt_history<Jobs>(
    store: &PostgresTelegramOutboxStore,
    history: &PostgresHistoryStore,
    jobs: &Jobs,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    let pending = match store
        .pending_history_receipts(OUTBOX_MAINTENANCE_LIMIT)
        .await
    {
        Ok(pending) => pending,
        Err(error) => {
            record_worker_error(report, format!("scan pending receipt history: {error}"));
            return;
        }
    };
    for receipt in pending {
        let entries = match telegram_receipt_history_entries(&receipt.receipt, receipt.bot_id) {
            Ok(entries) => entries,
            Err(error) => {
                record_worker_error(
                    report,
                    format!(
                        "decode receipt history for outbox {}: {error}",
                        receipt.outbox_id
                    ),
                );
                continue;
            }
        };
        match store
            .commit_pending_history(receipt.outbox_id, &entries)
            .await
        {
            Ok(true) => {
                for entry in &entries {
                    if let Err(error) = history.invalidate_chat_history_cache(entry.chat_id).await {
                        tracing::warn!(
                            %error,
                            chat_id = entry.chat_id,
                            outbox_id = receipt.outbox_id,
                            "repaired Telegram history but cache invalidation failed"
                        );
                    }
                }
                report.history_receipts_repaired =
                    report.history_receipts_repaired.saturating_add(1);
                resolve_batch(store, jobs, &receipt.batch_id, report).await;
            }
            Ok(false) => {}
            Err(error) => record_worker_error(
                report,
                format!(
                    "repair receipt history for outbox {}: {error}",
                    receipt.outbox_id
                ),
            ),
        }
    }
}

async fn reconcile_ambiguity_reactions(
    store: &PostgresTelegramOutboxStore,
    report: &mut TelegramOutboxWorkerReport,
) {
    let rows =
        match sqlx::query(openplotva_storage::telegram_outbox::SQL_MISSING_AMBIGUITY_REACTIONS)
            .bind(AMBIGUITY_REACTION_BATCH_PREFIX)
            .bind(i64::try_from(OUTBOX_MAINTENANCE_LIMIT).unwrap_or(1_000))
            .fetch_all(store.pool())
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                record_worker_error(
                    report,
                    format!("scan missing ambiguous-create reactions: {error}"),
                );
                return;
            }
        };

    for row in rows {
        let result = enqueue_ambiguity_reaction_fields(
            store,
            &row.get::<String, _>("operation_id"),
            row.get("bot_id"),
            row.get("chat_id"),
            row.get("thread_id"),
            &row.get::<String, _>("ordering_key"),
            row.get("causation_update_id"),
            row.get("trigger_message_id"),
        )
        .await;
        match result {
            Ok(true) => {
                report.ambiguity_reactions_queued =
                    report.ambiguity_reactions_queued.saturating_add(1);
            }
            Ok(false) => {}
            Err(error) => record_worker_error(
                report,
                format!("reconcile ambiguous-create reaction: {error}"),
            ),
        }
    }
}

async fn reconcile_dialog_turn_delivery_states(
    store: &PostgresTelegramOutboxStore,
    report: &mut TelegramOutboxWorkerReport,
) {
    let reconciled = sqlx::query(
        "WITH candidates AS ( \
             SELECT outcome.id, outcome.job_id, \
                    count(*) AS operation_count, \
                    count(*) FILTER (WHERE operation.state = 'delivered' AND operation.last_error_class IS DISTINCT FROM 'history_pending') = count(*) \
                        AS all_delivered, \
                    count(*) FILTER (WHERE operation.state = 'delivered' AND operation.last_error_class IS DISTINCT FROM 'history_pending') > 0 \
                        AS any_delivered, \
                    bool_or(operation.state = 'ambiguous') AS any_ambiguous, \
                    max(operation.confirmed_at) FILTER (WHERE operation.state = 'delivered' AND operation.last_error_class IS DISTINCT FROM 'history_pending') \
                        AS delivered_at, \
                    string_agg(DISTINCT operation.state, ',' ORDER BY operation.state) AS states \
             FROM dialog_turn_outcomes AS outcome \
             JOIN telegram_outbox AS operation ON operation.dialog_job_id = outcome.job_id \
             WHERE outcome.outcome = 'queued_for_delivery' \
               AND outcome.delivery_state IN ('legacy_unverified', 'queued') \
               AND outcome.created_at >= statement_timestamp() - interval '1 day' \
               AND NOT EXISTS ( \
                   SELECT 1 FROM telegram_outbox AS unresolved \
                   WHERE unresolved.dialog_job_id = outcome.job_id \
                     AND (unresolved.state IN ('pending', 'leased', 'retry_wait') \
                          OR unresolved.last_error_class = 'history_pending') \
               ) \
             GROUP BY outcome.id, outcome.job_id \
             ORDER BY outcome.id DESC \
             LIMIT $1 \
         ) \
         UPDATE dialog_turn_outcomes AS outcome \
         SET delivery_state = CASE \
                 WHEN candidates.all_delivered THEN 'delivered' \
                 WHEN candidates.any_ambiguous THEN 'ambiguous' \
                 WHEN candidates.any_delivered THEN 'partial' \
                 ELSE 'dead_letter' \
             END, \
             outbox_operation_ids = ARRAY( \
                 SELECT operation.operation_id \
                 FROM telegram_outbox AS operation \
                 WHERE operation.dialog_job_id = candidates.job_id \
                 ORDER BY operation.batch_id, operation.part_index \
             ), \
             telegram_message_ids = ARRAY( \
                 SELECT DISTINCT message.message_id \
                 FROM telegram_outbox AS operation \
                 CROSS JOIN LATERAL unnest(operation.telegram_message_ids) AS message(message_id) \
                 WHERE operation.dialog_job_id = candidates.job_id \
                 ORDER BY message.message_id \
             ), \
             sent_message_parts = CASE \
                 WHEN candidates.all_delivered \
                 THEN LEAST(candidates.operation_count, 2147483647)::integer \
                 ELSE outcome.sent_message_parts \
             END, \
             delivered_at = CASE \
                 WHEN candidates.all_delivered THEN candidates.delivered_at \
                 ELSE outcome.delivered_at \
             END, \
             delivery_error_class = CASE \
                 WHEN candidates.all_delivered THEN NULL \
                 WHEN candidates.any_ambiguous THEN 'ambiguous' \
                 WHEN candidates.any_delivered THEN 'partial' \
                 ELSE 'dead_letter' \
             END, \
             delivery_error = CASE \
                 WHEN candidates.all_delivered THEN NULL \
                 ELSE 'Telegram outbox reached terminal state(s): ' || candidates.states \
             END \
         FROM candidates \
         WHERE outcome.id = candidates.id",
    )
    .bind(DIALOG_DELIVERY_RECONCILE_LIMIT)
    .execute(store.pool())
    .await;
    match reconciled {
        Ok(result) => {
            report.delivery_outcomes_reconciled = report
                .delivery_outcomes_reconciled
                .saturating_add(result.rows_affected());
        }
        Err(error) => record_worker_error(
            report,
            format!("reconcile dialog turn delivery states: {error}"),
        ),
    }
}

async fn reconcile_resolved_taskman_batches<Jobs>(
    store: &PostgresTelegramOutboxStore,
    jobs: &Jobs,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    let batch_ids = match sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT operation.batch_id \
         FROM telegram_outbox AS operation \
         JOIN taskman_jobs AS job ON job.id = operation.dialog_job_id \
         WHERE job.status = 'waiting_delivery' \
           AND NOT EXISTS ( \
               SELECT 1 FROM telegram_outbox AS unresolved \
               WHERE unresolved.batch_id = operation.batch_id \
                 AND (unresolved.state IN ('pending', 'leased', 'retry_wait') \
                      OR unresolved.last_error_class = 'history_pending') \
           ) \
         ORDER BY operation.batch_id \
         LIMIT $1",
    )
    .bind(i64::try_from(OUTBOX_MAINTENANCE_LIMIT).unwrap_or(1_000))
    .fetch_all(store.pool())
    .await
    {
        Ok(batch_ids) => batch_ids,
        Err(error) => {
            record_worker_error(report, format!("scan resolved outbox batches: {error}"));
            return;
        }
    };
    for batch_id in batch_ids {
        resolve_batch(store, jobs, &batch_id, report).await;
    }
    let utility_batch_ids = match sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT opportunity.outbox_batch_id \
         FROM gradius_ad_opportunities AS opportunity \
         JOIN telegram_outbox AS operation ON operation.batch_id = opportunity.outbox_batch_id \
         WHERE (opportunity.integration_kind IN ('native_utility', 'native_generation') \
                OR opportunity.outbox_batch_id LIKE 'gradius-banner:v1:%') \
           AND opportunity.delivery_state = 'queued' \
           AND opportunity.outbox_batch_id IS NOT NULL \
           AND NOT EXISTS (SELECT 1 FROM telegram_outbox AS unresolved \
               WHERE unresolved.batch_id = operation.batch_id \
                 AND (unresolved.state IN ('pending', 'leased', 'retry_wait') \
                      OR unresolved.last_error_class = 'history_pending')) \
         ORDER BY opportunity.outbox_batch_id LIMIT $1",
    )
    .bind(i64::try_from(OUTBOX_MAINTENANCE_LIMIT).unwrap_or(1_000))
    .fetch_all(store.pool())
    .await
    {
        Ok(batch_ids) => batch_ids,
        Err(error) => {
            record_worker_error(
                report,
                format!("scan resolved Gradius utility batches: {error}"),
            );
            return;
        }
    };
    for batch_id in utility_batch_ids {
        resolve_batch(store, jobs, &batch_id, report).await;
    }
}

enum BatchResolution {
    Pending,
    Delivered { job_id: Option<i64> },
    Terminal { job_id: Option<i64>, error: String },
}

async fn batch_resolution(
    store: &PostgresTelegramOutboxStore,
    batch_id: &str,
) -> Result<BatchResolution, sqlx::Error> {
    let row = sqlx::query(
        "SELECT max(dialog_job_id) AS dialog_job_id, \
                count(*) FILTER (WHERE state = 'delivered' AND last_error_class IS DISTINCT FROM 'history_pending') = count(*) AS delivered, \
                count(*) FILTER (WHERE state IN ('pending', 'leased', 'retry_wait') OR last_error_class = 'history_pending') > 0 \
                    AS unresolved, \
                string_agg(DISTINCT state, ',' ORDER BY state) AS states \
         FROM telegram_outbox \
         WHERE batch_id = $1",
    )
    .bind(batch_id)
    .fetch_one(store.pool())
    .await?;
    let job_id: Option<i64> = row.try_get("dialog_job_id")?;
    let delivered: bool = row.try_get("delivered")?;
    let unresolved: bool = row.try_get("unresolved")?;
    let states: Option<String> = row.try_get("states")?;
    if unresolved || states.is_none() {
        return Ok(BatchResolution::Pending);
    }
    if delivered {
        return Ok(BatchResolution::Delivered { job_id });
    }
    Ok(BatchResolution::Terminal {
        job_id,
        error: format!(
            "Telegram outbox batch {batch_id} reached terminal state(s): {}",
            states.unwrap_or_else(|| "unknown".to_owned())
        ),
    })
}

async fn resolve_batch<Jobs>(
    store: &PostgresTelegramOutboxStore,
    jobs: &Jobs,
    batch_id: &str,
    report: &mut TelegramOutboxWorkerReport,
) where
    Jobs: TelegramOutboxJobResolver,
{
    match batch_resolution(store, batch_id).await {
        Ok(BatchResolution::Pending) => {}
        Ok(BatchResolution::Delivered { job_id: None }) => {
            if let Err(error) = jobs.complete_unlinked_batch(batch_id).await {
                record_worker_error(report, format!("confirm unlinked Telegram batch: {error}"));
            }
        }
        Ok(BatchResolution::Terminal {
            job_id: None,
            error,
        }) => {
            if let Err(failure) = jobs.fail_unlinked_batch(batch_id, &error).await {
                record_worker_error(report, format!("fail unlinked Telegram batch: {failure}"));
            }
        }
        Ok(BatchResolution::Delivered {
            job_id: Some(job_id),
        }) => match jobs.complete_job(job_id, batch_id).await {
            Ok(()) => report.jobs_completed = report.jobs_completed.saturating_add(1),
            Err(error) => record_worker_error(
                report,
                format!("complete taskman job after Telegram delivery: {error}"),
            ),
        },
        Ok(BatchResolution::Terminal {
            job_id: Some(job_id),
            error,
        }) => match jobs.fail_job(job_id, batch_id, &error).await {
            Ok(()) => report.jobs_failed = report.jobs_failed.saturating_add(1),
            Err(job_error) => record_worker_error(
                report,
                format!("fail taskman job after terminal Telegram delivery: {job_error}"),
            ),
        },
        Err(error) => {
            record_worker_error(report, format!("resolve Telegram outbox batch: {error}"));
        }
    }
}

fn record_worker_error(report: &mut TelegramOutboxWorkerReport, error: String) {
    report.errors = report.errors.saturating_add(1);
    report.last_error = Some(error.clone());
    tracing::warn!(%error, "Telegram outbox worker error");
}

async fn stop_requested_now<Stop>(stop: &mut Pin<&mut Stop>) -> bool
where
    Stop: Future<Output = ()>,
{
    tokio::select! {
        biased;
        () = stop.as_mut() => true,
        () = std::future::ready(()) => false,
    }
}

fn merge_worker_report(
    aggregate: &mut TelegramOutboxWorkerReport,
    report: TelegramOutboxWorkerReport,
) {
    aggregate.maintenance_passes = aggregate
        .maintenance_passes
        .saturating_add(report.maintenance_passes);
    aggregate.recovered_retry_wait = aggregate
        .recovered_retry_wait
        .saturating_add(report.recovered_retry_wait);
    aggregate.recovered_ambiguous = aggregate
        .recovered_ambiguous
        .saturating_add(report.recovered_ambiguous);
    aggregate.recovered_expired = aggregate
        .recovered_expired
        .saturating_add(report.recovered_expired);
    aggregate.expired = aggregate.expired.saturating_add(report.expired);
    aggregate.claimed = aggregate.claimed.saturating_add(report.claimed);
    aggregate.delivered = aggregate.delivered.saturating_add(report.delivered);
    aggregate.retried = aggregate.retried.saturating_add(report.retried);
    aggregate.ambiguous = aggregate.ambiguous.saturating_add(report.ambiguous);
    aggregate.dead_lettered = aggregate.dead_lettered.saturating_add(report.dead_lettered);
    aggregate.lease_lost = aggregate.lease_lost.saturating_add(report.lease_lost);
    aggregate.ambiguity_reactions_queued = aggregate
        .ambiguity_reactions_queued
        .saturating_add(report.ambiguity_reactions_queued);
    aggregate.jobs_completed = aggregate
        .jobs_completed
        .saturating_add(report.jobs_completed);
    aggregate.jobs_failed = aggregate.jobs_failed.saturating_add(report.jobs_failed);
    aggregate.delivery_outcomes_reconciled = aggregate
        .delivery_outcomes_reconciled
        .saturating_add(report.delivery_outcomes_reconciled);
    aggregate.history_receipts_repaired = aggregate
        .history_receipts_repaired
        .saturating_add(report.history_receipts_repaired);
    aggregate.errors = aggregate.errors.saturating_add(report.errors);
    if report.last_error.is_some() {
        aggregate.last_error = report.last_error;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openplotva_storage::database as sqlx;

    struct UtilityReceiptTransport {
        already_edited: bool,
        reply_missing: bool,
        chat_id: i64,
        sent: Mutex<Vec<Value>>,
    }

    impl TelegramOutboxTransport for UtilityReceiptTransport {
        fn execute<'a>(&'a self, command: OutboundCommand) -> TelegramOutboxTransportFuture<'a> {
            Box::pin(async move {
                let (_, _, payload) = command
                    .into_storage_parts()
                    .expect("persisted text command");
                let receiver = payload
                    .get("ephemeral_message_parameters")
                    .and_then(|value| value["receiver_user_id"].as_i64());
                self.sent.lock().expect("sent commands").push(payload);
                if self.reply_missing {
                    return Err(TelegramOutboundExecuteError::Rich(RichApiError::Api {
                        code: 400,
                        description: if receiver.is_some() {
                            "Bad Request: bot is not a chat administrator"
                        } else {
                            "Bad Request: message to be replied not found"
                        }
                        .to_owned(),
                        retry_after: None,
                    }));
                }
                if self.already_edited {
                    return Err(TelegramOutboundExecuteError::Rich(RichApiError::Api {
                        code: 400,
                        description: "Bad Request: message is not modified".to_owned(),
                        retry_after: None,
                    }));
                }
                let mut response = json!({"message_id":982,"date":1,
                "chat": if self.chat_id < 0 {
                    json!({"id":self.chat_id,"type":"supergroup","title":"Group"})
                } else {
                    json!({"id":self.chat_id,"type":"private","first_name":"Test"})
                }});
                if let Some(receiver) = receiver {
                    response["message_id"] = json!(0);
                    response["ephemeral_message_id"] = json!(982);
                    response["receiver_user"] =
                        json!({"id":receiver,"is_bot":false,"first_name":"User"});
                    response["chat"] =
                        json!({"id":self.chat_id,"type":"supergroup","title":"Group"});
                }
                let message = serde_json::from_value(response).expect("Telegram receipt");
                Ok(TelegramOutboundResponse::Message(Box::new(message)))
            })
        }
    }

    #[tokio::test]
    async fn postgres_gradius_receipts_confirm_delivery_and_recover_missed_callbacks()
    -> Result<(), Box<dyn std::error::Error>> {
        use openplotva_storage::gradius_ads::{GradiusAdOpportunityInput, GradiusStoredAd};

        let Ok(dsn) = std::env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&dsn)
            .await?;
        openplotva_storage::run_migrations_on(&pool).await?;
        let ledger = PostgresGradiusAdStore::new(pool.clone());
        let store = PostgresTelegramOutboxStore::new(pool.clone());
        let history = PostgresHistoryStore::new(pool.clone());
        let (queue, _) = SharedTaskQueueRuntime::load_from_postgres_with_id_allocator(
            openplotva_storage::PostgresTaskQueueStore::new(pool.clone()),
            openplotva_taskman::TaskQueueIdAllocator::default(),
        )
        .await?;
        let resolver = RunAwareTelegramOutboxJobResolver::new(
            queue,
            crate::runtime_llm_runs::RuntimeLlmRunBuffer::new(4),
            ledger.clone(),
            store.clone(),
            None,
        );
        for (already_edited, reply_missing, generation_group, ephemeral) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, true),
            (false, true, true, true),
            (false, false, true, false),
        ] {
            let chat_id = if already_edited || generation_group {
                -9_820_825_960_i64
            } else {
                9_820_825_960
            };
            let source = if already_edited {
                "checkin-final"
            } else {
                "image-job"
            };
            let batch_id = format!("gradius-utility:v1:7:{source}:receipt-test");
            sqlx::query("DELETE FROM telegram_outbox WHERE batch_id = $1")
                .bind(&batch_id)
                .execute(&pool)
                .await?;
            sqlx::query("DELETE FROM gradius_ad_opportunities WHERE chat_id = $1")
                .bind(chat_id)
                .execute(&pool)
                .await?;
            let now = OffsetDateTime::now_utc();
            let reservation = ledger
                .reserve_opportunity(GradiusAdOpportunityInput {
                    opportunity_key: format!("{source}:receipt-test"),
                    attempt_key: "attempt-1".to_owned(),
                    dialog_job_id: None,
                    integration_kind: if already_edited {
                        "native_utility"
                    } else {
                        "native_generation"
                    }
                    .to_owned(),
                    user_id: 9_820_825_960,
                    chat_id,
                    thread_id: 0,
                    model_version: None,
                    completed_at: now,
                })
                .await?;
            let opportunity_id = reservation.opportunity_id();
            ledger
                .finish_ad(
                    opportunity_id,
                    1,
                    GradiusStoredAd {
                        markdown: "Offer".to_owned(),
                        rendered_html: "📢 Offer".to_owned(),
                        selected_placement: json!({"type": "native-text-ad"}),
                        insert_index: None,
                        show_price: Some(0.25),
                        click_price: None,
                        prepared_at: now,
                        shown_at: None,
                    },
                )
                .await?;
            let checkin_job_id = if already_edited {
                let queue = resolver.jobs.queue();
                let job_id = queue.assign(
                    openplotva_taskman::CONTROL_QUEUE_NAME,
                    openplotva_taskman::new_control_job_at(
                        openplotva_taskman::ControlJobParams {
                            chat_id,
                            message_id: 76,
                            user_id: 9_820_825_960,
                            data: openplotva_taskman::ControlJobData {
                                kind: openplotva_taskman::ControlKind::Checkin,
                                ..Default::default()
                            },
                            user_full_name: "Test".into(),
                            thread_id: None,
                        },
                        now,
                    ),
                );
                queue
                    .dequeue_matching(
                        openplotva_taskman::CONTROL_QUEUE_NAME,
                        "checkin-test",
                        now,
                        |_| true,
                    )
                    .expect("control job");
                queue.wait_for_delivery(job_id)?;
                resolver.jobs.durability_barrier(job_id).await?;
                Some(job_id)
            } else {
                None
            };
            let batch_id = if let Some(job_id) = checkin_job_id {
                format!(
                    "gradius-utility:v1:7:{}",
                    crate::checkin::checkin_delivery_source(job_id)
                )
            } else {
                batch_id
            };
            let method = if already_edited {
                TelegramOutboundMethod::from(openplotva_telegram::EditRichMessage {
                    chat_id,
                    message_id: 77,
                    html: "<h2>Winner</h2><hr/>📢 Offer".to_owned(),
                    reply_markup: None,
                })
            } else if generation_group {
                let mut payload = json!({"chat_id": chat_id, "text": "📢 Offer", "parse_mode": "HTML", "link_preview_options": {"is_disabled": true}, "reply_parameters": {"message_id": 77, "allow_sending_without_reply": false}});
                if ephemeral {
                    payload["ephemeral_message_parameters"] =
                        json!({"receiver_user_id": 9_820_825_960_i64});
                }
                OutboundCommand::decode(
                    openplotva_telegram::OUTBOUND_COMMAND_PAYLOAD_VERSION,
                    "sendMessage",
                    &serde_json::to_vec(&payload)?,
                )?
                .into_method()
            } else {
                TelegramOutboundMethod::from(crate::gradius_utility_outbox::image_ad_message(
                    chat_id,
                    9_820_825_960,
                    if ephemeral {
                        crate::gradius_utility_outbox::ImageAdDelivery::Ephemeral
                    } else {
                        crate::gradius_utility_outbox::ImageAdDelivery::Persistent
                    },
                    None,
                    77,
                    "📢 Offer",
                )?)
            };
            let (method_kind, payload_version, payload) =
                OutboundCommand::try_from_method(method)?.into_storage_parts()?;
            ledger
                .enqueue_utility_ad(
                    opportunity_id,
                    &TelegramOutboxBatchInput {
                        content_policy: openplotva_storage::TelegramOutboxContentPolicy::Immutable,
                        batch_id: batch_id.clone(),
                        bot_id: 7,
                        chat_id: Some(chat_id),
                        thread_id: None,
                        ordering_key: batch_id.clone(),
                        causation_update_id: None,
                        dialog_job_id: checkin_job_id,
                        trigger_message_id: Some(77),
                        delivery_policy: if already_edited {
                            TelegramDeliveryPolicy::TargetIdempotent
                        } else {
                            TelegramDeliveryPolicy::Create
                        },
                        protected: true,
                        priority: 999,
                        parts: vec![TelegramOutboxPartInput {
                            method_kind: method_kind.to_owned(),
                            payload_version,
                            payload,
                            blob: None,
                            available_at: now,
                            expires_at: None,
                        }],
                    },
                )
                .await?;
            let transport = UtilityReceiptTransport {
                already_edited,
                reply_missing,
                chat_id,
                sent: Mutex::new(vec![]),
            };
            let operation = store
                .claim_operations("utility-receipt-test", 1)
                .await?
                .remove(0);
            assert_eq!(operation.batch_id, batch_id);
            let mut report = TelegramOutboxWorkerReport::default();
            process_claimed_operation(
                &store,
                &history,
                &transport,
                &resolver,
                operation,
                &TelegramOutboxWorkerConfig::default(),
                &mut report,
            )
            .await;
            assert_eq!(
                report.delivered,
                u64::from(!reply_missing),
                "{:?}",
                report.last_error
            );
            assert_eq!(report.retried, 0);
            assert_eq!(report.errors, 0, "{:?}", report.last_error);
            let sent = transport.sent.lock().expect("sent commands").clone();
            assert_eq!(sent.len(), 1);
            if already_edited {
                assert_eq!(sent[0]["html"], "<h2>Winner</h2><hr/>📢 Offer");
                assert!(sent[0].get("link_preview_options").is_none());
                assert!(sent[0].get("text").is_none());
            } else {
                assert_eq!(sent[0]["link_preview_options"]["is_disabled"], true);
                assert_eq!(sent[0]["reply_parameters"]["message_id"], 77);
                if ephemeral {
                    assert_eq!(
                        sent[0]["ephemeral_message_parameters"]["receiver_user_id"],
                        9_820_825_960_i64
                    );
                } else {
                    assert!(sent[0].get("ephemeral_message_parameters").is_none());
                }
            }
            let shown: Option<OffsetDateTime> =
                sqlx::query_scalar("SELECT shown_at FROM gradius_ad_opportunities WHERE id = $1")
                    .bind(opportunity_id)
                    .fetch_one(&pool)
                    .await?;
            if reply_missing {
                assert!(shown.is_none());
                assert_eq!(report.dead_lettered, 1);
                let state: String = sqlx::query_scalar(
                    "SELECT delivery_state FROM gradius_ad_opportunities WHERE id = $1",
                )
                .bind(opportunity_id)
                .fetch_one(&pool)
                .await?;
                assert_eq!(state, "failed");
                sqlx::query("DELETE FROM telegram_outbox WHERE batch_id = $1")
                    .bind(&batch_id)
                    .execute(&pool)
                    .await?;
                sqlx::query("DELETE FROM gradius_ad_opportunities WHERE chat_id = $1")
                    .bind(chat_id)
                    .execute(&pool)
                    .await?;
                continue;
            }
            if let Some(job_id) = checkin_job_id {
                let records = resolver.jobs.queue().records();
                let record = records
                    .iter()
                    .find(|record| record.id == job_id)
                    .expect("checkin");
                assert_eq!(record.status, openplotva_taskman::JobStatus::Completed);
                assert_eq!(record.result_message_id, Some(77));
            }
            assert!(shown.is_some());
            resolver.complete_unlinked_batch(&batch_id).await?;
            let repeated: Option<OffsetDateTime> =
                sqlx::query_scalar("SELECT shown_at FROM gradius_ad_opportunities WHERE id = $1")
                    .bind(opportunity_id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(shown, repeated);
            sqlx::query("UPDATE gradius_ad_opportunities SET delivery_state = 'queued', delivered_at = NULL, shown_at = NULL WHERE id = $1")
                .bind(opportunity_id).execute(&pool).await?;
            reconcile_resolved_taskman_batches(&store, &resolver, &mut report).await;
            let recovered: bool = sqlx::query_scalar("SELECT delivery_state = 'delivered' AND shown_at IS NOT NULL FROM gradius_ad_opportunities WHERE id = $1")
                .bind(opportunity_id).fetch_one(&pool).await?;
            assert!(recovered);
            sqlx::query("DELETE FROM telegram_outbox WHERE batch_id = $1")
                .bind(&batch_id)
                .execute(&pool)
                .await?;
            sqlx::query("DELETE FROM gradius_ad_opportunities WHERE chat_id = $1")
                .bind(chat_id)
                .execute(&pool)
                .await?;
            if let Some(job_id) = checkin_job_id {
                sqlx::query("DELETE FROM taskman_jobs WHERE id = $1")
                    .bind(job_id)
                    .execute(&pool)
                    .await?;
            }
        }
        Ok(())
    }

    #[test]
    fn worker_metrics_publish_liveness_and_recent_errors() {
        let metrics = TelegramOutboxWorkerMetrics::default();
        let mut report = TelegramOutboxWorkerReport::default();

        metrics.publish(true, &report);
        assert!(metrics.snapshot().running);
        assert_eq!(metrics.snapshot().last_error_unix_ms, None);

        report.errors = 1;
        report.last_error = Some("database unavailable".to_owned());
        metrics.publish(true, &report);
        assert!(metrics.snapshot().last_error_unix_ms.is_some());
        assert_eq!(metrics.snapshot().report, report);

        metrics.publish(false, &report);
        assert!(!metrics.snapshot().running);
    }

    #[test]
    fn method_kind_parser_accepts_storage_and_bot_api_labels() {
        assert_eq!(
            TelegramOutboundMethodKind::from_storage_name("sendMessage"),
            Some(TelegramOutboundMethodKind::SendMessage)
        );
        assert_eq!(
            TelegramOutboundMethodKind::from_storage_name("SetMessageReaction"),
            Some(TelegramOutboundMethodKind::SetMessageReaction)
        );
        assert_eq!(
            TelegramOutboundMethodKind::from_storage_name("unknown"),
            None
        );
    }

    #[test]
    fn only_the_final_dialog_answer_batch_can_recover_gradius_delivery() {
        assert!(is_final_dialog_answer_batch(
            "dialog-answer:v1:42:7001",
            7001
        ));
        assert!(!is_final_dialog_answer_batch(
            "dialog-intermediate:v1:42:7001:1",
            7001
        ));
        assert!(!is_final_dialog_answer_batch(
            "dialog-answer:v1:42:7002",
            7001
        ));
    }

    #[test]
    fn reply_missing_replacement_removes_reply_parameters() {
        let method = TelegramOutboundMethod::from(
            carapax::types::SendMessage::new(42, "hello")
                .with_reply_parameters(carapax::types::ReplyParameters::new(7).with_chat_id(42)),
        );
        let (_, bytes) = snapshot_outbound_method(&method).expect("snapshot");
        let original: Value = serde_json::from_slice(&bytes).expect("payload");

        let replacement =
            reply_missing_replacement_payload(&method, &original).expect("replacement payload");

        assert_ne!(replacement, original);
        assert!(replay_outbound_method_without_reply(&method).is_some());
        assert!(
            replacement.get("ReplyParameters").is_none()
                && replacement.get("reply_parameters").is_none()
        );
    }

    #[test]
    fn reply_missing_replacement_handles_form_method_payloads() {
        let method = TelegramOutboundMethod::from(carapax::types::SendPhoto::new(
            42,
            carapax::types::InputFile::file_id("photo-id"),
        ));
        let original = json!({
            "chat_id": 42,
            "photo": "photo-id",
            "reply_parameters": {"message_id": 7}
        });

        let replacement =
            reply_missing_replacement_payload(&method, &original).expect("replacement payload");

        assert!(replacement.get("reply_parameters").is_none());
        assert_eq!(replacement["photo"], "photo-id");
    }

    #[test]
    fn topic_missing_replacement_drops_the_topic_and_the_reply() {
        let method = TelegramOutboundMethod::from(
            carapax::types::SendMessage::new(42, "answer").with_message_thread_id(7),
        );
        let (_, bytes) = snapshot_outbound_method(&method).expect("snapshot");
        let original = serde_json::from_slice::<Value>(&bytes).expect("payload");
        let replacement =
            topic_missing_replacement_payload(&method, &original).expect("replacement payload");
        let bytes = serde_json::to_vec(&replacement).expect("bytes");
        let replayed = openplotva_telegram::replay_outbound_method(method.kind(), &bytes)
            .expect("replayed method");
        let TelegramOutboundMethod::SendMessage(replayed) = replayed else {
            panic!("expected sendMessage");
        };
        let wire = serde_json::to_value(replayed).expect("wire payload");
        assert_eq!(wire["text"], "answer");
        assert!(wire.get("message_thread_id").is_none());

        let photo = TelegramOutboundMethod::from(carapax::types::SendPhoto::new(
            42,
            carapax::types::InputFile::file_id("photo-id"),
        ));
        let replacement = topic_missing_replacement_payload(
            &photo,
            &json!({
                "chat_id": 42,
                "photo": "photo-id",
                "message_thread_id": 7,
                "reply_parameters": {"message_id": 7}
            }),
        );
        assert_eq!(
            replacement,
            Some(json!({"chat_id": 42, "photo": "photo-id"}))
        );
        assert_eq!(
            topic_missing_replacement_payload(&photo, &json!({"chat_id": 42, "photo": "photo-id"})),
            None
        );
    }

    #[test]
    fn retry_jitter_is_stable_and_bounded() {
        let first = deterministic_retry_jitter_ms("tgop:v1:abc");
        assert_eq!(first, deterministic_retry_jitter_ms("tgop:v1:abc"));
        assert!(first < 250);
    }

    #[test]
    fn definitive_telegram_rejections_are_not_ambiguous() {
        assert!(!delivery_outcome_is_ambiguous(
            "create",
            OutboundSendErrorClass::TerminalPermission,
        ));
        assert!(!delivery_outcome_is_ambiguous(
            "create",
            OutboundSendErrorClass::TerminalBadRequest,
        ));
        assert!(delivery_outcome_is_ambiguous(
            "create",
            OutboundSendErrorClass::TerminalOther,
        ));
    }

    #[test]
    fn send_timeout_preserves_delivery_safety_policy() {
        assert_eq!(
            send_timeout_disposition("create", 1, 8),
            SendTimeoutDisposition::Ambiguous
        );
        assert_eq!(
            send_timeout_disposition("financial", 1, 8),
            SendTimeoutDisposition::Ambiguous
        );
        assert_eq!(
            send_timeout_disposition("target_idempotent", 1, 8),
            SendTimeoutDisposition::Retry
        );
        assert_eq!(
            send_timeout_disposition("ephemeral", 8, 8),
            SendTimeoutDisposition::DeadLetter
        );
    }

    #[test]
    fn outbox_timing_defaults_derive_from_the_one_minute_send_deadline() {
        let config = TelegramOutboxWorkerConfig::default();

        assert_eq!(config.send_timeout(), Duration::from_secs(60));
        assert_eq!(config.lease_renew_interval * 3, config.send_timeout());
        assert_eq!(config.maintenance_interval * 2, config.send_timeout());
    }

    #[tokio::test(start_paused = true)]
    async fn send_deadline_uses_one_virtual_minute_without_wall_clock_delay() {
        let started = tokio::time::Instant::now();

        let result = enforce_send_deadline(
            TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT,
            std::future::pending::<()>(),
        )
        .await;

        assert_eq!(result, Err(SendDeadlineExceeded));
        assert_eq!(
            started.elapsed(),
            TELEGRAM_OUTBOX_WORKER_DEFAULT_SEND_TIMEOUT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn send_deadline_accepts_short_injected_test_intervals() {
        let started = tokio::time::Instant::now();

        let result =
            enforce_send_deadline(Duration::from_secs(1), std::future::pending::<()>()).await;

        assert_eq!(result, Err(SendDeadlineExceeded));
        assert_eq!(started.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_lease_renewal_does_not_delay_telegram_receipt() {
        let started = tokio::time::Instant::now();
        let response = Box::pin(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let message = serde_json::from_value(json!({
                "message_id": 91, "date": 1,
                "chat": {"id": 42, "type": "private", "first_name": "Test"}
            }))
            .expect("message");
            Ok(TelegramOutboundResponse::Message(Box::new(message)))
        });
        let renewal = async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            std::future::pending::<()>().await;
        };

        let result = await_leased_response(response, renewal, Duration::from_secs(60)).await;

        let LeasedExecution::Response(Ok(response)) = result else {
            panic!("receipt must win while renewal is blocked");
        };
        assert_eq!(telegram_response_receipt(response).message_ids, vec![91]);
        assert_eq!(started.elapsed(), Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_lease_renewal_does_not_hide_send_deadline() {
        let started = tokio::time::Instant::now();
        let renewal = async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            std::future::pending::<()>().await;
        };

        let result = await_leased_response(
            Box::pin(std::future::pending()),
            renewal,
            Duration::from_secs(60),
        )
        .await;

        assert!(matches!(result, LeasedExecution::TimedOut));
        assert_eq!(started.elapsed(), Duration::from_secs(60));
    }

    #[tokio::test(start_paused = true)]
    async fn lost_lease_cancels_pending_send_before_deadline() {
        let started = tokio::time::Instant::now();

        let result = await_leased_response(
            Box::pin(std::future::pending()),
            tokio::time::sleep(Duration::from_secs(5)),
            Duration::from_secs(60),
        )
        .await;

        assert!(matches!(result, LeasedExecution::LeaseLost));
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    #[test]
    fn message_receipt_preserves_real_message_id() {
        let message: carapax::types::Message = serde_json::from_value(json!({
            "message_id": 91,
            "date": 1,
            "chat": {"id": 42, "type": "private", "first_name": "Test"}
        }))
        .expect("message");

        let receipt =
            telegram_response_receipt(TelegramOutboundResponse::Message(Box::new(message)));

        assert_eq!(receipt.message_ids, vec![91]);
        assert_eq!(receipt.value["kind"], "message");
    }

    #[test]
    fn ephemeral_receipt_retains_private_identifiers_without_shared_history() {
        let message: carapax::types::Message = serde_json::from_value(json!({
            "message_id":0,"ephemeral_message_id":91,
            "receiver_user":{"id":42,"is_bot":false,"first_name":"User"},
            "from":{"id":7,"is_bot":true,"first_name":"Plotva"},
            "date":1,"chat":{"id":-100,"type":"supergroup","title":"Group"},"text":"Private offer"
        }))
        .expect("ephemeral response");
        let response = TelegramOutboundResponse::Message(Box::new(message));
        assert!(telegram_response_history_entries(&response, 7).is_empty());
        let receipt = telegram_response_receipt(response);
        assert!(receipt.message_ids.is_empty());
        assert_eq!(receipt.value["response"]["ephemeral_message_id"], 91);
        assert_eq!(receipt.value["response"]["receiver_user"]["id"], 42);
        assert!(
            telegram_receipt_history_entries(&receipt.value, 7)
                .expect("recovered receipt")
                .is_empty()
        );
    }

    #[test]
    fn message_receipt_builds_model_history_from_confirmed_telegram_message() {
        let message: carapax::types::Message = serde_json::from_value(json!({
            "message_id": 92,
            "from": {"id": 7, "is_bot": true, "first_name": "Plotva"},
            "date": 1,
            "chat": {"id": 42, "type": "private", "first_name": "Test"},
            "text": "confirmed text"
        }))
        .expect("message");
        let response = TelegramOutboundResponse::Message(Box::new(message));

        let entries = telegram_response_history_entries(&response, 7);

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].chat_id, 42);
        assert_eq!(entries[0].message_id, 92);
        assert_eq!(entries[0].entry_id, "msg:92");
        assert_eq!(entries[0].role, "model");
        assert_eq!(entries[0].payload["text"], "confirmed text");
    }

    #[test]
    fn edit_receipt_updates_model_history_and_is_repairable() {
        let message: carapax::types::Message = serde_json::from_value(json!({
            "message_id": 93,
            "from": {"id": 7, "is_bot": true, "first_name": "Plotva"},
            "date": 2,
            "edit_date": 3,
            "chat": {"id": 42, "type": "private", "first_name": "Test"},
            "text": "edited text"
        }))
        .expect("message");
        let response =
            TelegramOutboundResponse::EditMessage(EditMessageResult::Message(Box::new(message)));
        let receipt = telegram_response_receipt(response.clone());

        let direct = telegram_response_history_entries(&response, 7);
        let repaired = telegram_receipt_history_entries(&receipt.value, 7).expect("receipt");

        assert_eq!(direct, repaired);
        assert_eq!(direct.len(), 1);
        assert_eq!(direct[0].entry_id, "msg:93");
        assert_eq!(direct[0].payload["text"], "edited text");
    }
}
