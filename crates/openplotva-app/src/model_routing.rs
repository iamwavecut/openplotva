//! Bridge between the persisted routing snapshot and the in-memory control plane.
//!
//! [`build_routing_table`] turns a [`RoutingSnapshot`] (raw DB rows) into the
//! DB-free [`RoutingTable`] the router serves. It is a pure function so it can be
//! unit-tested without a database; [`load_routing_table`] and [`reload_router`]
//! wrap it with the storage read and the atomic `ArcSwap` publish.

use openplotva_storage::database as sqlx;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use openplotva_config::AppConfig;
use openplotva_llm::router::table::Role;
use openplotva_llm::router::triggers::{TriggerCondition, TriggerSpec};
use openplotva_llm::router::{
    BreakerConfig, Candidate, InferenceOverrides, Kind, LanePriority, ModelRow, PoolSpec,
    ProviderRow, RetryBudget, RouterHandle, RoutingTable, Scope, WorkflowRoute,
};
use openplotva_storage::StorageError;
use openplotva_storage::app_settings::{app_setting_present, upsert_app_setting};
use openplotva_storage::llm_routing::begin_bootstrap_update;
use openplotva_storage::llm_routing::{
    AssignmentInput, AssignmentRecord, ModelInput, ModelRecord, ProviderInput, ProviderRecord,
    RoutingSnapshot, TriggerInput, TriggerRecord, WorkflowRecord, insert_assignment, insert_model,
    insert_provider, insert_trigger, insert_workflow_if_missing, list_assignments, list_models,
    list_pools, list_providers, load_snapshot, set_model_pool, update_assignment, update_model,
    update_provider,
};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};

/// Read the snapshot and build a routing table in one step.
pub async fn load_routing_table(pool: &PgPool) -> Result<RoutingTable, StorageError> {
    let snapshot = load_snapshot(pool).await?;
    Ok(build_routing_table(&snapshot))
}

/// Rebuild the table from the database and publish it atomically.
pub async fn reload_router(handle: &RouterHandle, pool: &PgPool) -> Result<(), StorageError> {
    let table = load_routing_table(pool).await?;
    handle.store(table);
    Ok(())
}

const SEEDED_KEY: &str = "llm.routing.seeded";

/// Wire-payload protocols a provider can speak. Discovery resolution stays
/// orthogonal (presence of `discovery_service_name`); these name the request
/// shape the runtime sends.
pub const PROTOCOL_OPENAI_COMPAT: &str = "openai_compat";
pub const PROTOCOL_GENKIT: &str = "genkit";
pub const PROTOCOL_ACESTEP: &str = "acestep";
pub const PROTOCOL_DISCOVERY_JOBS: &str = "discovery_jobs";
pub const PROTOCOL_DISCOVERY_DRAW: &str = "discovery_draw";
pub const PROTOCOL_DISCOVERY_ASR: &str = "discovery_asr";
pub const PROTOCOL_PRIVACY_FILTER: &str = "privacy_filter";

/// Insert one provider plus one model and return their ids.
async fn seed_provider_model(
    pool: &mut PgConnection,
    provider: ProviderInput,
    model_name: &str,
    base_url: Option<&str>,
    capabilities: &[&str],
    embedding_dim: Option<i32>,
) -> Result<i64, StorageError> {
    let provider_id = insert_provider(&mut *pool, &provider).await?;
    let model = ModelInput {
        provider_id,
        model_name: model_name.to_owned(),
        display_name: None,
        base_url: base_url.map(str::to_owned),
        capabilities: capabilities.iter().map(|c| (*c).to_owned()).collect(),
        embedding_dim,
        pool_id: None,
        enabled: true,
        config: json!({}),
    };
    insert_model(&mut *pool, &model).await
}

fn chat_provider(
    name: &str,
    protocol: &str,
    api_key_ref: &str,
    discovery: Option<(&str, &str, &str)>,
) -> ProviderInput {
    let (endpoint, service, ep) = match discovery {
        Some((base, svc, epn)) => (
            Some(base.to_owned()),
            Some(svc.to_owned()),
            Some(epn.to_owned()),
        ),
        None => (None, None, None),
    };
    ProviderInput {
        name: name.to_owned(),
        kind: "chat".to_owned(),
        protocol: Some(protocol.to_owned()),
        runtime_hint: None,
        endpoint,
        discovery_service_name: service,
        discovery_endpoint_name: ep,
        api_key_ref: Some(api_key_ref.to_owned()),
        api_key_encrypted: None,
        enabled: true,
        config: json!({}),
    }
}

async fn seed_primary(
    pool: &mut PgConnection,
    workflow: &str,
    model_id: i64,
    weight: Option<i32>,
) -> Result<i64, StorageError> {
    insert_assignment(
        &mut *pool,
        &AssignmentInput {
            workflow_key: workflow.to_owned(),
            scope: "global".to_owned(),
            role: "primary".to_owned(),
            provider_model_id: model_id,
            weight,
            fallback_order: None,
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        },
    )
    .await
}

/// Populate the routing tables from the resolved env config on first boot so the
/// big-bang cutover is behavior-neutral. Guarded by `app_settings['llm.routing.seeded']`;
/// returns `Ok(true)` if it seeded, `Ok(false)` if already seeded. Reproduces the
/// current dialog behavior (aifarm primary, genkit fallback, genkit overflow at the
/// 30/20 watermark) and seeds a primary for every other workflow. The genkit fallback
/// model mirrors `genkit_runtime_default_model` (the flash-lite default every other
/// genkit flow already uses), never the heavier `gemini-2.5-flash`. A `gemini` provider
/// mirroring that model is seeded but unassigned so an operator can switch the dialog
/// overflow to it from the admin panel in one step.
pub async fn seed_routing_from_env(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, SEEDED_KEY).await? {
        return Ok(false);
    }

    let discovery_base = config.llm.discovery.base_url.as_str();
    let dialog = &config.llm.dialog;

    // --- chat providers/models ---
    let aifarm_model = seed_provider_model(
        pool,
        chat_provider(
            "aifarm",
            PROTOCOL_OPENAI_COMPAT,
            "DIALOG_API_KEY",
            Some((
                discovery_base,
                dialog.discovery_service_name.as_str(),
                dialog.discovery_endpoint_name.as_str(),
            )),
        ),
        dialog.model.as_str(),
        None,
        &["chat", "tools"],
        None,
    )
    .await?;

    // The genkit dialog fallback uses the same model every other genkit flow resolves to
    // (flash-lite by default), so the cutover never introduces the heavier gemini-2.5-flash.
    let genkit_default = crate::memory_runtime::genkit_runtime_default_model(config);
    let genkit_model = seed_provider_model(
        pool,
        chat_provider("genkit", PROTOCOL_GENKIT, "GOOGLEAI_KEY", None),
        genkit_default.as_str(),
        None,
        &["chat", "tools"],
        None,
    )
    .await?;

    // Proprietary Gemini overflow target, available for the operator to assign.
    let _gemini_model = seed_provider_model(
        pool,
        chat_provider("gemini", PROTOCOL_GENKIT, "GOOGLEAI_KEY", None),
        genkit_default.as_str(),
        None,
        &["chat", "tools"],
        None,
    )
    .await?;

    // --- non-chat providers/models ---
    let vision_model = seed_provider_model(
        pool,
        ProviderInput {
            name: "aifarm-vision".to_owned(),
            kind: "vision".to_owned(),
            protocol: Some(PROTOCOL_OPENAI_COMPAT.to_owned()),
            runtime_hint: None,
            endpoint: Some(discovery_base.to_owned()),
            discovery_service_name: Some(config.vision.discovery_service_name.clone()),
            discovery_endpoint_name: Some(config.vision.discovery_endpoint_name.clone()),
            api_key_ref: Some("DIALOG_API_KEY".to_owned()),
            api_key_encrypted: None,
            enabled: true,
            config: json!({}),
        },
        config.vision.model.as_str(),
        None,
        &["vision"],
        None,
    )
    .await?;

    let embedding_model = seed_provider_model(
        pool,
        ProviderInput {
            name: "aifarm-embed".to_owned(),
            kind: "embedding".to_owned(),
            protocol: Some(PROTOCOL_DISCOVERY_JOBS.to_owned()),
            runtime_hint: None,
            endpoint: Some(discovery_base.to_owned()),
            discovery_service_name: Some(config.memory.embedder_service_name.clone()),
            discovery_endpoint_name: Some(config.memory.embedder_endpoint_name.clone()),
            api_key_ref: None,
            api_key_encrypted: None,
            enabled: true,
            config: json!({}),
        },
        config.memory.embedding_model.as_str(),
        None,
        &["embedding"],
        Some(512),
    )
    .await?;

    let music_model = seed_provider_model(
        pool,
        ProviderInput {
            name: "acestep".to_owned(),
            kind: "music".to_owned(),
            protocol: Some(PROTOCOL_ACESTEP.to_owned()),
            runtime_hint: None,
            endpoint: Some(config.music.acestep.base_url.clone()),
            discovery_service_name: None,
            discovery_endpoint_name: None,
            api_key_ref: Some("ACESTEP_API_KEY".to_owned()),
            api_key_encrypted: None,
            enabled: config.music.acestep.enabled,
            config: json!({ "api_mode": config.music.acestep.api_mode }),
        },
        config.music.acestep.model.as_str(),
        None,
        &["music"],
        None,
    )
    .await?;

    let image_model = seed_provider_model(
        pool,
        ProviderInput {
            name: DRAW_API_PROVIDER.to_owned(),
            kind: "image".to_owned(),
            protocol: Some(PROTOCOL_DISCOVERY_DRAW.to_owned()),
            runtime_hint: None,
            endpoint: Some(config.llm.discovery.base_url.clone()),
            discovery_service_name: Some(
                crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME.to_owned(),
            ),
            discovery_endpoint_name: Some(
                crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME.to_owned(),
            ),
            api_key_ref: None,
            api_key_encrypted: None,
            enabled: true,
            config: json!({
                "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
                "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME,
            }),
        },
        DRAW_API_MODEL,
        None,
        &["image"],
        None,
    )
    .await?;

    // --- dialog: weighted primary + ordered fallback + queue-depth overflow ---
    seed_primary(pool, "dialog", aifarm_model, Some(100)).await?;
    insert_assignment(
        &mut *pool,
        &AssignmentInput {
            workflow_key: "dialog".to_owned(),
            scope: "global".to_owned(),
            role: "fallback".to_owned(),
            provider_model_id: genkit_model,
            weight: None,
            fallback_order: Some(0),
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        },
    )
    .await?;
    let overflow_assignment = insert_assignment(
        &mut *pool,
        &AssignmentInput {
            workflow_key: "dialog".to_owned(),
            scope: "global".to_owned(),
            role: "overflow".to_owned(),
            provider_model_id: genkit_model,
            weight: Some(100),
            fallback_order: None,
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        },
    )
    .await?;
    insert_trigger(
        &mut *pool,
        &TriggerInput {
            workflow_key: "dialog".to_owned(),
            trigger_type: "queue_depth".to_owned(),
            engage_assignment_id: overflow_assignment,
            enabled: true,
            queue_name: Some("dialog-aifarm".to_owned()),
            high_watermark: Some(
                config
                    .persistent_queue
                    .dialog_aifarm_fallback_high_watermark,
            ),
            low_watermark: Some(config.persistent_queue.dialog_aifarm_fallback_low_watermark),
            params: json!({}),
        },
    )
    .await?;

    // --- one primary per remaining workflow (config-only kinds) ---
    seed_primary(pool, "vision", vision_model, None).await?;
    seed_primary(pool, "image_generation", image_model, None).await?;
    seed_primary(pool, "embedding", embedding_model, None).await?;
    seed_primary(pool, "music", music_model, None).await?;
    for workflow in [
        MEMORY_EXTRACTION_WORKFLOW,
        "history_summary",
        "agentic_song",
        "agentic_image",
        "media_prompt_optimizer",
        crate::music_jobs::SONG_PROMPT_WORKFLOW,
        crate::llm_translate::TRANSLATION_WORKFLOW,
    ] {
        seed_primary(pool, workflow, aifarm_model, None).await?;
    }

    upsert_app_setting(&mut *pool, SEEDED_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("seeded LLM routing tables from env configuration");
    Ok(true)
}

/// Provider name for the direct OpenAI-compatible VRAM Cloud endpoint.
const VRAM_CLOUD_PROVIDER: &str = "vram-cloud";
const VRAM_CLOUD_VISION_BACKFILL_KEY: &str = "llm.routing.vram_cloud_vision_v1";
const VRAM_CLOUD_VISION_MODELS: [&str; 2] =
    ["vram.cloud/qwen3.6-35b-a3b", "vram.cloud/qwen3.6-27b"];

fn vram_cloud_model_capabilities(model_name: &str) -> Vec<String> {
    let mut capabilities = vec!["chat".to_owned(), "tools".to_owned()];
    if VRAM_CLOUD_VISION_MODELS.contains(&model_name.trim()) {
        capabilities.push("vision".to_owned());
    }
    capabilities
}

/// Lift the env-configured VRAM Cloud model list (`DIALOG_AIFARM_POOL_*`) into
/// managed DB rows so the models show up in Studio and join the weighted dialog
/// allocation. Idempotent: skips once the provider exists, so it backfills an
/// already-seeded database on the next boot without duplicating rows. Imported
/// models default to weight 33 against the Gemma primary's 100 (~60/20/20); the
/// operator rebalances in Studio.
pub async fn backfill_vram_cloud_from_env(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let dialog = &config.llm.dialog;
    if dialog.aifarm_pool_models.is_empty() {
        return Ok(false);
    }
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;
    if list_providers(&mut *pool)
        .await?
        .iter()
        .any(|p| p.name == VRAM_CLOUD_PROVIDER)
    {
        return Ok(false);
    }

    let provider_id = insert_provider(
        &mut *pool,
        &ProviderInput {
            name: VRAM_CLOUD_PROVIDER.to_owned(),
            kind: "chat".to_owned(),
            protocol: Some(PROTOCOL_OPENAI_COMPAT.to_owned()),
            runtime_hint: None,
            endpoint: dialog.aifarm_pool_base_urls.first().cloned(),
            discovery_service_name: None,
            discovery_endpoint_name: None,
            api_key_ref: Some("DIALOG_AIFARM_POOL_API_KEY".to_owned()),
            api_key_encrypted: None,
            enabled: true,
            config: json!({}),
        },
    )
    .await?;

    for (i, model_name) in dialog.aifarm_pool_models.iter().enumerate() {
        let base_url = dialog
            .aifarm_pool_base_urls
            .get(i)
            .or_else(|| dialog.aifarm_pool_base_urls.first())
            .cloned();
        let model_id = insert_model(
            &mut *pool,
            &ModelInput {
                provider_id,
                model_name: model_name.clone(),
                display_name: None,
                base_url,
                capabilities: vram_cloud_model_capabilities(model_name),
                embedding_dim: None,
                pool_id: None,
                enabled: true,
                config: json!({}),
            },
        )
        .await?;
        seed_primary(pool, "dialog", model_id, Some(33)).await?;
    }

    transaction.commit().await?;
    tracing::info!(
        models = dialog.aifarm_pool_models.len(),
        "backfilled VRAM Cloud models into routing tables"
    );
    Ok(true)
}

/// Advertise the VRAM Cloud models whose live model metadata and production
/// smokes confirm image/video input, and add them behind the existing vision
/// primary. The existence checks keep operator-defined assignments intact.
pub async fn backfill_vram_cloud_vision_fallback(pool: &PgPool) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, VRAM_CLOUD_VISION_BACKFILL_KEY).await? {
        return Ok(false);
    }
    let Some(provider_id) = list_providers(&mut *pool)
        .await?
        .iter()
        .find(|provider| provider.name == VRAM_CLOUD_PROVIDER)
        .map(|provider| provider.id)
    else {
        return Ok(false);
    };
    let mut models = list_models(&mut *pool).await?;
    let mut targets = Vec::new();
    for model_name in VRAM_CLOUD_VISION_MODELS {
        let Some(index) = models.iter().position(|model| {
            model.provider_id == provider_id && model.model_name == model_name && model.enabled
        }) else {
            continue;
        };
        if !models[index]
            .capabilities
            .iter()
            .any(|capability| capability == "vision")
        {
            let mut input = model_input_from_record(&models[index], model_name.to_owned());
            input.capabilities.push("vision".to_owned());
            update_model(&mut *pool, models[index].id, &input).await?;
            models[index].capabilities = input.capabilities;
        }
        targets.push(models[index].id);
    }
    if targets.is_empty() {
        return Ok(false);
    }

    let mut assignments = list_assignments(&mut *pool).await?;
    let mut fallback_order = assignments
        .iter()
        .filter(|assignment| {
            assignment.workflow_key == "vision"
                && assignment.scope == "global"
                && assignment.role == "fallback"
        })
        .filter_map(|assignment| assignment.fallback_order)
        .max()
        .map_or(0, |order| order + 1);
    let mut added = 0usize;
    for model_id in targets {
        if assignment_exists(&assignments, "vision", "fallback", model_id) {
            continue;
        }
        ensure_assignment(
            pool,
            &mut assignments,
            AssignmentInput {
                workflow_key: "vision".to_owned(),
                scope: "global".to_owned(),
                role: "fallback".to_owned(),
                provider_model_id: model_id,
                weight: None,
                fallback_order: Some(fallback_order),
                canary_percent: None,
                enabled: true,
                inference_overrides: json!({ "enable_thinking": false }),
                cb_failure_threshold: 5,
                cb_cooldown_ms: 30_000,
            },
        )
        .await?;
        fallback_order += 1;
        added += 1;
    }
    upsert_app_setting(&mut *pool, VRAM_CLOUD_VISION_BACKFILL_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!(added, "backfilled VRAM Cloud image/video vision fallbacks");
    Ok(true)
}

const GPU_BACKFILL_KEY: &str = "llm.routing.gpu_backfilled";
const DIALOG_QWEN_FALLBACK_KEY: &str = "llm.routing.dialog_qwen_fallback";

/// Provider name for a Discovery service. The canonical dialog and dedicated
/// NInfer services keep stable provider ids; historical VibeThinker references
/// keep their attribution id, while other services get a deterministic
/// `aifarm-<service>` name.
fn gpu_provider_name(service: &str, config: &AppConfig) -> String {
    let service = service.trim();
    if service == config.llm.dialog.discovery_service_name {
        "aifarm".to_owned()
    } else if service
        .eq_ignore_ascii_case(crate::agent_runtime::DEFAULT_LOCAL_REASONER_SERVICE_NAME)
    {
        crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME.to_owned()
    } else if service.eq_ignore_ascii_case(crate::agent_runtime::VIBETHINKER_SERVICE_NAME) {
        crate::agent_runtime::VIBETHINKER_PROVIDER_NAME.to_owned()
    } else {
        format!(
            "aifarm-{}",
            service
                .trim_start_matches("llm-openai-")
                .trim_start_matches("llm-")
        )
    }
}

fn gpu_runtime_hint(service: &str) -> &'static str {
    if service
        .trim()
        .eq_ignore_ascii_case(crate::agent_runtime::DEFAULT_LOCAL_REASONER_SERVICE_NAME)
    {
        "ninfer"
    } else {
        "llama_cpp"
    }
}

fn assignment_input_from_record(
    record: &AssignmentRecord,
    provider_model_id: i64,
) -> AssignmentInput {
    AssignmentInput {
        workflow_key: record.workflow_key.clone(),
        scope: record.scope.clone(),
        role: record.role.clone(),
        provider_model_id,
        weight: record.weight,
        fallback_order: record.fallback_order,
        canary_percent: record.canary_percent,
        enabled: record.enabled,
        inference_overrides: record.inference_overrides.clone(),
        cb_failure_threshold: record.cb_failure_threshold,
        cb_cooldown_ms: record.cb_cooldown_ms,
    }
}

/// Lift the GPU-served llama.cpp models that the agentic reasoner and the memory
/// pipeline actually uses into managed DB rows, and repoint those config-only workflows
/// at them. The initial seed flattened these to the dialog Gemma model; this corrects an
/// already-seeded database (idempotent via the `gpu_backfilled` flag) so the GPU2 models
/// (`vibethinker-3b` for memory/history) show up in the admin and drive the
/// right workflows. Values are read from config, so it
/// adapts to whatever each flow is configured to use.
pub async fn backfill_gpu_models(pool: &PgPool, config: &AppConfig) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, GPU_BACKFILL_KEY).await? {
        return Ok(false);
    }

    let memory = &config.memory;
    // (workflow, discovery service, endpoint, model) each flow really resolves to.
    let targets: Vec<(&str, String, String, String)> = vec![
        (
            MEMORY_EXTRACTION_WORKFLOW,
            memory.aifarm_service_name.clone(),
            memory.aifarm_endpoint_name.clone(),
            memory.consolidation_model.clone(),
        ),
        (
            "history_summary",
            memory.aifarm_service_name.clone(),
            memory.aifarm_endpoint_name.clone(),
            memory.consolidation_model.clone(),
        ),
    ]
    .into_iter()
    .filter(|(_, service, _, model)| !service.trim().is_empty() && !model.trim().is_empty())
    .collect();
    if targets.is_empty() {
        return Ok(false);
    }

    let mut provider_ids: std::collections::HashMap<String, i64> = list_providers(&mut *pool)
        .await?
        .into_iter()
        .map(|p| (p.name, p.id))
        .collect();
    let mut model_ids: std::collections::HashMap<(i64, String), i64> = list_models(&mut *pool)
        .await?
        .into_iter()
        .map(|m| ((m.provider_id, m.model_name), m.id))
        .collect();
    let assignments = list_assignments(&mut *pool).await?;

    for (workflow, service, endpoint, model) in &targets {
        let provider_name = gpu_provider_name(service, config);
        let provider_id = match provider_ids.get(&provider_name) {
            Some(id) => *id,
            None => {
                let id = insert_provider(
                    &mut *pool,
                    &ProviderInput {
                        name: provider_name.clone(),
                        kind: "chat".to_owned(),
                        protocol: Some(PROTOCOL_OPENAI_COMPAT.to_owned()),
                        runtime_hint: Some(gpu_runtime_hint(service).to_owned()),
                        endpoint: None,
                        discovery_service_name: Some(service.clone()),
                        discovery_endpoint_name: Some(endpoint.clone()),
                        api_key_ref: Some("DIALOG_API_KEY".to_owned()),
                        api_key_encrypted: None,
                        enabled: true,
                        config: json!({}),
                    },
                )
                .await?;
                provider_ids.insert(provider_name.clone(), id);
                id
            }
        };

        let model_key = (provider_id, model.clone());
        let model_id = match model_ids.get(&model_key) {
            Some(id) => *id,
            None => {
                let id = insert_model(
                    &mut *pool,
                    &ModelInput {
                        provider_id,
                        model_name: model.clone(),
                        display_name: None,
                        base_url: None,
                        capabilities: vec!["chat".to_owned(), "tools".to_owned()],
                        embedding_dim: None,
                        pool_id: None,
                        enabled: true,
                        config: json!({}),
                    },
                )
                .await?;
                model_ids.insert(model_key, id);
                id
            }
        };

        if let Some(assignment) = assignments
            .iter()
            .find(|a| a.workflow_key == *workflow && a.scope == "global" && a.role == "primary")
            && assignment.provider_model_id != model_id
        {
            update_assignment(
                &mut *pool,
                assignment.id,
                &assignment_input_from_record(assignment, model_id),
            )
            .await?;
        }
    }

    upsert_app_setting(&mut *pool, GPU_BACKFILL_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("backfilled GPU llama.cpp models and repointed config-only workflows");
    Ok(true)
}

/// Add the GPU2 local reasoner as an ordered dialog fallback. The route can then
/// use a live local chat/tools model before probing dead external primaries.
pub async fn backfill_dialog_local_reasoner_fallback(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, DIALOG_QWEN_FALLBACK_KEY).await? {
        return Ok(false);
    }

    let reasoner = crate::agent_runtime::local_reasoner_named_provider_config(config);
    if reasoner.discovery_service_name.trim().is_empty() || reasoner.model.trim().is_empty() {
        return Ok(false);
    }

    let mut providers = list_providers(&mut *pool).await?;
    let mut models = list_models(&mut *pool).await?;
    let mut assignments = list_assignments(&mut *pool).await?;
    let provider_name = gpu_provider_name(&reasoner.discovery_service_name, config);
    if provider_name == "aifarm" {
        return Ok(false);
    }

    let provider_id = ensure_provider(
        pool,
        &mut providers,
        ProviderInput {
            name: provider_name,
            kind: "chat".to_owned(),
            protocol: Some(PROTOCOL_OPENAI_COMPAT.to_owned()),
            runtime_hint: Some(gpu_runtime_hint(&reasoner.discovery_service_name).to_owned()),
            endpoint: None,
            discovery_service_name: Some(reasoner.discovery_service_name),
            discovery_endpoint_name: Some(reasoner.discovery_endpoint_name),
            api_key_ref: Some("DIALOG_API_KEY".to_owned()),
            api_key_encrypted: None,
            enabled: true,
            config: json!({}),
        },
    )
    .await?;
    let model_id = ensure_model(
        pool,
        &mut models,
        ModelInput {
            provider_id,
            model_name: reasoner.model,
            display_name: None,
            base_url: None,
            capabilities: vec!["chat".to_owned(), "tools".to_owned()],
            embedding_dim: None,
            pool_id: None,
            enabled: true,
            config: json!({}),
        },
    )
    .await?;
    ensure_assignment(
        pool,
        &mut assignments,
        AssignmentInput {
            workflow_key: "dialog".to_owned(),
            scope: "global".to_owned(),
            role: "fallback".to_owned(),
            provider_model_id: model_id,
            weight: None,
            fallback_order: Some(1),
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        },
    )
    .await?;

    upsert_app_setting(&mut *pool, DIALOG_QWEN_FALLBACK_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("backfilled dialog GPU local-reasoner fallback");
    Ok(true)
}

const GENKIT_FLASH_FIX_KEY: &str = "llm.routing.genkit_flash_fixed";
const DECLARATIVE_V2_KEY: &str = "llm.routing.declarative_v2";
const IMAGE_DRAW_API_PRIMARY_KEY: &str = "llm.routing.image_draw_api_primary";
const BOOGU_IMAGE_SLOTS_KEY: &str = "llm.routing.boogu_image_slots_v1";
const DRAW_API_PROVIDER: &str = "aifarm-draw";
const DRAW_API_MODEL: &str = "draw-api";
const BOOGU_TURBO_MODEL: &str = "boogu-image-turbo-sdnq";
const BOOGU_EDIT_MODEL: &str = "boogu-image-edit-turbo-sdnq";
const IMAGE_EDIT_WORKFLOW: &str = "image_edit";
const PRIVACY_FILTER_PROVIDER: &str = "privacy-filter";
const OPENROUTER_PROVIDER: &str = "openrouter";
const OPENROUTER_CHAT_COMPLETIONS_URL: &str = "https://openrouter.ai/api/v1/chat/completions";

/// The non-lite model the original seed wrongly hardcoded for the dialog genkit fallback.
const STALE_GENKIT_FLASH_MODEL: &str = "gemini-2.5-flash";

fn model_input_from_record(record: &ModelRecord, model_name: String) -> ModelInput {
    ModelInput {
        provider_id: record.provider_id,
        model_name,
        display_name: record.display_name.clone(),
        base_url: record.base_url.clone(),
        capabilities: record.capabilities.clone(),
        embedding_dim: record.embedding_dim,
        pool_id: record.pool_id,
        enabled: record.enabled,
        config: record.config.clone(),
    }
}

/// Correct the dialog genkit fallback/overflow model that the original seed hardcoded to
/// the heavier `gemini-2.5-flash`. Every other genkit flow resolves its model via
/// `genkit_runtime_default_model` (flash-lite by default), so an already-seeded database
/// keeps serving `gemini-2.5-flash` on dialog fallback while the rest of the bot uses
/// flash-lite. This repoints the `genkit`/`gemini` provider models to the canonical value.
/// Idempotent via the `genkit_flash_fixed` flag; behavior-neutral on a fresh DB because the
/// seed now writes the correct model directly.
pub async fn backfill_genkit_flash_model(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, GENKIT_FLASH_FIX_KEY).await? {
        return Ok(false);
    }
    let canonical = crate::memory_runtime::genkit_runtime_default_model(config);
    if canonical.trim().is_empty() || canonical == STALE_GENKIT_FLASH_MODEL {
        return Ok(false);
    }
    let provider_ids: std::collections::HashSet<i64> = list_providers(&mut *pool)
        .await?
        .into_iter()
        .filter(|p| p.name == "genkit" || p.name == "gemini")
        .map(|p| p.id)
        .collect();
    let mut fixed = 0usize;
    for model in list_models(&mut *pool).await? {
        if provider_ids.contains(&model.provider_id) && model.model_name == STALE_GENKIT_FLASH_MODEL
        {
            update_model(
                &mut *pool,
                model.id,
                &model_input_from_record(&model, canonical.clone()),
            )
            .await?;
            fixed += 1;
        }
    }
    upsert_app_setting(&mut *pool, GENKIT_FLASH_FIX_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!(
        fixed,
        canonical = %canonical,
        "corrected genkit dialog fallback off gemini-2.5-flash"
    );
    Ok(true)
}

fn existing_provider_id(providers: &[ProviderRecord], name: &str) -> Option<i64> {
    providers
        .iter()
        .find(|provider| provider.name == name)
        .map(|provider| provider.id)
}

fn existing_model_id(models: &[ModelRecord], provider_id: i64, model_name: &str) -> Option<i64> {
    models
        .iter()
        .find(|model| model.provider_id == provider_id && model.model_name == model_name)
        .map(|model| model.id)
}

fn assignment_exists(
    assignments: &[AssignmentRecord],
    workflow: &str,
    role: &str,
    model_id: i64,
) -> bool {
    assignments.iter().any(|assignment| {
        assignment.workflow_key == workflow
            && assignment.scope == "global"
            && assignment.role == role
            && assignment.provider_model_id == model_id
    })
}

async fn ensure_provider(
    pool: &mut PgConnection,
    providers: &mut Vec<ProviderRecord>,
    input: ProviderInput,
) -> Result<i64, StorageError> {
    if let Some(id) = existing_provider_id(providers, &input.name) {
        return Ok(id);
    }
    let id = insert_provider(&mut *pool, &input).await?;
    providers.push(ProviderRecord {
        id,
        name: input.name,
        kind: input.kind,
        protocol: input.protocol,
        runtime_hint: input.runtime_hint,
        endpoint: input.endpoint,
        discovery_service_name: input.discovery_service_name,
        discovery_endpoint_name: input.discovery_endpoint_name,
        api_key_ref: input.api_key_ref,
        api_key_encrypted: input.api_key_encrypted,
        enabled: input.enabled,
        config: input.config,
    });
    Ok(id)
}

async fn ensure_model(
    pool: &mut PgConnection,
    models: &mut Vec<ModelRecord>,
    input: ModelInput,
) -> Result<i64, StorageError> {
    if let Some(id) = existing_model_id(models, input.provider_id, &input.model_name) {
        return Ok(id);
    }
    let id = insert_model(&mut *pool, &input).await?;
    models.push(ModelRecord {
        id,
        provider_id: input.provider_id,
        model_name: input.model_name,
        display_name: input.display_name,
        base_url: input.base_url,
        capabilities: input.capabilities,
        embedding_dim: input.embedding_dim,
        pool_id: input.pool_id,
        enabled: input.enabled,
        config: input.config,
    });
    Ok(id)
}

async fn ensure_assignment(
    pool: &mut PgConnection,
    assignments: &mut Vec<AssignmentRecord>,
    input: AssignmentInput,
) -> Result<i64, StorageError> {
    if let Some(existing) = assignments.iter().find(|assignment| {
        assignment.workflow_key == input.workflow_key
            && assignment.scope == input.scope
            && assignment.role == input.role
            && assignment.provider_model_id == input.provider_model_id
    }) {
        return Ok(existing.id);
    }
    let id = insert_assignment(&mut *pool, &input).await?;
    assignments.push(AssignmentRecord {
        id,
        workflow_key: input.workflow_key,
        scope: input.scope,
        role: input.role,
        provider_model_id: input.provider_model_id,
        weight: input.weight,
        fallback_order: input.fallback_order,
        canary_percent: input.canary_percent,
        enabled: input.enabled,
        inference_overrides: input.inference_overrides,
        cb_failure_threshold: input.cb_failure_threshold,
        cb_cooldown_ms: input.cb_cooldown_ms,
    });
    Ok(id)
}

async fn ensure_primary_assignment(
    pool: &mut PgConnection,
    assignments: &mut Vec<AssignmentRecord>,
    workflow: &str,
    model_id: i64,
    weight: Option<i32>,
) -> Result<i64, StorageError> {
    ensure_assignment(
        pool,
        assignments,
        AssignmentInput {
            workflow_key: workflow.to_owned(),
            scope: "global".to_owned(),
            role: "primary".to_owned(),
            provider_model_id: model_id,
            weight,
            fallback_order: None,
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        },
    )
    .await
}

async fn ensure_draw_api_provider(
    pool: &mut PgConnection,
    providers: &mut Vec<ProviderRecord>,
    config: &AppConfig,
) -> Result<i64, StorageError> {
    let provider_input = ProviderInput {
        name: DRAW_API_PROVIDER.to_owned(),
        kind: "image".to_owned(),
        protocol: Some(PROTOCOL_DISCOVERY_DRAW.to_owned()),
        runtime_hint: None,
        endpoint: Some(config.llm.discovery.base_url.clone()),
        discovery_service_name: Some(crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME.to_owned()),
        discovery_endpoint_name: Some(crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME.to_owned()),
        api_key_ref: None,
        api_key_encrypted: None,
        enabled: true,
        config: json!({
            "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
            "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME,
        }),
    };
    let draw_provider_id = ensure_provider(pool, providers, provider_input.clone()).await?;
    update_provider(&mut *pool, draw_provider_id, &provider_input).await?;
    if let Some(provider) = providers
        .iter_mut()
        .find(|provider| provider.id == draw_provider_id)
    {
        provider.name = provider_input.name;
        provider.kind = provider_input.kind;
        provider.protocol = provider_input.protocol;
        provider.runtime_hint = provider_input.runtime_hint;
        provider.endpoint = provider_input.endpoint;
        provider.discovery_service_name = provider_input.discovery_service_name;
        provider.discovery_endpoint_name = provider_input.discovery_endpoint_name;
        provider.api_key_ref = provider_input.api_key_ref;
        provider.api_key_encrypted = provider_input.api_key_encrypted;
        provider.enabled = provider_input.enabled;
        provider.config = provider_input.config;
    }
    Ok(draw_provider_id)
}

async fn ensure_draw_api_model(
    pool: &mut PgConnection,
    providers: &mut Vec<ProviderRecord>,
    models: &mut Vec<ModelRecord>,
    config: &AppConfig,
) -> Result<i64, StorageError> {
    let draw_provider_id = ensure_draw_api_provider(pool, providers, config).await?;
    let model_input = draw_api_model_input(
        draw_provider_id,
        DRAW_API_MODEL,
        "AI Farm draw-api",
        crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME,
    );
    let draw_model_id = ensure_model(pool, models, model_input.clone()).await?;
    update_model(&mut *pool, draw_model_id, &model_input).await?;
    if let Some(model) = models.iter_mut().find(|model| model.id == draw_model_id) {
        model.provider_id = model_input.provider_id;
        model.model_name = model_input.model_name;
        model.display_name = model_input.display_name;
        model.base_url = model_input.base_url;
        model.capabilities = model_input.capabilities;
        model.embedding_dim = model_input.embedding_dim;
        model.pool_id = model_input.pool_id;
        model.enabled = model_input.enabled;
        model.config = model_input.config;
    }
    Ok(draw_model_id)
}

fn draw_api_model_input(
    provider_id: i64,
    model_name: &str,
    display_name: &str,
    endpoint_name: &str,
) -> ModelInput {
    ModelInput {
        provider_id,
        model_name: model_name.to_owned(),
        display_name: Some(display_name.to_owned()),
        base_url: None,
        capabilities: vec!["image".to_owned()],
        embedding_dim: None,
        pool_id: None,
        enabled: true,
        config: json!({
            "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
            "endpoint_name": endpoint_name,
        }),
    }
}

async fn ensure_draw_api_endpoint_model(
    pool: &mut PgConnection,
    models: &mut Vec<ModelRecord>,
    provider_id: i64,
    model_name: &str,
    display_name: &str,
    endpoint_name: &str,
) -> Result<i64, StorageError> {
    let model_input = draw_api_model_input(provider_id, model_name, display_name, endpoint_name);
    let model_id = ensure_model(pool, models, model_input.clone()).await?;
    update_model(&mut *pool, model_id, &model_input).await?;
    if let Some(model) = models.iter_mut().find(|model| model.id == model_id) {
        model.provider_id = model_input.provider_id;
        model.model_name = model_input.model_name;
        model.display_name = model_input.display_name;
        model.base_url = model_input.base_url;
        model.capabilities = model_input.capabilities;
        model.embedding_dim = model_input.embedding_dim;
        model.enabled = model_input.enabled;
        model.config = model_input.config;
    }
    Ok(model_id)
}

async fn ensure_image_generation_draw_api_primary_assignment(
    pool: &mut PgConnection,
    assignments: &mut Vec<AssignmentRecord>,
    draw_model_id: i64,
) -> Result<(), StorageError> {
    ensure_primary_assignment(
        pool,
        assignments,
        "image_generation",
        draw_model_id,
        Some(100),
    )
    .await?;
    for assignment in assignments.iter_mut().filter(|assignment| {
        assignment.workflow_key == "image_generation"
            && assignment.scope == "global"
            && assignment.role == "primary"
    }) {
        let should_enable = assignment.provider_model_id == draw_model_id;
        if assignment.enabled == should_enable && (!should_enable || assignment.weight == Some(100))
        {
            continue;
        }
        let mut input = assignment_input_from_record(assignment, assignment.provider_model_id);
        input.enabled = should_enable;
        if should_enable {
            input.weight = Some(100);
        }
        update_assignment(&mut *pool, assignment.id, &input).await?;
        assignment.enabled = input.enabled;
        assignment.weight = input.weight;
    }
    Ok(())
}

fn trigger_exists(
    triggers: &[TriggerRecord],
    workflow: &str,
    trigger_type: &str,
    params: &Value,
) -> bool {
    triggers.iter().any(|trigger| {
        trigger.workflow_key == workflow
            && trigger.trigger_type == trigger_type
            && trigger.params.get("provider_id") == params.get("provider_id")
            && trigger.params.get("model_id") == params.get("model_id")
    })
}

/// Add the routing rows needed by the full declarative data-plane migration. Existing
/// operator-owned rows are preserved; this only fills gaps left by the earlier seed.
pub async fn backfill_declarative_v2(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, DECLARATIVE_V2_KEY).await? {
        return Ok(false);
    }

    insert_workflow_if_missing(
        &mut *pool,
        IMAGE_EDIT_WORKFLOW,
        "image",
        true,
        3,
        60_000,
        true,
    )
    .await?;

    let mut providers = list_providers(&mut *pool).await?;
    let mut models = list_models(&mut *pool).await?;
    let mut assignments = list_assignments(&mut *pool).await?;
    let triggers = openplotva_storage::llm_routing::list_triggers(&mut *pool).await?;

    let draw_model_id = ensure_draw_api_model(pool, &mut providers, &mut models, config).await?;
    ensure_primary_assignment(
        pool,
        &mut assignments,
        IMAGE_EDIT_WORKFLOW,
        draw_model_id,
        Some(100),
    )
    .await?;
    ensure_image_generation_draw_api_primary_assignment(pool, &mut assignments, draw_model_id)
        .await?;
    if !assignment_exists(&assignments, "image_generation", "fallback", draw_model_id) {
        ensure_assignment(
            pool,
            &mut assignments,
            AssignmentInput {
                workflow_key: "image_generation".to_owned(),
                scope: "global".to_owned(),
                role: "fallback".to_owned(),
                provider_model_id: draw_model_id,
                weight: None,
                fallback_order: Some(0),
                canary_percent: None,
                enabled: true,
                inference_overrides: json!({}),
                cb_failure_threshold: 5,
                cb_cooldown_ms: 30_000,
            },
        )
        .await?;
    }

    let redaction_service = config.memory.redaction_service_name.trim();
    if !redaction_service.is_empty() {
        let privacy_provider_id = ensure_provider(
            pool,
            &mut providers,
            ProviderInput {
                name: PRIVACY_FILTER_PROVIDER.to_owned(),
                kind: "privacy_filter".to_owned(),
                protocol: Some(PROTOCOL_PRIVACY_FILTER.to_owned()),
                runtime_hint: None,
                endpoint: Some(config.llm.discovery.base_url.clone()),
                discovery_service_name: Some(redaction_service.to_owned()),
                discovery_endpoint_name: Some(config.memory.redaction_endpoint_name.clone()),
                api_key_ref: None,
                api_key_encrypted: None,
                enabled: config.memory.redaction_enabled,
                config: json!({}),
            },
        )
        .await?;
        let privacy_model_id = ensure_model(
            pool,
            &mut models,
            ModelInput {
                provider_id: privacy_provider_id,
                model_name: redaction_service.to_owned(),
                display_name: Some("Discovery privacy filter".to_owned()),
                base_url: None,
                capabilities: vec!["privacy_filter".to_owned()],
                embedding_dim: None,
                pool_id: None,
                enabled: config.memory.redaction_enabled,
                config: json!({}),
            },
        )
        .await?;
        ensure_primary_assignment(pool, &mut assignments, "redaction", privacy_model_id, None)
            .await?;
    }

    let openrouter_model = crate::memory_runtime::genkit_runtime_default_model(config)
        .strip_prefix("openrouter/")
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .map(str::to_owned);
    if let Some(openrouter_model) = openrouter_model {
        let openrouter_provider_id = ensure_provider(
            pool,
            &mut providers,
            ProviderInput {
                name: OPENROUTER_PROVIDER.to_owned(),
                kind: "chat".to_owned(),
                protocol: Some(PROTOCOL_OPENAI_COMPAT.to_owned()),
                runtime_hint: None,
                endpoint: Some(OPENROUTER_CHAT_COMPLETIONS_URL.to_owned()),
                discovery_service_name: None,
                discovery_endpoint_name: None,
                api_key_ref: Some("OPENROUTER_API_KEY".to_owned()),
                api_key_encrypted: None,
                enabled: !config.open_router.key.trim().is_empty(),
                config: json!({ "direct_url": OPENROUTER_CHAT_COMPLETIONS_URL }),
            },
        )
        .await?;
        let _ = ensure_model(
            pool,
            &mut models,
            ModelInput {
                provider_id: openrouter_provider_id,
                model_name: openrouter_model,
                display_name: Some("OpenRouter default".to_owned()),
                base_url: Some(OPENROUTER_CHAT_COMPLETIONS_URL.to_owned()),
                capabilities: vec!["chat".to_owned(), "tools".to_owned()],
                embedding_dim: None,
                pool_id: None,
                enabled: !config.open_router.key.trim().is_empty(),
                config: json!({
                    "request_timeout_seconds": config.open_router.request_timeout_seconds,
                    "include_reasoning": false,
                }),
            },
        )
        .await?;
    }

    let overflow_assignment = assignments
        .iter()
        .find(|assignment| {
            assignment.workflow_key == "dialog"
                && assignment.scope == "global"
                && assignment.role == "overflow"
                && assignment.enabled
        })
        .map(|assignment| assignment.id);
    if let Some(engage_assignment_id) = overflow_assignment {
        let pool_provider = existing_provider_id(&providers, VRAM_CLOUD_PROVIDER);
        if let Some(pool_provider) = pool_provider {
            for model in models
                .iter()
                .filter(|model| model.provider_id == pool_provider && model.enabled)
            {
                let params = json!({
                    "provider_id": pool_provider,
                    "model_id": model.id,
                    "cooldown_ms": 30_000,
                });
                if !trigger_exists(&triggers, "dialog", "provider_capacity", &params) {
                    insert_trigger(
                        &mut *pool,
                        &TriggerInput {
                            workflow_key: "dialog".to_owned(),
                            trigger_type: "provider_capacity".to_owned(),
                            engage_assignment_id,
                            enabled: true,
                            queue_name: None,
                            high_watermark: None,
                            low_watermark: None,
                            params,
                        },
                    )
                    .await?;
                }
            }
        }
    }

    upsert_app_setting(&mut *pool, DECLARATIVE_V2_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("backfilled declarative routing v2 rows");
    Ok(true)
}

pub async fn backfill_image_generation_draw_api_primary(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, IMAGE_DRAW_API_PRIMARY_KEY).await? {
        return Ok(false);
    }

    insert_workflow_if_missing(
        &mut *pool,
        "image_generation",
        "image",
        true,
        3,
        60_000,
        true,
    )
    .await?;
    let mut providers = list_providers(&mut *pool).await?;
    let mut models = list_models(&mut *pool).await?;
    let mut assignments = list_assignments(&mut *pool).await?;
    let draw_model_id = ensure_draw_api_model(pool, &mut providers, &mut models, config).await?;
    ensure_image_generation_draw_api_primary_assignment(pool, &mut assignments, draw_model_id)
        .await?;

    upsert_app_setting(&mut *pool, IMAGE_DRAW_API_PRIMARY_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("backfilled image_generation primary to draw-api");
    Ok(true)
}

pub async fn backfill_boogu_image_slots(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, BOOGU_IMAGE_SLOTS_KEY).await? {
        return Ok(false);
    }

    for workflow in [
        crate::image_jobs::IMAGE_GENERATION_FLUX_WORKFLOW_KEY,
        crate::image_jobs::IMAGE_GENERATION_BOOGU_TURBO_WORKFLOW_KEY,
        crate::image_jobs::IMAGE_EDIT_FLUX_WORKFLOW_KEY,
        crate::image_jobs::IMAGE_EDIT_BOOGU_TURBO_WORKFLOW_KEY,
    ] {
        insert_workflow_if_missing(&mut *pool, workflow, "image", true, 3, 60_000, true).await?;
    }

    let mut providers = list_providers(&mut *pool).await?;
    let mut models = list_models(&mut *pool).await?;
    let mut assignments = list_assignments(&mut *pool).await?;
    let draw_model_id = ensure_draw_api_model(pool, &mut providers, &mut models, config).await?;
    let draw_provider_id = ensure_draw_api_provider(pool, &mut providers, config).await?;
    let boogu_turbo_model_id = ensure_draw_api_endpoint_model(
        pool,
        &mut models,
        draw_provider_id,
        BOOGU_TURBO_MODEL,
        "Boogu Image 0.1 Turbo SDNQ",
        crate::image_jobs::AIFARM_DRAW_API_BOOGU_TURBO_ENDPOINT_NAME,
    )
    .await?;
    let boogu_edit_model_id = ensure_draw_api_endpoint_model(
        pool,
        &mut models,
        draw_provider_id,
        BOOGU_EDIT_MODEL,
        "Boogu Image 0.1 Edit Turbo SDNQ",
        crate::image_jobs::AIFARM_DRAW_API_BOOGU_EDIT_ENDPOINT_NAME,
    )
    .await?;

    ensure_primary_assignment(
        pool,
        &mut assignments,
        crate::image_jobs::IMAGE_GENERATION_FLUX_WORKFLOW_KEY,
        draw_model_id,
        Some(100),
    )
    .await?;
    ensure_primary_assignment(
        pool,
        &mut assignments,
        crate::image_jobs::IMAGE_GENERATION_BOOGU_TURBO_WORKFLOW_KEY,
        boogu_turbo_model_id,
        Some(100),
    )
    .await?;
    ensure_primary_assignment(
        pool,
        &mut assignments,
        crate::image_jobs::IMAGE_EDIT_FLUX_WORKFLOW_KEY,
        draw_model_id,
        Some(100),
    )
    .await?;
    ensure_primary_assignment(
        pool,
        &mut assignments,
        crate::image_jobs::IMAGE_EDIT_BOOGU_TURBO_WORKFLOW_KEY,
        boogu_edit_model_id,
        Some(100),
    )
    .await?;

    upsert_app_setting(&mut *pool, BOOGU_IMAGE_SLOTS_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!("backfilled Boogu image slot workflows");
    Ok(true)
}

async fn ensure_asr_model(
    pool: &mut PgConnection,
    providers: &mut Vec<ProviderRecord>,
    models: &mut Vec<ModelRecord>,
    config: &AppConfig,
) -> Result<i64, StorageError> {
    let provider_input = ProviderInput {
        name: ASR_PROVIDER.to_owned(),
        kind: "asr".to_owned(),
        protocol: Some(PROTOCOL_DISCOVERY_ASR.to_owned()),
        runtime_hint: None,
        endpoint: Some(config.llm.discovery.base_url.clone()),
        discovery_service_name: Some(crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME.to_owned()),
        discovery_endpoint_name: Some(crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME.to_owned()),
        api_key_ref: None,
        api_key_encrypted: None,
        enabled: true,
        config: json!({
            "service_name": crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME,
            "endpoint_name": crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME,
        }),
    };
    let provider_id = ensure_provider(pool, providers, provider_input.clone()).await?;
    update_provider(&mut *pool, provider_id, &provider_input).await?;
    if let Some(provider) = providers
        .iter_mut()
        .find(|provider| provider.id == provider_id)
    {
        provider.name = provider_input.name;
        provider.kind = provider_input.kind;
        provider.protocol = provider_input.protocol;
        provider.runtime_hint = provider_input.runtime_hint;
        provider.endpoint = provider_input.endpoint;
        provider.discovery_service_name = provider_input.discovery_service_name;
        provider.discovery_endpoint_name = provider_input.discovery_endpoint_name;
        provider.api_key_ref = provider_input.api_key_ref;
        provider.api_key_encrypted = provider_input.api_key_encrypted;
        provider.enabled = provider_input.enabled;
        provider.config = provider_input.config;
    }

    let model_input = ModelInput {
        provider_id,
        model_name: ASR_MODEL.to_owned(),
        display_name: Some("GigaAM v3 with Vosk fallback".to_owned()),
        base_url: None,
        capabilities: vec!["asr".to_owned()],
        embedding_dim: None,
        pool_id: None,
        enabled: true,
        config: json!({
            "service_name": crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME,
            "endpoint_name": crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME,
        }),
    };
    let model_id = ensure_model(pool, models, model_input.clone()).await?;
    update_model(&mut *pool, model_id, &model_input).await?;
    if let Some(model) = models.iter_mut().find(|model| model.id == model_id) {
        model.provider_id = model_input.provider_id;
        model.model_name = model_input.model_name;
        model.display_name = model_input.display_name;
        model.base_url = model_input.base_url;
        model.capabilities = model_input.capabilities;
        model.embedding_dim = model_input.embedding_dim;
        model.pool_id = model_input.pool_id;
        model.enabled = model_input.enabled;
        model.config = model_input.config;
    }
    Ok(model_id)
}

async fn ensure_draw_gpu_pool_with_unpooled_asr(
    pool: &mut PgConnection,
    providers: &[ProviderRecord],
    models: &[ModelRecord],
) -> Result<i64, StorageError> {
    let existing_pools = list_pools(&mut *pool).await?;
    let existing_pool_id =
        preferred_provider_pool_id(providers, models, DRAW_API_PROVIDER, DRAW_API_MODEL);
    let existing_pool = existing_pool_id.and_then(|pool_id| {
        existing_pools
            .iter()
            .find(|candidate| candidate.id == pool_id)
    });
    let pool_input = openplotva_storage::llm_routing::PoolInput {
        name: existing_pool
            .map(|record| record.name.clone())
            .unwrap_or_else(|| DEFAULT_DRAW_GPU_POOL.to_owned()),
        max_concurrency: Some(1),
        description: Some(DRAW_GPU_POOL_DESCRIPTION.to_owned()),
        config: existing_pool
            .map(|record| record.config.clone())
            .unwrap_or_else(|| serde_json::json!({})),
    };
    let pool_id = match existing_pool_id {
        Some(pool_id) => pool_id,
        None => {
            openplotva_storage::llm_routing::insert_pool_if_missing(&mut *pool, &pool_input).await?
        }
    };
    openplotva_storage::llm_routing::update_pool(&mut *pool, pool_id, &pool_input).await?;
    let mut draw_attached = 0_u64;
    let mut asr_detached = 0_u64;
    for provider_name in [DRAW_API_PROVIDER, ASR_PROVIDER] {
        let Some(provider_id) = existing_provider_id(providers, provider_name) else {
            continue;
        };
        let target_pool_id = gpu_pool_target(provider_name, pool_id);
        for model in models
            .iter()
            .filter(|model| model.provider_id == provider_id)
        {
            if model.pool_id != target_pool_id {
                set_model_pool(&mut *pool, model.id, target_pool_id).await?;
                if target_pool_id.is_some() {
                    draw_attached += 1;
                } else {
                    asr_detached += 1;
                }
            }
        }
    }
    tracing::info!(
        pool = pool_input.name,
        pool_id,
        draw_attached,
        asr_detached,
        "configured draw capacity pool with Taskman-prioritized ASR bypass"
    );
    Ok(pool_id)
}

fn gpu_pool_target(provider_name: &str, pool_id: i64) -> Option<i64> {
    (provider_name == DRAW_API_PROVIDER).then_some(pool_id)
}

fn preferred_provider_pool_id(
    providers: &[ProviderRecord],
    models: &[ModelRecord],
    provider_name: &str,
    preferred_model_name: &str,
) -> Option<i64> {
    let provider_id = existing_provider_id(providers, provider_name)?;
    models
        .iter()
        .find(|model| {
            model.provider_id == provider_id
                && model.model_name == preferred_model_name
                && model.pool_id.is_some()
        })
        .and_then(|model| model.pool_id)
        .or_else(|| {
            models
                .iter()
                .find(|model| model.provider_id == provider_id && model.pool_id.is_some())
                .and_then(|model| model.pool_id)
        })
}

fn draw_and_asr_models_ready(providers: &[ProviderRecord], models: &[ModelRecord]) -> bool {
    [DRAW_API_PROVIDER, ASR_PROVIDER].into_iter().all(|name| {
        existing_provider_id(providers, name)
            .is_some_and(|provider_id| models.iter().any(|model| model.provider_id == provider_id))
    })
}

async fn repair_draw_gpu_pool_for_asr_priority(
    pool: &mut PgConnection,
) -> Result<bool, StorageError> {
    if app_setting_present(&mut *pool, ASR_TASKMAN_PRIORITY_KEY).await? {
        return Ok(false);
    }
    let providers = list_providers(&mut *pool).await?;
    let models = list_models(&mut *pool).await?;
    if !draw_and_asr_models_ready(&providers, &models) {
        tracing::warn!("ASR priority repair deferred until draw and ASR providers have models");
        return Ok(false);
    }
    ensure_draw_gpu_pool_with_unpooled_asr(pool, &providers, &models).await?;
    upsert_app_setting(&mut *pool, ASR_TASKMAN_PRIORITY_KEY, "1").await?;
    Ok(true)
}

pub async fn backfill_asr_routing(pool: &PgPool, config: &AppConfig) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    let seeded = if app_setting_present(&mut *pool, ASR_ROUTING_KEY).await? {
        false
    } else {
        insert_workflow_if_missing(
            &mut *pool,
            crate::asr::ASR_WORKFLOW_KEY,
            "asr",
            false,
            2,
            120_000,
            true,
        )
        .await?;
        let mut providers = list_providers(&mut *pool).await?;
        let mut models = list_models(&mut *pool).await?;
        let mut assignments = list_assignments(&mut *pool).await?;
        let asr_model_id = ensure_asr_model(pool, &mut providers, &mut models, config).await?;
        ensure_primary_assignment(
            pool,
            &mut assignments,
            crate::asr::ASR_WORKFLOW_KEY,
            asr_model_id,
            None,
        )
        .await?;

        upsert_app_setting(&mut *pool, ASR_ROUTING_KEY, "1").await?;
        true
    };
    repair_draw_gpu_pool_for_asr_priority(pool).await?;
    transaction.commit().await?;
    if seeded {
        tracing::info!("backfilled ASR routing rows");
    }
    Ok(seeded)
}

const CAPACITY_POOLS_KEY: &str = "llm.routing.capacity_pools_v1";
const PROVIDER_PROTOCOL_KEY: &str = "llm.routing.provider_protocol_v1";
const VRAM_CLOUD_POOL_SLOTS: i32 = 16;
const ASR_ROUTING_KEY: &str = "llm.routing.asr_v1";
const ASR_TASKMAN_PRIORITY_KEY: &str = "llm.routing.asr_taskman_priority_v1";
const ASR_PROVIDER: &str = "aifarm-asr";
const ASR_MODEL: &str = "gigaam-v3-vosk-fallback";
const DEFAULT_DRAW_GPU_POOL: &str = "boogu-gpu";
const DRAW_GPU_POOL_DESCRIPTION: &str =
    "Draw GPU capacity; ASR uses Taskman priority and CPU fallback while draw is active";

/// Fill NULL provider protocols from the classifier. Guarded, idempotent, and
/// never overwrites an operator-set protocol (SQL is `WHERE protocol IS NULL`).
pub async fn backfill_provider_protocols(pool: &PgPool) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, PROVIDER_PROTOCOL_KEY).await? {
        return Ok(false);
    }
    let providers = list_providers(&mut *pool).await?;
    let mut filled = 0usize;
    for provider in &providers {
        if provider.protocol.is_some() {
            continue;
        }
        let protocol = openplotva_llm::router::table::legacy_provider_protocol(
            Kind::from_db(&provider.kind).unwrap_or(Kind::Chat),
            &provider.name,
            provider.discovery_service_name.is_some(),
        );
        openplotva_storage::llm_routing::set_provider_protocol_if_null(
            &mut *pool,
            provider.id,
            protocol.as_str(),
        )
        .await?;
        filled += 1;
    }
    upsert_app_setting(&mut *pool, PROVIDER_PROTOCOL_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!(filled, "backfilled provider protocols");
    Ok(true)
}

/// Create the capacity pools that capture today's effective concurrency and
/// attach the matching providers' models. vram-cloud takes 16 parallel
/// requests; the aifarm dialog service takes as many as the dialog worker pool
/// used to run. The shared draw/ASR GPU pool is repaired separately because it
/// must preserve an existing operator-assigned pool name.
/// Attach is `WHERE pool_id IS NULL`, so operator re-assignments survive.
pub async fn backfill_capacity_pools(
    pool: &PgPool,
    config: &AppConfig,
) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;

    if app_setting_present(&mut *pool, CAPACITY_POOLS_KEY).await? {
        return Ok(false);
    }
    let providers = list_providers(&mut *pool).await?;
    let targets = [
        (
            "aifarm-dialog",
            config.persistent_queue.dialog_aifarm_workers.max(1),
            "AI Farm dialog service parallel request budget",
            "aifarm",
        ),
        (
            "vram-cloud",
            VRAM_CLOUD_POOL_SLOTS,
            "vram.cloud endpoint parallel request budget",
            VRAM_CLOUD_PROVIDER,
        ),
    ];
    for (pool_name, slots, description, provider_name) in targets {
        let Some(provider_id) = existing_provider_id(&providers, provider_name) else {
            continue;
        };
        let pool_input = openplotva_storage::llm_routing::PoolInput {
            name: pool_name.to_owned(),
            max_concurrency: Some(slots),
            description: Some(description.to_owned()),
            config: serde_json::json!({}),
        };
        let pool_id =
            openplotva_storage::llm_routing::insert_pool_if_missing(&mut *pool, &pool_input)
                .await?;
        openplotva_storage::llm_routing::update_pool(&mut *pool, pool_id, &pool_input).await?;
        let attached = openplotva_storage::llm_routing::attach_provider_models_to_pool_if_unpooled(
            &mut *pool,
            provider_id,
            pool_id,
        )
        .await?;
        tracing::info!(pool = pool_name, slots, attached, "seeded capacity pool");
    }
    upsert_app_setting(&mut *pool, CAPACITY_POOLS_KEY, "1").await?;
    transaction.commit().await?;
    Ok(true)
}

const MEMORY_EXTRACTION_CASCADE_KEY: &str = "llm.routing.memory_extraction_cascade_v1";
const MEMORY_SUBJECT_MERGE_CASCADE_KEY: &str = "llm.routing.memory_subject_merge_cascade_v1";
const DIALOG_FALLBACK_CASCADE_KEY: &str = "llm.routing.dialog_fallback_cascade_v1";
const MEMORY_EXTRACTION_WORKFLOW: &str = "memory_extraction";
const MEMORY_SUBJECT_MERGE_WORKFLOW: &str = "memory_subject_merge";
const MEMORY_GPU2_POOL: &str = "aifarm-gpu2-utility";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct MemoryRoutingCascadeTarget {
    workflow_key: &'static str,
    role: &'static str,
    provider_name: &'static str,
    model_name: &'static str,
    weight: Option<i32>,
    fallback_order: Option<i32>,
}

fn memory_routing_cascade_targets() -> &'static [MemoryRoutingCascadeTarget] {
    const TARGETS: &[MemoryRoutingCascadeTarget] = &[
        MemoryRoutingCascadeTarget {
            workflow_key: MEMORY_EXTRACTION_WORKFLOW,
            role: "primary",
            provider_name: VRAM_CLOUD_PROVIDER,
            model_name: "vram.cloud/qwen3.6-35b-a3b",
            weight: Some(100),
            fallback_order: None,
        },
        MemoryRoutingCascadeTarget {
            workflow_key: MEMORY_EXTRACTION_WORKFLOW,
            role: "fallback",
            provider_name: VRAM_CLOUD_PROVIDER,
            model_name: "vram.cloud/qwen3.6-27b",
            weight: None,
            fallback_order: Some(0),
        },
        MemoryRoutingCascadeTarget {
            workflow_key: MEMORY_EXTRACTION_WORKFLOW,
            role: "fallback",
            provider_name: crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
            model_name: crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
            weight: None,
            fallback_order: Some(1),
        },
        MemoryRoutingCascadeTarget {
            workflow_key: MEMORY_SUBJECT_MERGE_WORKFLOW,
            role: "primary",
            provider_name: crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
            model_name: crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
            weight: Some(100),
            fallback_order: None,
        },
    ];
    TARGETS
}

fn resolved_memory_workflow_targets(
    workflow_key: &'static str,
    providers: &[ProviderRecord],
    models: &[ModelRecord],
) -> Option<Vec<(MemoryRoutingCascadeTarget, i64)>> {
    let targets = memory_routing_cascade_targets()
        .iter()
        .filter(|target| target.workflow_key == workflow_key);
    let mut resolved = Vec::new();
    for target in targets {
        let provider_id = existing_provider_id(providers, target.provider_name)?;
        let model_id = existing_model_id(models, provider_id, target.model_name)?;
        resolved.push((*target, model_id));
    }
    (!resolved.is_empty()).then_some(resolved)
}

fn canonical_dialog_fallback_order(provider_name: &str, model_name: &str) -> Option<i32> {
    if provider_name == crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME
        && model_name == crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL
    {
        Some(0)
    } else if matches!(provider_name, "genkit" | "gemini") {
        Some(99)
    } else {
        None
    }
}

fn dialog_cascade_ready(
    providers: &[ProviderRecord],
    models: &[ModelRecord],
    assignments: &[AssignmentRecord],
) -> bool {
    let mut local_reasoner = false;
    let mut gemini = false;
    for assignment in assignments.iter().filter(|assignment| {
        assignment.workflow_key == "dialog"
            && assignment.scope == "global"
            && assignment.role == "fallback"
    }) {
        let Some(model) = models
            .iter()
            .find(|model| model.id == assignment.provider_model_id)
        else {
            continue;
        };
        let Some(provider) = providers
            .iter()
            .find(|provider| provider.id == model.provider_id)
        else {
            continue;
        };
        match canonical_dialog_fallback_order(&provider.name, &model.model_name) {
            Some(0) => local_reasoner = true,
            Some(99) => gemini = true,
            _ => {}
        }
    }
    local_reasoner && gemini
}

/// Normalize the two memory LLM workflows after every model/provider backfill
/// has had a chance to materialize env-backed rows. Migration 179 handles an
/// upgraded database; this guarded pass makes a brand-new database converge
/// after its models are seeded during the first startup.
pub async fn backfill_memory_routing_cascades(pool: &PgPool) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;
    let providers = list_providers(&mut *pool).await?;
    let models = list_models(&mut *pool).await?;
    let assignments = list_assignments(&mut *pool).await?;
    let extraction = if app_setting_present(&mut *pool, MEMORY_EXTRACTION_CASCADE_KEY).await? {
        None
    } else {
        resolved_memory_workflow_targets(MEMORY_EXTRACTION_WORKFLOW, &providers, &models)
    };
    let subject_merge = if app_setting_present(&mut *pool, MEMORY_SUBJECT_MERGE_CASCADE_KEY).await?
    {
        None
    } else {
        resolved_memory_workflow_targets(MEMORY_SUBJECT_MERGE_WORKFLOW, &providers, &models)
    };
    let normalize_dialog = !app_setting_present(&mut *pool, DIALOG_FALLBACK_CASCADE_KEY).await?
        && dialog_cascade_ready(&providers, &models, &assignments);
    if extraction.is_none() && subject_merge.is_none() && !normalize_dialog {
        return Ok(false);
    }

    // Keep the route replacement, shared-pool reconciliation, overflow disable,
    // and their guards atomic. The runtime loads the routing snapshot only after
    // this transaction commits, so it can never publish a half-replaced chain.

    if let Some(targets) = subject_merge.as_ref() {
        sqlx::query(
            "INSERT INTO workflows (key, kind, full_routing, retry_max_hops, retry_wall_ms, enabled, \
             lane_priority, fallback_reserve_ms) \
             VALUES ($1, 'chat', FALSE, 2, 900000, TRUE, 2, 0) \
             ON CONFLICT (key) DO UPDATE SET kind = EXCLUDED.kind, \
             full_routing = EXCLUDED.full_routing, retry_max_hops = EXCLUDED.retry_max_hops, \
             retry_wall_ms = EXCLUDED.retry_wall_ms, enabled = EXCLUDED.enabled, \
             lane_priority = EXCLUDED.lane_priority, \
             fallback_reserve_ms = EXCLUDED.fallback_reserve_ms",
        )
        .bind(MEMORY_SUBJECT_MERGE_WORKFLOW)
        .execute(&mut *transaction)
        .await?;

        let capacity_pool_id: i64 = sqlx::query_scalar(
            "INSERT INTO llm_capacity_pools (name, max_concurrency, description, config) \
             VALUES ($1, 1, $2, '{\"managed_by\":\"memory_routing_cascades_v1\"}'::jsonb) \
             ON CONFLICT (name) DO UPDATE SET max_concurrency = 1, \
             config = CASE \
                 WHEN llm_capacity_pools.config ? 'memory_routing_cascades_v1_previous_max_concurrency' \
                 THEN llm_capacity_pools.config \
                 ELSE jsonb_set(llm_capacity_pools.config, \
                     '{memory_routing_cascades_v1_previous_max_concurrency}', \
                     COALESCE(to_jsonb(llm_capacity_pools.max_concurrency), 'null'::jsonb), TRUE) \
             END, updated_at = now() \
             RETURNING id",
        )
        .bind(MEMORY_GPU2_POOL)
        .bind("Dedicated GPU2 budget for Qwen3.8 NInfer.")
        .fetch_one(&mut *transaction)
        .await?;

        let mut gpu2_model_ids = targets
            .iter()
            .map(|(_, model_id)| *model_id)
            .collect::<Vec<_>>();
        gpu2_model_ids.sort_unstable();
        gpu2_model_ids.dedup();
        for model_id in gpu2_model_ids {
            sqlx::query(
                "UPDATE provider_models SET \
                 config = CASE \
                     WHEN config ? 'memory_routing_cascades_v1_previous_pool_id' THEN config \
                     ELSE jsonb_set(config, '{memory_routing_cascades_v1_previous_pool_id}', \
                         COALESCE(to_jsonb(pool_id), 'null'::jsonb), TRUE) \
                 END, pool_id = $1 \
                 WHERE id = $2 AND pool_id IS DISTINCT FROM $1",
            )
            .bind(capacity_pool_id)
            .bind(model_id)
            .execute(&mut *transaction)
            .await?;
        }
        replace_memory_workflow_assignments(
            &mut transaction,
            MEMORY_SUBJECT_MERGE_WORKFLOW,
            targets,
        )
        .await?;
        upsert_app_setting(&mut *transaction, MEMORY_SUBJECT_MERGE_CASCADE_KEY, "1").await?;
    }

    if let Some(targets) = extraction.as_ref() {
        sqlx::query(
            "INSERT INTO workflows (key, kind, full_routing, retry_max_hops, retry_wall_ms, enabled, \
             lane_priority, fallback_reserve_ms) \
             VALUES ($1, 'chat', FALSE, 4, 900000, TRUE, 2, 0) \
             ON CONFLICT (key) DO UPDATE SET kind = EXCLUDED.kind, \
             full_routing = EXCLUDED.full_routing, retry_max_hops = EXCLUDED.retry_max_hops, \
             retry_wall_ms = EXCLUDED.retry_wall_ms, enabled = EXCLUDED.enabled, \
             lane_priority = EXCLUDED.lane_priority, \
             fallback_reserve_ms = EXCLUDED.fallback_reserve_ms",
        )
        .bind(MEMORY_EXTRACTION_WORKFLOW)
        .execute(&mut *transaction)
        .await?;
        replace_memory_workflow_assignments(&mut transaction, MEMORY_EXTRACTION_WORKFLOW, targets)
            .await?;
        upsert_app_setting(&mut *transaction, MEMORY_EXTRACTION_CASCADE_KEY, "1").await?;
    }

    if normalize_dialog {
        sqlx::query(
            "UPDATE workflows SET retry_max_hops = 5, retry_wall_ms = 180000 WHERE key = 'dialog'",
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "UPDATE workflow_assignments AS assignment SET fallback_order = \
             CASE WHEN provider.name = $1 AND model.model_name = $2 THEN 0 ELSE 99 END \
             FROM provider_models AS model, llm_providers AS provider \
             WHERE assignment.provider_model_id = model.id AND model.provider_id = provider.id \
             AND assignment.workflow_key = 'dialog' AND assignment.scope = 'global' \
             AND assignment.role = 'fallback' \
             AND ((provider.name = $1 AND model.model_name = $2) \
                  OR provider.name IN ('genkit', 'gemini'))",
        )
        .bind(crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME)
        .bind(crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "UPDATE workflow_triggers AS trigger SET enabled = FALSE, \
             params = trigger.params || '{\"disabled_by_memory_routing_cascades_v1\":true}'::jsonb \
             FROM workflow_assignments AS assignment, provider_models AS model, \
                  llm_providers AS provider \
             WHERE trigger.engage_assignment_id = assignment.id \
             AND assignment.provider_model_id = model.id AND model.provider_id = provider.id \
             AND trigger.workflow_key = 'dialog' AND trigger.enabled \
             AND assignment.workflow_key = 'dialog' AND assignment.scope = 'global' \
             AND assignment.role = 'overflow' AND provider.name IN ('genkit', 'gemini')",
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "UPDATE workflow_assignments AS assignment SET enabled = FALSE, \
             inference_overrides = assignment.inference_overrides \
                 || '{\"disabled_by_memory_routing_cascades_v1\":true}'::jsonb \
             FROM provider_models AS model, llm_providers AS provider \
             WHERE assignment.provider_model_id = model.id AND model.provider_id = provider.id \
             AND assignment.workflow_key = 'dialog' AND assignment.scope = 'global' \
             AND assignment.role = 'overflow' AND assignment.enabled \
             AND provider.name IN ('genkit', 'gemini')",
        )
        .execute(&mut *transaction)
        .await?;
        upsert_app_setting(&mut *transaction, DIALOG_FALLBACK_CASCADE_KEY, "1").await?;
    }

    transaction.commit().await?;
    tracing::info!(
        extraction = extraction.is_some(),
        subject_merge = subject_merge.is_some(),
        dialog = normalize_dialog,
        extraction_hops = 4,
        subject_merge_hops = 2,
        pool = MEMORY_GPU2_POOL,
        "backfilled independent memory routing cascades"
    );
    Ok(true)
}

const NOTICE_REWRITE_ROUTE_KEY: &str = "llm.routing.notice_rewrite_v1";

/// Give `notice_rewrite` the chain `translation` has: both are short user-facing
/// rewrites of a given text. Runs once, after the translation route exists; the
/// operator then tunes the two workflows separately. The 2 s fallback reserve lets a
/// notice wait briefly for a busy primary lane inside its 6 s budget.
pub async fn backfill_notice_rewrite_route(pool: &PgPool) -> Result<bool, StorageError> {
    let mut transaction = begin_bootstrap_update(pool).await?;
    let pool = &mut *transaction;
    if app_setting_present(&mut *pool, NOTICE_REWRITE_ROUTE_KEY).await? {
        return Ok(false);
    }
    let assignments = list_assignments(&mut *pool).await?;
    let routed = assignments.iter().any(|assignment| {
        assignment.workflow_key == crate::notice_rewrite::NOTICE_REWRITE_WORKFLOW
    });
    let copies = if routed {
        Vec::new()
    } else {
        notice_rewrite_assignments(&assignments)
    };
    if !routed && copies.is_empty() {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO workflows (key, kind, full_routing, lane_priority, fallback_reserve_ms) \
         VALUES ($1, 'chat', FALSE, 1, 2000) ON CONFLICT (key) DO NOTHING",
    )
    .bind(crate::notice_rewrite::NOTICE_REWRITE_WORKFLOW)
    .execute(&mut *pool)
    .await?;
    for input in &copies {
        insert_assignment(&mut *pool, input).await?;
    }
    upsert_app_setting(&mut *pool, NOTICE_REWRITE_ROUTE_KEY, "1").await?;
    transaction.commit().await?;
    tracing::info!(
        assignments = copies.len(),
        "backfilled the notice rewrite route"
    );
    Ok(true)
}

/// The global `translation` assignments re-keyed to `notice_rewrite`, or nothing when
/// translation has no enabled primary.
fn notice_rewrite_assignments(assignments: &[AssignmentRecord]) -> Vec<AssignmentInput> {
    let translation = assignments
        .iter()
        .filter(|assignment| {
            assignment.workflow_key == crate::llm_translate::TRANSLATION_WORKFLOW
                && assignment.scope == "global"
        })
        .collect::<Vec<_>>();
    if !translation
        .iter()
        .any(|assignment| assignment.enabled && assignment.role == "primary")
    {
        return Vec::new();
    }
    translation
        .into_iter()
        .map(|assignment| AssignmentInput {
            workflow_key: crate::notice_rewrite::NOTICE_REWRITE_WORKFLOW.to_owned(),
            scope: assignment.scope.clone(),
            role: assignment.role.clone(),
            provider_model_id: assignment.provider_model_id,
            weight: assignment.weight,
            fallback_order: assignment.fallback_order,
            canary_percent: assignment.canary_percent,
            enabled: assignment.enabled,
            inference_overrides: json!({ "created_by_notice_rewrite_route_v1": true }),
            cb_failure_threshold: assignment.cb_failure_threshold,
            cb_cooldown_ms: assignment.cb_cooldown_ms,
        })
        .collect()
}

async fn replace_memory_workflow_assignments(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    workflow_key: &str,
    targets: &[(MemoryRoutingCascadeTarget, i64)],
) -> Result<(), StorageError> {
    sqlx::query("DELETE FROM workflow_assignments WHERE workflow_key = $1 AND scope = 'global'")
        .bind(workflow_key)
        .execute(&mut **transaction)
        .await?;
    for (target, provider_model_id) in targets {
        sqlx::query(
            "INSERT INTO workflow_assignments (workflow_key, scope, role, provider_model_id, \
             weight, fallback_order, enabled, inference_overrides, cb_failure_threshold, \
             cb_cooldown_ms) VALUES ($1, 'global', $2, $3, $4, $5, TRUE, '{}'::jsonb, 5, 30000)",
        )
        .bind(target.workflow_key)
        .bind(target.role)
        .bind(provider_model_id)
        .bind(target.weight)
        .bind(target.fallback_order)
        .execute(&mut **transaction)
        .await?;
    }
    Ok(())
}

/// A worker fleet whose size follows its workflow's primary lane pool.
pub struct LaneWorkerScale {
    pub workflow_key: &'static str,
    pub per_lane: u32,
    /// Configured minimum; the lane-derived count never drops below it.
    pub floor: u32,
    pub cap: u32,
    pub scale: tokio::sync::watch::Sender<u32>,
}

impl LaneWorkerScale {
    /// Worker count for `table`; `None` when the primary has no lane pool, so
    /// the running count stays.
    #[must_use]
    pub fn desired(&self, table: &RoutingTable) -> Option<u32> {
        openplotva_llm::router::lane_worker_count(table, self.workflow_key, self.per_lane, self.cap)
            .map(|workers| workers.max(self.floor))
    }

    fn apply(&self, table: &RoutingTable) {
        if let Some(desired) = self.desired(table) {
            let _ = self.scale.send(desired);
        }
    }
}

/// Everything the runtime rebuilds when the routing configuration changes:
/// the published table, the lane pool registry, the dialog and memory worker
/// scales, and the lane check against Discovery. Breakers/triggers are
/// deliberately absent — their state must survive a reload untouched.
pub struct RouterRuntime {
    pub handle: Arc<RouterHandle>,
    pub pools: Arc<openplotva_llm::router::PoolRegistry>,
    pub dialog_workers: Option<LaneWorkerScale>,
    pub memory_workers: Option<LaneWorkerScale>,
    pub(crate) lane_check: Option<crate::lane_checks::LaneCheck>,
}

impl RouterRuntime {
    /// Reconcile the live pool registry and worker scales with the currently
    /// published table.
    pub fn apply_published_table(&self) {
        let table = self.handle.snapshot();
        self.pools.apply(&table.pool_specs());
        for workers in [&self.dialog_workers, &self.memory_workers]
            .into_iter()
            .flatten()
        {
            workers.apply(&table);
        }
    }
}

/// Rebuild the table from the database, publish it atomically, and reconcile
/// the pool registry / worker scale with it.
pub async fn reload_router_runtime(
    runtime: &RouterRuntime,
    pool: &PgPool,
) -> Result<(), StorageError> {
    let table = load_routing_table(pool).await?;
    runtime.handle.store(table);
    runtime.apply_published_table();
    if let Some(check) = runtime.lane_check.clone() {
        let table = runtime.handle.snapshot();
        tokio::spawn(async move {
            check.run(&table).await;
        });
    }
    Ok(())
}

fn overrides_from_json(value: &Value) -> InferenceOverrides {
    let object = value.as_object();
    let get_f64 = |key: &str| object.and_then(|map| map.get(key)).and_then(Value::as_f64);
    let get_i32 = |key: &str| {
        object
            .and_then(|map| map.get(key))
            .and_then(Value::as_i64)
            .map(|n| n as i32)
    };
    InferenceOverrides {
        temperature: get_f64("temperature"),
        max_tokens: get_i32("max_tokens"),
        frequency_penalty: get_f64("frequency_penalty"),
        presence_penalty: get_f64("presence_penalty"),
        repeat_penalty: get_f64("repeat_penalty"),
        extra: value.clone(),
    }
}

fn experiment_variant(record: &AssignmentRecord) -> Option<String> {
    if let Some(label) = record
        .inference_overrides
        .as_object()
        .and_then(|map| map.get("variant"))
        .and_then(Value::as_str)
    {
        return Some(label.to_owned());
    }
    match record.role.as_str() {
        "canary" => Some("canary".to_owned()),
        "shadow" => Some("shadow".to_owned()),
        _ => None,
    }
}

fn candidate_from_assignment(
    record: &AssignmentRecord,
    models: &HashMap<i64, &ModelRecord>,
    providers: &HashMap<i64, ProviderRow>,
    kind: Kind,
) -> Option<Candidate> {
    let model = models.get(&record.provider_model_id)?;
    if !model.enabled || !model_matches_kind(model, kind) {
        return None;
    }
    let provider = providers.get(&model.provider_id)?;
    if !provider.enabled || provider.kind != kind {
        return None;
    }
    let role = Role::from_db(&record.role)?;
    Some(Candidate {
        provider: model.provider_id,
        model: model.id,
        role,
        weight: record.weight.unwrap_or(0).max(0) as u32,
        fallback_order: record.fallback_order.unwrap_or(0),
        canary_percent: record.canary_percent.unwrap_or(0).max(0) as u32,
        overrides: overrides_from_json(&record.inference_overrides),
        experiment_variant: experiment_variant(record),
        breaker: BreakerConfig {
            fail_threshold: record.cb_failure_threshold.max(1) as u32,
            cooldown: Duration::from_millis(record.cb_cooldown_ms.max(0) as u64),
        },
    })
}

fn model_matches_kind(model: &ModelRecord, kind: Kind) -> bool {
    let capability = match kind {
        Kind::Chat => "chat",
        Kind::Vision => "vision",
        Kind::Embedding => "embedding",
        Kind::Image => "image",
        Kind::Music => "music",
        Kind::PrivacyFilter => "privacy_filter",
        Kind::Asr => "asr",
    };
    if !model.capabilities.iter().any(|c| c == capability) {
        return false;
    }
    if kind == Kind::Embedding && model.embedding_dim != Some(512) {
        return false;
    }
    true
}

fn trigger_condition(record: &TriggerRecord) -> Option<TriggerCondition> {
    match record.trigger_type.as_str() {
        "queue_depth" => Some(TriggerCondition::QueueDepth {
            queue: record.queue_name.clone().unwrap_or_default(),
            high: record.high_watermark.unwrap_or(0).max(0) as usize,
            low: record.low_watermark.unwrap_or(0).max(0) as usize,
        }),
        "error_rate" => {
            let params = record.params.as_object();
            let provider = params
                .and_then(|map| map.get("provider_id"))
                .and_then(Value::as_i64)?;
            let model = params
                .and_then(|map| map.get("model_id"))
                .and_then(Value::as_i64)?;
            let threshold = params
                .and_then(|map| map.get("threshold"))
                .and_then(Value::as_f64)
                .unwrap_or(0.5);
            let window_s = params
                .and_then(|map| map.get("window_s"))
                .and_then(Value::as_u64)
                .unwrap_or(60);
            Some(TriggerCondition::ErrorRate {
                provider,
                model,
                threshold,
                window: Duration::from_secs(window_s),
            })
        }
        "time_of_day" => {
            let params = record.params.as_object();
            let start = params
                .and_then(|map| map.get("start"))
                .and_then(Value::as_str)
                .and_then(parse_hh_mm)?;
            let end = params
                .and_then(|map| map.get("end"))
                .and_then(Value::as_str)
                .and_then(parse_hh_mm)?;
            Some(TriggerCondition::TimeOfDay {
                start_minute: start,
                end_minute: end,
            })
        }
        "provider_capacity" => {
            let params = record.params.as_object();
            let provider = params
                .and_then(|map| map.get("provider_id"))
                .and_then(Value::as_i64)?;
            let model = params
                .and_then(|map| map.get("model_id"))
                .and_then(Value::as_i64)?;
            let cooldown_ms = params
                .and_then(|map| map.get("cooldown_ms"))
                .and_then(Value::as_u64)
                .unwrap_or(30_000);
            Some(TriggerCondition::ProviderCapacity {
                provider,
                model,
                cooldown: Duration::from_millis(cooldown_ms),
            })
        }
        _ => None,
    }
}

/// Parse `"HH:MM"` into minutes since midnight (0..1440).
fn parse_hh_mm(value: &str) -> Option<u32> {
    let (hh, mm) = value.split_once(':')?;
    let hours: u32 = hh.trim().parse().ok()?;
    let minutes: u32 = mm.trim().parse().ok()?;
    if hours >= 24 || minutes >= 60 {
        return None;
    }
    Some(hours * 60 + minutes)
}

/// Convert a persisted snapshot into the in-memory routing table.
#[must_use]
pub fn build_routing_table(snapshot: &RoutingSnapshot) -> RoutingTable {
    let mut providers: HashMap<i64, ProviderRow> = HashMap::new();
    for record in &snapshot.providers {
        if !record.enabled {
            continue;
        }
        let Some(kind) = Kind::from_db(&record.kind) else {
            tracing::warn!(provider = %record.name, kind = %record.kind, "skipping provider with unknown kind");
            continue;
        };
        providers.insert(
            record.id,
            ProviderRow {
                id: record.id,
                name: record.name.clone(),
                kind,
                protocol: record.protocol.clone(),
                runtime_hint: record.runtime_hint.clone(),
                endpoint: record.endpoint.clone(),
                discovery_service_name: record.discovery_service_name.clone(),
                discovery_endpoint_name: record.discovery_endpoint_name.clone(),
                api_key_ref: record.api_key_ref.clone(),
                api_key_encrypted: record.api_key_encrypted.clone(),
                enabled: record.enabled,
                config: record.config.clone(),
            },
        );
    }

    let mut model_rows: HashMap<i64, ModelRow> = HashMap::new();
    let model_records: HashMap<i64, &ModelRecord> =
        snapshot.models.iter().map(|m| (m.id, m)).collect();
    for record in &snapshot.models {
        if !record.enabled || !providers.contains_key(&record.provider_id) {
            continue;
        }
        model_rows.insert(
            record.id,
            ModelRow {
                id: record.id,
                provider: record.provider_id,
                model_name: record.model_name.clone(),
                base_url: record.base_url.clone(),
                capabilities: record.capabilities.clone(),
                embedding_dim: record.embedding_dim,
                pool_id: record.pool_id,
                enabled: record.enabled,
                config: record.config.clone(),
            },
        );
    }

    let pool_specs: HashMap<i64, PoolSpec> = snapshot
        .pools
        .iter()
        .map(|pool| {
            (
                pool.id,
                PoolSpec {
                    id: pool.id,
                    max_concurrency: pool.max_concurrency.and_then(|max| u32::try_from(max).ok()),
                },
            )
        })
        .collect();

    let workflows: HashMap<&str, &WorkflowRecord> = snapshot
        .workflows
        .iter()
        .map(|w| (w.key.as_str(), w))
        .collect();

    // Triggers grouped by workflow (the schema does not scope triggers).
    let mut triggers_by_workflow: HashMap<&str, Vec<&TriggerRecord>> = HashMap::new();
    for record in &snapshot.triggers {
        if record.enabled {
            triggers_by_workflow
                .entry(record.workflow_key.as_str())
                .or_default()
                .push(record);
        }
    }

    // Assignments indexed by (workflow, scope).
    let mut by_key_scope: HashMap<(&str, &str), Vec<&AssignmentRecord>> = HashMap::new();
    for record in &snapshot.assignments {
        if record.enabled {
            by_key_scope
                .entry((record.workflow_key.as_str(), record.scope.as_str()))
                .or_default()
                .push(record);
        }
    }

    let mut table = RoutingTable::new(providers.clone(), model_rows);
    table.set_pools(pool_specs);
    table.set_pool_names(
        snapshot
            .pools
            .iter()
            .map(|pool| (pool.id, pool.name.clone()))
            .collect(),
    );

    for (&(workflow_key, scope_str), assignments) in &by_key_scope {
        let Some(workflow) = workflows.get(workflow_key) else {
            continue;
        };
        if !workflow.enabled {
            continue;
        }
        let scope = match scope_str {
            "vip" => Scope::Vip,
            _ => Scope::Global,
        };
        let Some(route) = build_route(
            workflow,
            assignments,
            &triggers_by_workflow,
            &model_records,
            &providers,
        ) else {
            continue;
        };
        table.set_route(scope, route);
    }

    table
}

fn build_route(
    workflow: &WorkflowRecord,
    assignments: &[&AssignmentRecord],
    triggers_by_workflow: &HashMap<&str, Vec<&TriggerRecord>>,
    models: &HashMap<i64, &ModelRecord>,
    providers: &HashMap<i64, ProviderRow>,
) -> Option<WorkflowRoute> {
    let kind = Kind::from_db(&workflow.kind)?;
    let mut primary = Vec::new();
    let mut fallback_tail = Vec::new();
    let mut canary = Vec::new();
    let mut shadow = Vec::new();

    for record in assignments {
        let Some(candidate) = candidate_from_assignment(record, models, providers, kind) else {
            continue;
        };
        match candidate.role {
            Role::Primary => primary.push(candidate),
            Role::Fallback => fallback_tail.push(candidate),
            // Config-only workflows ignore weighting/experiments entirely.
            Role::Canary if workflow.full_routing => canary.push(candidate),
            Role::Shadow if workflow.full_routing => shadow.push(candidate),
            // Overflow candidates are attached via triggers below.
            _ => {}
        }
    }

    // Resolve triggers to their engaged overflow candidates (full routing only).
    let mut triggers = Vec::new();
    if workflow.full_routing
        && let Some(records) = triggers_by_workflow.get(workflow.key.as_str())
    {
        let assignment_by_id: HashMap<i64, &AssignmentRecord> =
            assignments.iter().map(|a| (a.id, *a)).collect();
        for record in records {
            let Some(condition) = trigger_condition(record) else {
                continue;
            };
            let Some(engage_record) = assignment_by_id.get(&record.engage_assignment_id) else {
                // The engaged assignment may be a different scope; skip if absent here.
                continue;
            };
            let Some(mut engage) =
                candidate_from_assignment(engage_record, models, providers, kind)
            else {
                continue;
            };
            engage.role = Role::Overflow;
            triggers.push(TriggerSpec {
                id: record.id,
                condition,
                engage,
            });
        }
    }

    Some(WorkflowRoute {
        key: workflow.key.clone(),
        kind,
        full_routing: workflow.full_routing,
        primary,
        fallback_tail,
        canary,
        triggers,
        shadow,
        retry: RetryBudget {
            max_hops: workflow.retry_max_hops.max(1) as u32,
            wall_clock: Duration::from_millis(workflow.retry_wall_ms.max(0) as u64),
        },
        lane_priority: LanePriority::from_db(workflow.lane_priority),
        fallback_reserve: Duration::from_millis(workflow.fallback_reserve_ms.max(0) as u64),
    })
}

#[cfg(test)]
mod tests {
    use openplotva_llm::router::{BreakerLiveness, BreakerSet, TriggerState, select};
    use openplotva_storage::database as sqlx;
    use openplotva_storage::llm_routing::{
        AssignmentRecord, ModelRecord, PoolRecord, ProviderRecord, RoutingSnapshot, TriggerRecord,
        WorkflowRecord,
    };
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use serde_json::json;

    use super::*;

    #[test]
    fn memory_routing_backfill_matches_the_canonical_cascades() {
        assert_eq!(MEMORY_EXTRACTION_WORKFLOW, "memory_extraction");
        assert_eq!(MEMORY_SUBJECT_MERGE_WORKFLOW, "memory_subject_merge");
        let targets = memory_routing_cascade_targets()
            .iter()
            .map(|target| {
                (
                    target.workflow_key,
                    target.role,
                    target.provider_name,
                    target.model_name,
                    target.fallback_order,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            targets,
            vec![
                (
                    "memory_extraction",
                    "primary",
                    "vram-cloud",
                    "vram.cloud/qwen3.6-35b-a3b",
                    None,
                ),
                (
                    "memory_extraction",
                    "fallback",
                    "vram-cloud",
                    "vram.cloud/qwen3.6-27b",
                    Some(0),
                ),
                (
                    "memory_extraction",
                    "fallback",
                    "aifarm-ninfer-gpu2",
                    crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
                    Some(1),
                ),
                (
                    "memory_subject_merge",
                    "primary",
                    "aifarm-ninfer-gpu2",
                    crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
                    None,
                ),
            ]
        );
        assert_eq!(
            canonical_dialog_fallback_order(
                crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
                crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
            ),
            Some(0)
        );
        assert_eq!(
            canonical_dialog_fallback_order("genkit", "gemini-2.5-flash-lite"),
            Some(99)
        );
    }

    fn provider(id: i64, name: &str, kind: &str) -> ProviderRecord {
        ProviderRecord {
            id,
            name: name.to_owned(),
            kind: kind.to_owned(),
            protocol: None,
            runtime_hint: None,
            endpoint: None,
            discovery_service_name: None,
            discovery_endpoint_name: None,
            api_key_ref: Some("REF".to_owned()),
            api_key_encrypted: None,
            enabled: true,
            config: json!({}),
        }
    }

    #[test]
    fn only_live_verified_vram_cloud_models_advertise_vision() {
        for model_name in VRAM_CLOUD_VISION_MODELS {
            assert_eq!(
                vram_cloud_model_capabilities(model_name),
                vec!["chat", "tools", "vision"]
            );
        }
        assert_eq!(
            vram_cloud_model_capabilities("vram.cloud/text-only"),
            vec!["chat", "tools"]
        );
    }

    fn model(id: i64, provider_id: i64, name: &str) -> ModelRecord {
        ModelRecord {
            id,
            provider_id,
            model_name: name.to_owned(),
            display_name: None,
            base_url: None,
            capabilities: vec!["chat".to_owned()],
            embedding_dim: None,
            pool_id: None,
            enabled: true,
            config: json!({}),
        }
    }

    fn assignment(
        id: i64,
        workflow: &str,
        scope: &str,
        role: &str,
        model_id: i64,
        weight: Option<i32>,
    ) -> AssignmentRecord {
        AssignmentRecord {
            id,
            workflow_key: workflow.to_owned(),
            scope: scope.to_owned(),
            role: role.to_owned(),
            provider_model_id: model_id,
            weight,
            fallback_order: Some(0),
            canary_percent: None,
            enabled: true,
            inference_overrides: json!({}),
            cb_failure_threshold: 5,
            cb_cooldown_ms: 30_000,
        }
    }

    #[test]
    fn notice_rewrite_copies_the_global_translation_chain() {
        let mut disabled_primary = assignment(4, "translation", "global", "primary", 12, Some(50));
        disabled_primary.enabled = false;
        let assignments = vec![
            assignment(1, "translation", "global", "primary", 11, Some(100)),
            assignment(2, "translation", "global", "fallback", 12, None),
            assignment(3, "translation", "vip", "primary", 13, Some(100)),
            disabled_primary,
            assignment(5, "dialog", "global", "primary", 11, Some(100)),
        ];
        let copies = notice_rewrite_assignments(&assignments);
        assert_eq!(
            copies
                .iter()
                .map(|copy| (
                    copy.workflow_key.as_str(),
                    copy.role.as_str(),
                    copy.provider_model_id,
                    copy.enabled
                ))
                .collect::<Vec<_>>(),
            vec![
                ("notice_rewrite", "primary", 11, true),
                ("notice_rewrite", "fallback", 12, true),
                ("notice_rewrite", "primary", 12, false),
            ]
        );
        assert!(notice_rewrite_assignments(&assignments[1..]).is_empty());
    }

    fn dialog_snapshot() -> RoutingSnapshot {
        RoutingSnapshot {
            providers: vec![
                provider(1, "aifarm", "chat"),
                provider(2, "genkit", "chat"),
                provider(3, "gemini", "chat"),
            ],
            models: vec![
                model(10, 1, "Gemma 4 26B Heretic"),
                model(20, 2, "genkit-default"),
                model(30, 3, "gemini-2.5-flash"),
            ],
            workflows: vec![WorkflowRecord {
                key: "dialog".to_owned(),
                kind: "chat".to_owned(),
                full_routing: true,
                retry_max_hops: 3,
                retry_wall_ms: 60_000,
                enabled: true,
                lane_priority: 0,
                fallback_reserve_ms: 30_000,
            }],
            assignments: vec![
                assignment(100, "dialog", "global", "primary", 10, Some(100)),
                assignment(101, "dialog", "global", "fallback", 20, None),
                assignment(102, "dialog", "global", "overflow", 30, Some(100)),
            ],
            triggers: vec![TriggerRecord {
                id: 200,
                workflow_key: "dialog".to_owned(),
                trigger_type: "queue_depth".to_owned(),
                engage_assignment_id: 102,
                enabled: true,
                queue_name: Some("dialog-aifarm".to_owned()),
                high_watermark: Some(30),
                low_watermark: Some(20),
                params: json!({}),
            }],
            pools: vec![],
        }
    }

    fn dialog_snapshot_with_gpu0_lanes(width: i32) -> RoutingSnapshot {
        let mut snapshot = dialog_snapshot();
        snapshot.models[0].pool_id = Some(1);
        snapshot.pools.push(PoolRecord {
            id: 1,
            name: "aifarm-gpu0-dialog".to_owned(),
            max_concurrency: Some(width),
            description: None,
            config: json!({}),
        });
        snapshot
    }

    fn worker_scale(floor: u32) -> (LaneWorkerScale, tokio::sync::watch::Receiver<u32>) {
        let (scale, receiver) = tokio::sync::watch::channel(0);
        (
            LaneWorkerScale {
                workflow_key: "dialog",
                per_lane: 2,
                floor,
                cap: 24,
                scale,
            },
            receiver,
        )
    }

    #[test]
    fn worker_scales_follow_the_primary_lane_pool_and_keep_their_floor() {
        let table = build_routing_table(&dialog_snapshot_with_gpu0_lanes(8));
        assert_eq!(worker_scale(0).0.desired(&table), Some(16));
        assert_eq!(worker_scale(20).0.desired(&table), Some(20));

        let unpooled = build_routing_table(&dialog_snapshot());
        assert_eq!(
            worker_scale(3).0.desired(&unpooled),
            None,
            "a primary without lanes keeps the running count"
        );
    }

    #[test]
    fn a_routing_reload_resizes_dialog_and_memory_workers() {
        let handle = RouterHandle::new(build_routing_table(&dialog_snapshot_with_gpu0_lanes(8)));
        let (dialog, dialog_rx) = worker_scale(0);
        let (memory, memory_rx) = worker_scale(3);
        let runtime = RouterRuntime {
            handle: Arc::clone(&handle),
            pools: Arc::new(openplotva_llm::router::PoolRegistry::new()),
            dialog_workers: Some(dialog),
            memory_workers: Some(memory),
            lane_check: None,
        };

        runtime.apply_published_table();
        assert_eq!(*dialog_rx.borrow(), 16);
        assert_eq!(*memory_rx.borrow(), 16);

        handle.store(build_routing_table(&dialog_snapshot_with_gpu0_lanes(1)));
        runtime.apply_published_table();
        assert_eq!(*dialog_rx.borrow(), 2);
        assert_eq!(*memory_rx.borrow(), 3, "the configured floor holds");
    }

    #[test]
    fn workflow_lane_settings_reach_the_route() {
        let mut snapshot = dialog_snapshot();
        snapshot.workflows[0].lane_priority = 2;
        snapshot.workflows[0].fallback_reserve_ms = 0;
        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");
        assert_eq!(route.lane_priority, LanePriority::Background);
        assert_eq!(route.fallback_reserve, Duration::ZERO);

        let table = build_routing_table(&dialog_snapshot());
        let route = table.resolve("dialog", false).expect("dialog route");
        assert_eq!(route.lane_priority, LanePriority::Interactive);
        assert_eq!(route.fallback_reserve, Duration::from_secs(30));
    }

    #[test]
    fn builds_dialog_route_with_primary_fallback_and_trigger() {
        let table = build_routing_table(&dialog_snapshot());
        let route = table.resolve("dialog", false).expect("dialog route");
        assert_eq!(route.primary.len(), 1);
        assert_eq!(route.primary[0].provider, 1);
        assert_eq!(route.fallback_tail.len(), 1);
        assert_eq!(route.fallback_tail[0].provider, 2);
        assert_eq!(route.triggers.len(), 1);
        assert_eq!(route.triggers[0].engage.provider, 3);
    }

    #[test]
    fn canonical_dialog_route_ignores_disabled_gemini_overflow_when_trigger_state_is_engaged() {
        let mut snapshot = dialog_snapshot();
        snapshot.providers.push(provider(
            4,
            crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
            "chat",
        ));
        snapshot.models.push(model(
            40,
            4,
            crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
        ));
        snapshot.assignments[1].fallback_order = Some(99);
        snapshot.assignments[2].enabled = false;
        snapshot.triggers[0].enabled = false;
        let mut maple = assignment(103, "dialog", "global", "fallback", 40, None);
        maple.fallback_order = Some(0);
        snapshot.assignments.push(maple);

        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");
        let breakers = BreakerSet::new();
        let liveness = BreakerLiveness::new(&breakers, std::time::Instant::now());
        let engaged = TriggerState::new();
        engaged.set_engaged(200, true);
        let mut rng = StdRng::seed_from_u64(1);

        let attempts = select(route, &liveness, &engaged, &mut rng);
        assert_eq!(
            attempts
                .iter()
                .map(|attempt| attempt.model)
                .collect::<Vec<_>>(),
            vec![10, 40, 20]
        );
    }

    #[test]
    fn gpu_provider_classification_separates_ninfer_from_vibethinker() {
        let config = AppConfig::from_raw(openplotva_config::RawConfig::default()).expect("config");

        assert_eq!(
            gpu_provider_name(crate::agent_runtime::VIBETHINKER_SERVICE_NAME, &config),
            crate::agent_runtime::VIBETHINKER_PROVIDER_NAME
        );
        assert_eq!(
            gpu_provider_name(
                crate::agent_runtime::DEFAULT_LOCAL_REASONER_SERVICE_NAME,
                &config,
            ),
            crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME
        );
        assert_eq!(
            gpu_runtime_hint(crate::agent_runtime::VIBETHINKER_SERVICE_NAME),
            "llama_cpp"
        );
        assert_eq!(
            gpu_runtime_hint(crate::agent_runtime::DEFAULT_LOCAL_REASONER_SERVICE_NAME),
            "ninfer"
        );
        assert_eq!(gpu_provider_name("llm-openai", &config), "aifarm");
        assert_eq!(
            gpu_provider_name("llm-openai-another-model", &config),
            "aifarm-another-model"
        );
    }

    #[test]
    fn asr_models_match_only_asr_capability() {
        let mut model = model(10, 1, "gigaam-v3-vosk-fallback");
        assert!(!model_matches_kind(&model, Kind::Asr));

        model.capabilities = vec!["asr".to_owned()];
        assert!(model_matches_kind(&model, Kind::Asr));

        assert!(!model_matches_kind(&model, Kind::Image));
    }

    #[test]
    fn draw_gpu_pool_follows_existing_primary_draw_model_pool() {
        let providers = vec![
            provider(1, DRAW_API_PROVIDER, "image"),
            provider(2, ASR_PROVIDER, "asr"),
        ];
        let mut primary_draw = model(10, 1, DRAW_API_MODEL);
        primary_draw.pool_id = Some(3);
        let mut alternate_draw = model(11, 1, BOOGU_TURBO_MODEL);
        alternate_draw.pool_id = Some(5);
        let mut asr = model(20, 2, ASR_MODEL);
        asr.pool_id = Some(5);

        let pool_id = preferred_provider_pool_id(
            &providers,
            &[primary_draw, alternate_draw, asr],
            DRAW_API_PROVIDER,
            DRAW_API_MODEL,
        );

        assert_eq!(pool_id, Some(3));
    }

    #[test]
    fn draw_gpu_pool_uses_any_existing_draw_pool_when_primary_is_unpooled() {
        let providers = vec![provider(1, DRAW_API_PROVIDER, "image")];
        let primary_draw = model(10, 1, DRAW_API_MODEL);
        let mut alternate_draw = model(11, 1, BOOGU_TURBO_MODEL);
        alternate_draw.pool_id = Some(7);

        let pool_id = preferred_provider_pool_id(
            &providers,
            &[primary_draw, alternate_draw],
            DRAW_API_PROVIDER,
            DRAW_API_MODEL,
        );

        assert_eq!(pool_id, Some(7));
    }

    #[test]
    fn taskman_priority_keeps_draw_pooled_and_asr_unpooled() {
        assert_eq!(gpu_pool_target(DRAW_API_PROVIDER, 3), Some(3));
        assert_eq!(gpu_pool_target(ASR_PROVIDER, 3), None);
    }

    #[test]
    fn asr_priority_repair_waits_for_draw_and_asr_models() {
        let draw = provider(1, DRAW_API_PROVIDER, "image");
        let asr = provider(2, ASR_PROVIDER, "asr");
        let draw_model = model(10, draw.id, DRAW_API_MODEL);
        let asr_model = model(20, asr.id, ASR_MODEL);

        assert!(!draw_and_asr_models_ready(
            std::slice::from_ref(&draw),
            std::slice::from_ref(&draw_model),
        ));
        assert!(!draw_and_asr_models_ready(
            &[draw.clone(), asr.clone()],
            std::slice::from_ref(&draw_model),
        ));
        assert!(draw_and_asr_models_ready(
            &[draw, asr],
            &[draw_model, asr_model],
        ));
    }

    #[test]
    fn build_routing_table_carries_pool_specs_and_model_pool_ids() {
        let mut snapshot = dialog_snapshot();
        snapshot.models[0].pool_id = Some(7);
        snapshot.pools = vec![
            openplotva_storage::llm_routing::PoolRecord {
                id: 7,
                name: "aifarm-dialog".to_owned(),
                max_concurrency: Some(2),
                description: None,
                config: serde_json::json!({}),
            },
            openplotva_storage::llm_routing::PoolRecord {
                id: 8,
                name: "unlimited".to_owned(),
                max_concurrency: None,
                description: None,
                config: serde_json::json!({}),
            },
        ];

        let table = build_routing_table(&snapshot);
        assert_eq!(table.model(10).and_then(|m| m.pool_id), Some(7));
        assert_eq!(
            table.pool(7),
            Some(&PoolSpec {
                id: 7,
                max_concurrency: Some(2)
            })
        );
        assert_eq!(
            table.pool(8),
            Some(&PoolSpec {
                id: 8,
                max_concurrency: None
            })
        );
        let mut specs = table.pool_specs();
        specs.sort_by_key(|spec| spec.id);
        assert_eq!(specs.len(), 2);
        assert_eq!(table.pool_name(7), Some("aifarm-dialog"));
        assert_eq!(table.pool_name(9), None);
    }

    #[test]
    fn reproduces_current_behavior_without_trigger_then_overflow_when_engaged() {
        let table = build_routing_table(&dialog_snapshot());
        let route = table.resolve("dialog", false).expect("route");
        let breakers = BreakerSet::new();
        let liveness = BreakerLiveness::new(&breakers, std::time::Instant::now());
        let mut rng = StdRng::seed_from_u64(1);

        // No trigger engaged: aifarm primary, then genkit fallback. No gemini.
        let idle = TriggerState::new();
        let attempts = select(route, &liveness, &idle, &mut rng);
        assert_eq!(attempts[0].provider, 1);
        assert!(attempts.iter().all(|a| a.provider != 3));

        // Queue-depth trigger engaged: gemini overflow joins the pool.
        let engaged = TriggerState::new();
        engaged.set_engaged(200, true);
        let attempts = select(route, &liveness, &engaged, &mut rng);
        assert!(attempts.iter().any(|a| a.provider == 3));
    }

    #[test]
    fn subject_merge_targets_resolve_with_ninfer_alone() {
        let providers = vec![provider(
            2,
            crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
            "chat",
        )];
        let models = vec![model(
            11,
            2,
            crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
        )];

        assert_eq!(
            resolved_memory_workflow_targets(MEMORY_SUBJECT_MERGE_WORKFLOW, &providers, &models,)
                .expect("subject merge targets")
                .len(),
            1
        );
        assert!(
            resolved_memory_workflow_targets(MEMORY_EXTRACTION_WORKFLOW, &providers, &models)
                .is_none()
        );
    }

    #[tokio::test]
    async fn live_bootstrap_rolls_back_failed_markers_and_serializes_replay()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(dsn) = std::env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let admin = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let schema = format!("routing_bootstrap_{suffix}");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await?;
        let search_path = format!("{schema},public");
        let options = dsn
            .parse::<sqlx::postgres::PgConnectOptions>()?
            .options([("search_path", search_path.as_str())]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await?;
        let result: Result<(), Box<dyn std::error::Error>> = async {
            openplotva_storage::run_migrations_on(&pool).await?;
            let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_class AS c JOIN pg_namespace AS n ON c.relnamespace=n.oid WHERE n.nspname=$1 AND c.relname=ANY($2)")
                .bind(&schema).bind(vec!["app_settings", "llm_providers", "provider_models", "workflows", "workflow_assignments", "workflow_triggers", "llm_capacity_pools"])
                .fetch_one(&pool).await?;
            assert_eq!(tables, 7, "fixtures must own all modified tables");
            sqlx::raw_sql("TRUNCATE workflow_triggers, workflow_assignments, provider_models, llm_providers, llm_capacity_pools RESTART IDENTITY CASCADE; DELETE FROM app_settings WHERE key LIKE 'llm.routing.%'; ALTER TABLE app_settings ADD CONSTRAINT reject_seed_marker CHECK (key <> 'llm.routing.seeded')")
                .execute(&pool).await?;
            let config = AppConfig::from_raw(openplotva_config::RawConfig::default())?;
            let error = seed_routing_from_env(&pool, &config).await.expect_err("marker must fail");
            assert!(error.to_string().contains("reject_seed_marker"), "{error}");
            let counts: (i64,i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM llm_providers), (SELECT count(*) FROM provider_models), (SELECT count(*) FROM workflow_assignments), (SELECT count(*) FROM app_settings WHERE key='llm.routing.seeded')")
                .fetch_one(&pool).await?;
            assert_eq!(counts, (0,0,0,0));
            sqlx::query("ALTER TABLE app_settings DROP CONSTRAINT reject_seed_marker").execute(&pool).await?;
            let (left,right) = tokio::join!(seed_routing_from_env(&pool,&config), seed_routing_from_env(&pool,&config));
            assert_ne!(left?, right?, "one concurrent startup seeds, the other sees its marker");
            assert_eq!(openplotva_storage::app_settings::app_setting(&pool, SEEDED_KEY).await?.as_deref(), Some("1"));
            sqlx::query("UPDATE llm_providers SET endpoint='https://operator.invalid/kept' WHERE name='aifarm'").execute(&pool).await?;
            assert!(!seed_routing_from_env(&pool, &config).await?);
            let endpoint: Option<String> = sqlx::query_scalar("SELECT endpoint FROM llm_providers WHERE name='aifarm'").fetch_one(&pool).await?;
            assert_eq!(endpoint.as_deref(), Some("https://operator.invalid/kept"));

            sqlx::query("UPDATE provider_models SET model_name=$1 WHERE provider_id IN (SELECT id FROM llm_providers WHERE name='genkit')")
                .bind(STALE_GENKIT_FLASH_MODEL).execute(&pool).await?;
            sqlx::query("ALTER TABLE app_settings ADD CONSTRAINT reject_genkit_marker CHECK (key <> 'llm.routing.genkit_flash_fixed')").execute(&pool).await?;
            let error = backfill_genkit_flash_model(&pool, &config).await.expect_err("marker must fail");
            assert!(error.to_string().contains("reject_genkit_marker"), "{error}");
            let model: String = sqlx::query_scalar("SELECT model_name FROM provider_models WHERE provider_id IN (SELECT id FROM llm_providers WHERE name='genkit') LIMIT 1").fetch_one(&pool).await?;
            assert_eq!(model, STALE_GENKIT_FLASH_MODEL, "marker failure must roll back its preceding update");
            sqlx::query("ALTER TABLE app_settings DROP CONSTRAINT reject_genkit_marker").execute(&pool).await?;
            assert!(backfill_genkit_flash_model(&pool, &config).await?);
            assert!(!backfill_genkit_flash_model(&pool, &config).await?);

            backfill_vram_cloud_from_env(&pool,&config).await?;
            backfill_vram_cloud_vision_fallback(&pool).await?;
            backfill_gpu_models(&pool,&config).await?;
            backfill_dialog_local_reasoner_fallback(&pool,&config).await?;
            backfill_declarative_v2(&pool,&config).await?;
            backfill_image_generation_draw_api_primary(&pool,&config).await?;
            backfill_boogu_image_slots(&pool,&config).await?;
            backfill_asr_routing(&pool,&config).await?;
            backfill_provider_protocols(&pool).await?;
            backfill_capacity_pools(&pool,&config).await?;
            backfill_memory_routing_cascades(&pool).await?;
            Ok(())
        }.await;
        pool.close().await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await?;
        admin.close().await;
        result
    }

    #[tokio::test]
    async fn live_memory_backfill_is_atomic_and_subject_merge_does_not_wait_for_vram()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(dsn) = std::env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        sqlx::raw_sql(
            "CREATE TEMP TABLE app_settings (\
                key TEXT PRIMARY KEY, value TEXT NOT NULL, \
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()\
             ); \
             CREATE TEMP TABLE workflows (\
                key TEXT PRIMARY KEY, kind TEXT NOT NULL, full_routing BOOLEAN NOT NULL, \
                retry_max_hops INTEGER NOT NULL, retry_wall_ms INTEGER NOT NULL, \
                enabled BOOLEAN NOT NULL, lane_priority SMALLINT NOT NULL DEFAULT 0, \
                fallback_reserve_ms INTEGER NOT NULL DEFAULT 30000\
             ); \
             CREATE TEMP TABLE llm_providers (\
                id BIGINT PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL, protocol TEXT, \
                runtime_hint TEXT, endpoint TEXT, discovery_service_name TEXT, \
                discovery_endpoint_name TEXT, api_key_ref TEXT, api_key_encrypted BYTEA, \
                enabled BOOLEAN NOT NULL, config JSONB NOT NULL DEFAULT '{}'::jsonb\
             ); \
             CREATE TEMP TABLE llm_capacity_pools (\
                id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, max_concurrency INTEGER, \
                description TEXT, config JSONB NOT NULL DEFAULT '{}'::jsonb, \
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()\
             ); \
             CREATE TEMP TABLE provider_models (\
                id BIGINT PRIMARY KEY, provider_id BIGINT NOT NULL, model_name TEXT NOT NULL, \
                display_name TEXT, base_url TEXT, capabilities TEXT[] NOT NULL DEFAULT '{}', \
                embedding_dim INTEGER, pool_id BIGINT, enabled BOOLEAN NOT NULL, \
                config JSONB NOT NULL DEFAULT '{}'::jsonb\
             ); \
             CREATE TEMP TABLE workflow_assignments (\
                id BIGSERIAL PRIMARY KEY, workflow_key TEXT NOT NULL, scope TEXT NOT NULL, \
                role TEXT NOT NULL, provider_model_id BIGINT NOT NULL, weight INTEGER, \
                fallback_order INTEGER, canary_percent INTEGER, enabled BOOLEAN NOT NULL, \
                inference_overrides JSONB NOT NULL DEFAULT '{}'::jsonb, \
                cb_failure_threshold INTEGER NOT NULL, cb_cooldown_ms INTEGER NOT NULL\
             )",
        )
        .execute(&pool)
        .await?;
        // The reasoner (model 20) is the subject-merge target; Maple (model 21)
        // serves the route before the backfill and shares the GPU2 pool.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "INSERT INTO workflows VALUES \
                ('memory_subject_merge', 'chat', FALSE, 3, 60000, TRUE); \
             INSERT INTO llm_capacity_pools \
                (id, name, max_concurrency, description) VALUES \
                (7, '{MEMORY_GPU2_POOL}', 1, 'shared test pool'); \
             INSERT INTO llm_providers \
                (id, name, kind, protocol, enabled) VALUES \
                (2, '{reasoner_provider}', 'chat', 'openai_compat', TRUE), \
                (3, 'aifarm-maple', 'chat', 'openai_compat', TRUE); \
             INSERT INTO provider_models \
                (id, provider_id, model_name, capabilities, pool_id, enabled, config) VALUES \
                (20, 2, '{reasoner_model}', ARRAY['chat', 'tools'], NULL, TRUE, '{{}}'), \
                (21, 3, 'maple-preview-2bit-mlx', ARRAY['chat', 'tools'], 7, TRUE, \
                 jsonb_build_object('managed_by', 'maple_gpu2_cutover_v1', 'origin', 'fresh')); \
             INSERT INTO workflow_assignments \
                (id, workflow_key, scope, role, provider_model_id, weight, fallback_order, \
                 enabled, cb_failure_threshold, cb_cooldown_ms) VALUES \
                (99, 'memory_subject_merge', 'global', 'primary', 21, 100, NULL, \
                 TRUE, 5, 30000); \
             ALTER TABLE workflow_assignments \
                ADD CONSTRAINT reject_reasoner CHECK (provider_model_id <> 20)",
            reasoner_provider = crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME,
            reasoner_model = crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL,
        )))
        .execute(&pool)
        .await?;

        assert!(backfill_memory_routing_cascades(&pool).await.is_err());
        let surviving_assignment: (i64, i64) = sqlx::query_as(
            "SELECT id, provider_model_id FROM workflow_assignments \
             WHERE workflow_key = 'memory_subject_merge'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(surviving_assignment, (99, 21));
        let guard_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app_settings \
             WHERE key = 'llm.routing.memory_subject_merge_cascade_v1'",
        )
        .fetch_one(&pool)
        .await?;
        let pool_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM llm_capacity_pools WHERE name = $1")
                .bind(MEMORY_GPU2_POOL)
                .fetch_one(&pool)
                .await?;
        let reasoner_pool: Option<i64> =
            sqlx::query_scalar("SELECT pool_id FROM provider_models WHERE id = 20")
                .fetch_one(&pool)
                .await?;
        assert_eq!(guard_count, 0);
        assert_eq!(pool_count, 1);
        assert_eq!(reasoner_pool, None, "the failed backfill rolled back");

        sqlx::query("ALTER TABLE workflow_assignments DROP CONSTRAINT reject_reasoner")
            .execute(&pool)
            .await?;
        assert!(backfill_memory_routing_cascades(&pool).await?);
        let subject_targets: Vec<(String, i64)> = sqlx::query_as(
            "SELECT role, provider_model_id FROM workflow_assignments \
             WHERE workflow_key = 'memory_subject_merge' ORDER BY id",
        )
        .fetch_all(&pool)
        .await?;
        let extraction_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workflow_assignments \
             WHERE workflow_key = 'memory_extraction'",
        )
        .fetch_one(&pool)
        .await?;
        let guards: Vec<String> = sqlx::query_scalar("SELECT key FROM app_settings ORDER BY key")
            .fetch_all(&pool)
            .await?;
        let model_pools: Vec<Option<i64>> =
            sqlx::query_scalar("SELECT pool_id FROM provider_models ORDER BY id")
                .fetch_all(&pool)
                .await?;
        assert_eq!(subject_targets, vec![("primary".to_owned(), 20)]);
        assert_eq!(
            extraction_count, 0,
            "extraction does not wait for the hosted cascade models"
        );
        assert_eq!(guards, vec![MEMORY_SUBJECT_MERGE_CASCADE_KEY.to_owned()]);
        assert_eq!(model_pools, vec![Some(7), Some(7)]);
        let maple_config: Value =
            sqlx::query_scalar("SELECT config FROM provider_models WHERE id = 21")
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            maple_config,
            json!({"managed_by": "maple_gpu2_cutover_v1", "origin": "fresh"})
        );
        Ok(())
    }

    #[tokio::test]
    async fn live_fresh_migrations_then_backfill_route_subject_merge_to_the_gpu2_reasoner()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(dsn) = std::env::var("OPENPLOTVA_TEST_POSTGRES_DSN") else {
            return Ok(());
        };
        let admin = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        let schema = format!("memory_backfill_fresh_{}", std::process::id());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
        )))
        .execute(&admin)
        .await?;

        let search_path = format!("{schema},public");
        let options = dsn
            .parse::<sqlx::postgres::PgConnectOptions>()?
            .options([("search_path", search_path.as_str())]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;

        let result: Result<(), Box<dyn std::error::Error>> = async {
            openplotva_storage::run_migrations_on(&pool).await?;
            let reasoner_model_id: i64 = sqlx::query_scalar(
                "SELECT model.id FROM llm_providers AS provider \
                 JOIN provider_models AS model ON model.provider_id = provider.id \
                 WHERE provider.name = $1 AND model.model_name = $2",
            )
            .bind(crate::agent_runtime::LOCAL_REASONER_PROVIDER_NAME)
            .bind(crate::agent_runtime::DEFAULT_LOCAL_REASONER_MODEL)
            .fetch_one(&pool)
            .await?;
            let gpu2_pool_id: i64 =
                sqlx::query_scalar("SELECT id FROM llm_capacity_pools WHERE name = $1")
                    .bind(MEMORY_GPU2_POOL)
                    .fetch_one(&pool)
                    .await?;
            let maple_before: (i64, Value) = sqlx::query_as(
                "SELECT model.id, model.config FROM llm_providers AS provider \
                 JOIN provider_models AS model ON model.provider_id = provider.id \
                 WHERE provider.name = 'aifarm-maple' \
                   AND model.model_name = 'maple-preview-2bit-mlx'",
            )
            .fetch_one(&pool)
            .await?;

            assert!(backfill_memory_routing_cascades(&pool).await?);
            let subject_targets: Vec<(String, i64)> = sqlx::query_as(
                "SELECT role, provider_model_id FROM workflow_assignments \
                 WHERE workflow_key = 'memory_subject_merge' AND scope = 'global' \
                 ORDER BY id",
            )
            .fetch_all(&pool)
            .await?;
            assert_eq!(
                subject_targets,
                vec![("primary".to_owned(), reasoner_model_id)]
            );
            let reasoner_pool: Option<i64> =
                sqlx::query_scalar("SELECT pool_id FROM provider_models WHERE id = $1")
                    .bind(reasoner_model_id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(reasoner_pool, Some(gpu2_pool_id));
            let maple_config_after: Value =
                sqlx::query_scalar("SELECT config FROM provider_models WHERE id = $1")
                    .bind(maple_before.0)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(maple_config_after, maple_before.1);
            assert!(
                !backfill_memory_routing_cascades(&pool).await?,
                "the guard makes the backfill run once"
            );
            Ok(())
        }
        .await;

        pool.close().await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await?;
        admin.close().await;
        result
    }

    #[test]
    fn vip_scope_overrides_global() {
        let mut snapshot = dialog_snapshot();
        snapshot
            .assignments
            .push(assignment(110, "dialog", "vip", "primary", 30, Some(100)));
        let table = build_routing_table(&snapshot);
        // VIP caller gets the gemini-backed vip primary; non-VIP gets aifarm.
        assert_eq!(
            table.resolve("dialog", true).expect("vip").primary[0].provider,
            3
        );
        assert_eq!(
            table.resolve("dialog", false).expect("global").primary[0].provider,
            1
        );
    }

    #[test]
    fn disabled_workflow_is_not_routed() {
        let mut snapshot = dialog_snapshot();
        snapshot.workflows[0].enabled = false;

        let table = build_routing_table(&snapshot);

        assert!(table.resolve("dialog", false).is_none());
    }

    #[test]
    fn disabled_provider_is_not_eligible_for_route_candidates() {
        let mut snapshot = dialog_snapshot();
        snapshot.providers[0].enabled = false;

        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");

        assert!(
            route
                .primary
                .iter()
                .all(|candidate| candidate.provider != 1)
        );
        assert!(
            route
                .triggers
                .iter()
                .all(|trigger| trigger.engage.provider != 1)
        );
        assert!(
            route
                .fallback_tail
                .iter()
                .all(|candidate| candidate.provider != 1)
        );
    }

    #[test]
    fn disabled_model_is_not_eligible_for_route_candidates() {
        let mut snapshot = dialog_snapshot();
        snapshot.models[0].enabled = false;

        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");

        assert!(route.primary.iter().all(|candidate| candidate.model != 10));
        assert!(
            route
                .triggers
                .iter()
                .all(|trigger| trigger.engage.model != 10)
        );
        assert!(
            route
                .fallback_tail
                .iter()
                .all(|candidate| candidate.model != 10)
        );
    }

    #[test]
    fn workflow_kind_requires_matching_model_capability() {
        let mut snapshot = dialog_snapshot();
        snapshot.models[0].capabilities = vec!["embedding".to_owned()];

        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");

        assert!(route.primary.iter().all(|candidate| candidate.model != 10));
    }

    #[test]
    fn embedding_workflow_requires_512_dimensions() {
        let mut snapshot = RoutingSnapshot {
            providers: vec![provider(1, "aifarm-embed", "embedding")],
            models: vec![ModelRecord {
                capabilities: vec!["embedding".to_owned()],
                embedding_dim: Some(768),
                ..model(10, 1, "embedder")
            }],
            workflows: vec![WorkflowRecord {
                key: "embedding".to_owned(),
                kind: "embedding".to_owned(),
                full_routing: false,
                retry_max_hops: 1,
                retry_wall_ms: 10_000,
                enabled: true,
                lane_priority: 0,
                fallback_reserve_ms: 30_000,
            }],
            assignments: vec![assignment(100, "embedding", "global", "primary", 10, None)],
            triggers: vec![],
            pools: vec![],
        };

        let table = build_routing_table(&snapshot);
        let route = table.resolve("embedding", false).expect("embedding route");
        assert!(route.primary.is_empty());

        snapshot.models[0].embedding_dim = Some(512);
        let table = build_routing_table(&snapshot);
        let route = table.resolve("embedding", false).expect("embedding route");
        assert_eq!(route.primary.len(), 1);
    }

    #[test]
    fn asr_workflow_routes_to_asr_capability_model() {
        let snapshot = RoutingSnapshot {
            providers: vec![ProviderRecord {
                api_key_ref: None,
                protocol: Some(PROTOCOL_DISCOVERY_ASR.to_owned()),
                discovery_service_name: Some(
                    crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME.to_owned(),
                ),
                discovery_endpoint_name: Some(
                    crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME.to_owned(),
                ),
                config: json!({
                    "service_name": crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME,
                    "endpoint_name": crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME,
                }),
                ..provider(1, ASR_PROVIDER, "asr")
            }],
            models: vec![ModelRecord {
                capabilities: vec!["asr".to_owned()],
                config: json!({
                    "service_name": crate::asr::DEFAULT_ASR_DISCOVERY_SERVICE_NAME,
                    "endpoint_name": crate::asr::DEFAULT_ASR_DISCOVERY_ENDPOINT_NAME,
                }),
                ..model(10, 1, ASR_MODEL)
            }],
            workflows: vec![WorkflowRecord {
                key: crate::asr::ASR_WORKFLOW_KEY.to_owned(),
                kind: "asr".to_owned(),
                full_routing: false,
                retry_max_hops: 2,
                retry_wall_ms: 120_000,
                enabled: true,
                lane_priority: 0,
                fallback_reserve_ms: 30_000,
            }],
            assignments: vec![assignment(
                100,
                crate::asr::ASR_WORKFLOW_KEY,
                "global",
                "primary",
                10,
                None,
            )],
            triggers: vec![],
            pools: vec![],
        };

        let table = build_routing_table(&snapshot);
        let route = table
            .resolve(crate::asr::ASR_WORKFLOW_KEY, false)
            .expect("ASR route");

        assert_eq!(route.kind, Kind::Asr);
        assert_eq!(route.primary[0].provider, 1);
        assert_eq!(route.primary[0].model, 10);
    }

    #[test]
    fn image_slot_workflows_route_to_distinct_draw_api_models() {
        let snapshot = RoutingSnapshot {
            providers: vec![ProviderRecord {
                api_key_ref: None,
                discovery_service_name: Some(
                    crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME.to_owned(),
                ),
                discovery_endpoint_name: Some(
                    crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME.to_owned(),
                ),
                config: json!({
                    "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
                    "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME,
                }),
                ..provider(1, DRAW_API_PROVIDER, "image")
            }],
            models: vec![
                ModelRecord {
                    capabilities: vec!["image".to_owned()],
                    config: json!({
                        "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
                        "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_ENDPOINT_NAME,
                    }),
                    ..model(10, 1, DRAW_API_MODEL)
                },
                ModelRecord {
                    capabilities: vec!["image".to_owned()],
                    config: json!({
                        "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
                        "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_BOOGU_TURBO_ENDPOINT_NAME,
                    }),
                    ..model(20, 1, BOOGU_TURBO_MODEL)
                },
                ModelRecord {
                    capabilities: vec!["image".to_owned()],
                    config: json!({
                        "service_name": crate::image_jobs::AIFARM_DRAW_API_SERVICE_NAME,
                        "endpoint_name": crate::image_jobs::AIFARM_DRAW_API_BOOGU_EDIT_ENDPOINT_NAME,
                    }),
                    ..model(30, 1, BOOGU_EDIT_MODEL)
                },
            ],
            workflows: vec![
                WorkflowRecord {
                    key: crate::image_jobs::IMAGE_GENERATION_FLUX_WORKFLOW_KEY.to_owned(),
                    kind: "image".to_owned(),
                    full_routing: true,
                    retry_max_hops: 3,
                    retry_wall_ms: 60_000,
                    enabled: true,
                    lane_priority: 0,
                    fallback_reserve_ms: 30_000,
                },
                WorkflowRecord {
                    key: crate::image_jobs::IMAGE_GENERATION_BOOGU_TURBO_WORKFLOW_KEY.to_owned(),
                    kind: "image".to_owned(),
                    full_routing: true,
                    retry_max_hops: 3,
                    retry_wall_ms: 60_000,
                    enabled: true,
                    lane_priority: 0,
                    fallback_reserve_ms: 30_000,
                },
                WorkflowRecord {
                    key: crate::image_jobs::IMAGE_EDIT_FLUX_WORKFLOW_KEY.to_owned(),
                    kind: "image".to_owned(),
                    full_routing: true,
                    retry_max_hops: 3,
                    retry_wall_ms: 60_000,
                    enabled: true,
                    lane_priority: 0,
                    fallback_reserve_ms: 30_000,
                },
                WorkflowRecord {
                    key: crate::image_jobs::IMAGE_EDIT_BOOGU_TURBO_WORKFLOW_KEY.to_owned(),
                    kind: "image".to_owned(),
                    full_routing: true,
                    retry_max_hops: 3,
                    retry_wall_ms: 60_000,
                    enabled: true,
                    lane_priority: 0,
                    fallback_reserve_ms: 30_000,
                },
            ],
            assignments: vec![
                assignment(
                    100,
                    crate::image_jobs::IMAGE_GENERATION_FLUX_WORKFLOW_KEY,
                    "global",
                    "primary",
                    10,
                    Some(100),
                ),
                assignment(
                    101,
                    crate::image_jobs::IMAGE_GENERATION_BOOGU_TURBO_WORKFLOW_KEY,
                    "global",
                    "primary",
                    20,
                    Some(100),
                ),
                assignment(
                    102,
                    crate::image_jobs::IMAGE_EDIT_FLUX_WORKFLOW_KEY,
                    "global",
                    "primary",
                    10,
                    Some(100),
                ),
                assignment(
                    103,
                    crate::image_jobs::IMAGE_EDIT_BOOGU_TURBO_WORKFLOW_KEY,
                    "global",
                    "primary",
                    30,
                    Some(100),
                ),
            ],
            triggers: vec![],
            pools: vec![],
        };

        let table = build_routing_table(&snapshot);

        assert_eq!(
            table
                .resolve(crate::image_jobs::IMAGE_GENERATION_FLUX_WORKFLOW_KEY, false)
                .expect("flux draw")
                .primary[0]
                .model,
            10
        );
        assert_eq!(
            table
                .resolve(
                    crate::image_jobs::IMAGE_GENERATION_BOOGU_TURBO_WORKFLOW_KEY,
                    false
                )
                .expect("boogu draw")
                .primary[0]
                .model,
            20
        );
        assert_eq!(
            table
                .resolve(
                    crate::image_jobs::IMAGE_EDIT_BOOGU_TURBO_WORKFLOW_KEY,
                    false
                )
                .expect("boogu edit")
                .primary[0]
                .model,
            30
        );
    }

    #[test]
    fn parses_provider_capacity_trigger_params() {
        let mut snapshot = dialog_snapshot();
        snapshot.triggers[0].trigger_type = "provider_capacity".to_owned();
        snapshot.triggers[0].queue_name = None;
        snapshot.triggers[0].high_watermark = None;
        snapshot.triggers[0].low_watermark = None;
        snapshot.triggers[0].params = json!({
            "provider_id": 1,
            "model_id": 10,
            "cooldown_ms": 45_000,
        });

        let table = build_routing_table(&snapshot);
        let route = table.resolve("dialog", false).expect("dialog route");

        match &route.triggers[0].condition {
            TriggerCondition::ProviderCapacity {
                provider,
                model,
                cooldown,
            } => {
                assert_eq!((*provider, *model), (1, 10));
                assert_eq!(*cooldown, Duration::from_millis(45_000));
            }
            other => panic!("unexpected trigger condition: {other:?}"),
        }
    }
}
