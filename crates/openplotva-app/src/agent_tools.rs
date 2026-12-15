//! Dialog tools scoped to the authenticated requester and current chat.
use openplotva_dialog::{
    DialogToolbox, ToolContext, ToolError, ToolResult, ToolStep, ToolboxFuture, sanitize_tool_text,
    verbatim_draw_caption,
};
use openplotva_memory::{CardInput, ObservationScope, RetrievalScope};
use openplotva_storage::{PostgresHistoryStore, PostgresMemoryStore};
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;

pub struct AgentContextTools {
    pub direct_draw: Arc<dyn crate::dialog_messages::DirectDrawApiEffects>,
    /// Global admins; the direct Draw API is theirs alone.
    pub admin_ids: Arc<[i64]>,
    pub history: PostgresHistoryStore,
    pub memory: PostgresMemoryStore,
    pub vip: Arc<dyn crate::payments::VipStatusChecker + Send + Sync>,
}

fn ok(data: Value) -> ToolResult {
    ToolResult {
        status: "ok".into(),
        data: Some(data),
        ..ToolResult::default()
    }
}

impl DialogToolbox for AgentContextTools {
    fn agent_tool<'a>(&'a self, ctx: ToolContext, step: ToolStep) -> ToolboxFuture<'a> {
        Box::pin(async move {
            let scope = RetrievalScope {
                chat_id: ctx.chat_id,
                thread_id: ctx.thread_id.unwrap_or(0),
                user_id: ctx.user_id,
                chat_type: if ctx.chat_id == ctx.user_id {
                    "private"
                } else {
                    "supergroup"
                }
                .into(),
                ..RetrievalScope::default()
            };
            match step.step.as_str() {
                "draw_api" => {
                    if !self.admin_ids.contains(&ctx.user_id) {
                        return Ok(ToolResult::failed(ToolError::permanent(
                            "draw_api_owner_only",
                            "draw_api works only for the bot owner, and this request came from another user.",
                            "Call draw_image if this user asked for a picture.",
                        )));
                    }
                    let result = self
                        .direct_draw
                        .send_direct_draw_api(crate::dialog_messages::DirectDrawApiRequest {
                            chat_id: ctx.chat_id,
                            message_id: ctx.message_id,
                            user_id: ctx.user_id,
                            user_full_name: ctx.user_full_name,
                            prompt: step.prompt,
                            caption: verbatim_draw_caption(&ctx.message_meta)
                                .unwrap_or_else(|| sanitize_tool_text(&step.caption)),
                            thread_id: ctx.thread_id,
                            is_forum: ctx.thread_id.is_some(),
                        })
                        .await;
                    Ok(if result.sent {
                        ok(json!({"delivered":true}))
                    } else {
                        draw_api_failure(result.error.as_deref().unwrap_or("no reason given"))
                    })
                }

                "get_user_status" => match self
                    .vip
                    .verified_is_vip_at(ctx.user_id, OffsetDateTime::now_utc())
                    .await
                {
                    Ok(vip) => Ok(ok(
                        json!({"user_id":ctx.user_id, "status":"verified", "vip":vip, "entitlements":{"generate_song":vip,"edit_image":vip,"draw_image":true,"make_video":true,"make_movie":true,"video_with_sound":vip},"subject_to_chat_policy_and_rate_limits":true}),
                    )),
                    Err(error) => {
                        tracing::warn!(%error, "VIP status check failed");
                        Ok(ToolResult::failed(ToolError::permanent(
                            "status_unknown",
                            "The bot could not check the subscription now: a service on the bot's side failed. This does not mean that the user has no VIP.",
                            "Do not say that the user has no VIP. Say that the status cannot be checked now. You can still call the generation tools: they check access themselves.",
                        )))
                    }
                },
                "get_messages" | "history_search" => {
                    if step.message_ids.len() > 20 {
                        return Ok(ToolResult::failed(ToolError::retryable(
                            "too_many_ids",
                            format!(
                                "Nothing was read: {} message IDs were given, and one call reads at most 20.",
                                step.message_ids.len()
                            ),
                            "Call the tool again with the 20 most relevant IDs, then read the rest in another call if you still need them.",
                        )));
                    }
                    let messages = self
                        .history
                        .agent_messages(
                            ctx.chat_id,
                            scope.thread_id,
                            &step.message_ids,
                            &step.query,
                            step.author_id,
                        )
                        .await?;
                    let nearby = if step.step == "get_messages" && !messages.is_empty() {
                        let ids = messages
                            .iter()
                            .filter_map(|message| message["message_id"].as_i64())
                            .filter_map(|id| i32::try_from(id).ok())
                            .collect::<Vec<_>>();
                        self.history
                            .agent_message_neighbors(ctx.chat_id, scope.thread_id, &ids)
                            .await?
                    } else {
                        Vec::new()
                    };
                    Ok(ok(
                        json!({"messages": messages, "nearby":nearby, "limit":40}),
                    ))
                }
                "get_job_status" => Ok(ok(
                    json!({"job":self.history.agent_job_status(ctx.chat_id, ctx.user_id, step.job_id).await?}),
                )),
                "memory_search" => {
                    let cards = if step.memory_scope == "self_global" {
                        if ctx.chat_id != ctx.user_id {
                            return Ok(ToolResult::failed(ToolError::retryable(
                                "scope_denied",
                                "Nothing was read: memory from all chats (self_global) opens only in the user's private chat with the bot, and this is a group.",
                                "Call memory_search again without memory_scope to search the memory of this chat. If the user needs the global memory, tell them to ask in a private chat with the bot.",
                            )));
                        }
                        self.memory.agent_own_memory(ctx.user_id).await?
                    } else {
                        self.memory.list_visible_cards(&scope, 100).await?.into_iter().map(|card| json!({"id":card.id,"text":card.fact_text,"scope":card.visibility,"user_id":card.user_id})).collect()
                    };
                    let terms = step.query.to_lowercase();
                    let cards = cards
                        .into_iter()
                        .filter(|card| {
                            terms.is_empty()
                                || terms.split_whitespace().any(|term| {
                                    card["text"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_lowercase()
                                        .contains(term)
                                })
                        })
                        .take(20)
                        .collect::<Vec<_>>();
                    Ok(ok(json!({"cards": cards})))
                }
                "memory_manage" => {
                    let global = step.memory_scope == "self_global";
                    if !matches!(step.memory_scope.as_str(), "self" | "chat" | "self_global")
                        || (global && (ctx.chat_id != ctx.user_id || step.action != "forget"))
                    {
                        return Ok(ToolResult::failed(if global {
                            ToolError::permanent(
                                "scope_denied",
                                "Nothing was changed: self_global can only be forgotten, and only in the user's private chat with the bot.",
                                "Use the scope self or chat for a fact of this chat. To erase the memory from all chats, tell the user to ask for it in a private chat with the bot.",
                            )
                        } else {
                            ToolError::retryable(
                                "scope_denied",
                                format!(
                                    "Nothing was changed: memory_scope {:?} does not exist.",
                                    step.memory_scope
                                ),
                                "Call memory_manage again with memory_scope self for a fact about the user or chat for a fact about this chat.",
                            )
                        }));
                    }
                    let text = step.text.trim();
                    if step.action != "forget" && (text.is_empty() || text.chars().count() > 2000) {
                        return Ok(ToolResult::failed(ToolError::retryable(
                            "invalid_fact",
                            format!(
                                "Nothing was saved: text has {} characters, and a fact takes 1 to 2000.",
                                text.chars().count()
                            ),
                            "Call memory_manage again with the fact written in text as one short sentence.",
                        )));
                    }
                    if step.action == "remember" {
                        let personal = step.memory_scope == "self";
                        let card = CardInput {
                            observation_scope: ObservationScope {
                                chat_id: ctx.chat_id,
                                thread_id: scope.thread_id,
                                user_id: ctx.user_id,
                                chat_type: scope.chat_type,
                                kind: if personal { "user" } else { "chat" }.into(),
                                ..ObservationScope::default()
                            },
                            card_type: "technical_fact".into(),
                            subject: if personal {
                                format!("user:{}", ctx.user_id)
                            } else {
                                format!("chat:{}", ctx.chat_id)
                            },
                            predicate: "fact".into(),
                            object: text.into(),
                            fact_text: text.into(),
                            confidence: 0.9,
                            salience: 0.7,
                            source_message_ids: vec![ctx.message_id],
                            observed_at: OffsetDateTime::now_utc(),
                            valid_from: OffsetDateTime::now_utc(),
                            ..CardInput::default()
                        };
                        let (_, ids) = self.memory.upsert_cards_lexical(&[card]).await?;
                        return Ok(ok(json!({"card_ids":ids})));
                    }
                    if !matches!(step.action.as_str(), "update" | "forget") {
                        return Ok(ToolResult::failed(ToolError::retryable(
                            "invalid_action",
                            format!(
                                "Nothing was changed: action {:?} does not exist.",
                                step.action
                            ),
                            "Call memory_manage again with action remember, update or forget.",
                        )));
                    }
                    let count = self
                        .memory
                        .agent_change_memory(
                            &scope,
                            step.card_id,
                            &step.action,
                            if step.action == "forget" { "" } else { text },
                            &step.memory_scope,
                        )
                        .await?;
                    if count == 0 {
                        return Ok(ToolResult::failed(ToolError::retryable(
                            "not_found_or_denied",
                            format!(
                                "Nothing was changed: this user has no active memory card with card_id {} in the scope {}. The number is wrong, the fact is already erased, or it belongs to another user.",
                                step.card_id, step.memory_scope
                            ),
                            "Find the card with memory_search and call memory_manage again with its id and scope. If the search does not show it, tell the user that there is no such fact in memory or that it is not theirs to change.",
                        )));
                    }
                    Ok(ok(json!({"changed":count})))
                }
                name => Ok(ToolResult::failed(ToolError::permanent(
                    "unknown_tool",
                    format!("The bot has no tool called {name:?}."),
                    "Use one of the tools listed in this request, or answer without a tool.",
                ))),
            }
        })
    }
}

fn draw_api_failure(error: &str) -> ToolResult {
    const CODE: &str = "draw_api_failed";
    match error {
        "rate limited" => ToolResult::failed(ToolError::permanent(
            CODE,
            "The picture was not sent: Telegram limits how often the bot writes to this chat, and the limit is used up for now.",
            "Tell the user this cause and suggest asking again in a minute.",
        )),
        "forbidden" => ToolResult::failed(ToolError::permanent(
            CODE,
            "The picture was not sent: Telegram does not let the bot send pictures to this chat.",
            "Tell the user that a chat admin has to allow the bot to send media.",
        )),
        error => crate::tool_errors::internal_fault(CODE, "The picture was not drawn", &error),
    }
}

/// One text-only continuation for a failed media delivery, with the original context.
pub struct MediaFailureExplainer {
    pub provider: openplotva_llm::ChatProviderHandle,
    pub materializer: crate::dialog_jobs::PostgresDialogInputMaterializer,
    pub history: PostgresHistoryStore,
}
impl MediaFailureExplainer {
    pub async fn explain(
        &self,
        chat_id: i64,
        thread_id: Option<i32>,
        message_id: i32,
        failure: &str,
    ) -> Option<String> {
        use crate::dialog_jobs::DialogInputMaterializer;
        let messages = self
            .history
            .agent_messages(chat_id, thread_id.unwrap_or(0), &[message_id], "", 0)
            .await
            .ok()?;
        let source = messages.first()?;
        let payload = source.get("message")?.to_string();
        let entry =
            openplotva_history::decode_summary_message_entry_payload(payload.as_bytes()).ok()?;
        let params = openplotva_taskman::DialogJobParams {
            chat_id,
            thread_id,
            message_id,
            user_id: source.get("user_id")?.as_i64()?,
            user_full_name: entry
                .from
                .as_ref()
                .map(|user| user.first_name.clone())
                .unwrap_or_default(),
            message_text: entry.text,
            original_text: entry.original_text,
            meta: serde_json::to_value(entry.meta).ok()?,
            max_output_tokens: 512,
        };
        let mut input = self
            .materializer
            .materialize_dialog_input(&params, OffsetDateTime::now_utc())
            .await
            .ok()?;
        input.disable_tools = true;
        input.reference_context.push(format!(
            "The bot supports image and music generation. It accepted this request, but delivery ended with a problem: {failure}. Tools are disabled only for this failure notice. This does not mean the bot lacks the capability."
        ));
        input.reference_context.push(format!(
            "Original request, for context only: {}",
            input.message.text
        ));
        let notice_task = "Briefly report the delivery problem stated above, with the cause it names in plain words. Preserve the distinction between failed and partial delivery. Do not add another cause or claim that the bot cannot generate music or images. Do not perform the original request, write lyrics, provide a text substitute, or restart generation. Write in the language of the original request quoted above, in your usual voice.";
        input.message.text = notice_task.to_owned();
        input.message.normalized = notice_task.to_owned();
        input.message.original_text = notice_task.to_owned();
        struct NoTools;
        impl DialogToolbox for NoTools {}
        let result = crate::dialog_turn::run_captured_session(
            self.provider.as_chat_step()?,
            &NoTools,
            input,
            1,
        )
        .await
        .ok()?;
        result.messages.into_iter().last()
    }
}
