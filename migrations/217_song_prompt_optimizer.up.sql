-- The song director and editor share a GPU0 model. Other media keep their own chain.
INSERT INTO workflows (key, kind, full_routing, retry_max_hops, lane_priority, fallback_reserve_ms)
VALUES ('song_prompt_optimizer', 'chat', FALSE, 1, 1, 0)
ON CONFLICT (key) DO NOTHING;

INSERT INTO workflow_assignments (workflow_key, scope, role, provider_model_id, weight)
SELECT 'song_prompt_optimizer', 'global', 'primary', model.id, 100
FROM provider_models AS model
JOIN llm_providers AS provider ON provider.id = model.provider_id
WHERE provider.name = 'aifarm-vllm-gpu0'
  AND model.model_name = 'Gemma 4 26B Heretic'
  AND NOT EXISTS (
      SELECT 1 FROM workflow_assignments WHERE workflow_key = 'song_prompt_optimizer'
  )
ORDER BY model.enabled DESC, model.id
LIMIT 1;
