-- GPU2 serves Qwen4-35B-A3B in place of Qwen3.8-27B under its own wire model id.
-- The rows are renamed in place, so workflow assignments, the capacity pool and
-- model identity stay attached. Each row records the fields it had before, which
-- the down migration restores.
UPDATE provider_models AS model
SET model_name = 'qwen4-35b-a3b',
    display_name = CASE provider.name
        WHEN 'aifarm-vision-ninfer' THEN 'Qwen4 35B A3B (vision)'
        ELSE 'Qwen4 35B A3B NInfer'
    END,
    config = model.config
        || CASE WHEN model.config ? 'context_length'
            THEN jsonb_build_object('context_length', 49152)
            ELSE '{}'::JSONB
        END
        || jsonb_build_object('gpu2_qwen4_v1_previous', jsonb_build_object(
            'display_name', model.display_name,
            'context_length', model.config -> 'context_length'
        ))
FROM llm_providers AS provider
WHERE provider.id = model.provider_id
  AND provider.name IN ('aifarm-ninfer-gpu2', 'aifarm-vision-ninfer')
  AND model.model_name = 'qwen3.8-27b';
