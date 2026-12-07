UPDATE provider_models
SET model_name = 'qwen3.8-27b',
    display_name = config #>> '{gpu2_qwen4_v1_previous,display_name}',
    config = (config - 'gpu2_qwen4_v1_previous')
        || CASE WHEN config ? 'context_length'
            THEN jsonb_build_object(
                'context_length', config #> '{gpu2_qwen4_v1_previous,context_length}'
            )
            ELSE '{}'::JSONB
        END
WHERE config ? 'gpu2_qwen4_v1_previous';
