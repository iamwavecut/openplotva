LOCK TABLE provider_models, workflows, workflow_assignments IN SHARE ROW EXCLUSIVE MODE;

UPDATE provider_models
SET enabled = TRUE,
    config = config - 'disabled_by_vip_two_pictures_v1'
WHERE config ? 'disabled_by_vip_two_pictures_v1';

UPDATE workflows
SET enabled = TRUE
WHERE key = 'image_generation_fibo'
  AND EXISTS (
      SELECT 1 FROM workflow_assignments
      WHERE workflow_key = 'image_generation_fibo'
        AND (inference_overrides ->> 'vip_two_pictures_v1_workflow_enabled')::BOOLEAN
  );

UPDATE workflow_assignments
SET enabled = TRUE,
    inference_overrides = inference_overrides
        - 'disabled_by_vip_two_pictures_v1'
        - 'vip_two_pictures_v1_workflow_enabled'
WHERE inference_overrides ? 'disabled_by_vip_two_pictures_v1';

UPDATE workflow_assignments
SET provider_model_id = (inference_overrides ->> 'vip_two_pictures_v1_previous_model_id')::BIGINT,
    inference_overrides = inference_overrides - 'vip_two_pictures_v1_previous_model_id'
WHERE inference_overrides ? 'vip_two_pictures_v1_previous_model_id';
