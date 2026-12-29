-- Synthetic active patient IDs, including those with zero visits.
SELECT patient_id, visit_count FROM gold_patient_visit_frequency
WHERE batch_id = @gold_batch ORDER BY visit_count DESC, patient_id;
