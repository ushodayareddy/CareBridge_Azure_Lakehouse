-- As-of lookup using half-open UTC intervals [effective_from, effective_to).
-- Set @gold_batch, @patient_id and @as_of_utc before execution.
SELECT patient_id, city, effective_from, effective_to, current_flag, source_sequence
FROM gold_patient_history
WHERE batch_id = @gold_batch AND patient_id = @patient_id
  AND effective_from <= @as_of_utc AND (effective_to IS NULL OR @as_of_utc < effective_to)
ORDER BY effective_from DESC;
