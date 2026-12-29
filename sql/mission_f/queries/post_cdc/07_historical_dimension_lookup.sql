-- Patient SCD2 lookup in UTC. Intervals are half-open [effective_from, effective_to).
-- Set @patient_id and @as_of_utc before running to select a different lookup.
SET @patient_id = COALESCE(@patient_id, 'P00001');
SET @as_of_utc = COALESCE(@as_of_utc, CAST('2026-12-28 12:01:30' AS DATETIME));
SELECT patient_id, city, effective_from, effective_to, current_flag, source_sequence
FROM CareBridge_Analytics_DB.silver_patient_history
WHERE patient_id = @patient_id
  AND effective_from <= @as_of_utc
  AND (effective_to IS NULL OR @as_of_utc < effective_to)
ORDER BY effective_from DESC;
