-- Clinic-wide performance. Rates are percentages, not fractions.
SELECT clinic_id, clinic_name, total_appointments, completed, cancelled, no_show,
       completed_rate, cancelled_rate, no_show_rate
FROM gold_appointment_performance WHERE batch_id = @gold_batch ORDER BY clinic_id;
