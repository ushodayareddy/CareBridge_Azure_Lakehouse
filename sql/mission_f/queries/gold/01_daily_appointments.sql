-- Daily clinic and channel counts at the published Gold grain.
SELECT appointment_date, clinic_id, clinic_name, clinic_city, booking_channel, total_appointments
FROM gold_daily_appointments WHERE batch_id = @gold_batch
ORDER BY appointment_date, clinic_id, booking_channel;
