-- Rates use all appointments as the denominator, including scheduled appointments.
USE CareBridge_Analytics_DB;
SELECT c.clinic_id, c.clinic_name, COUNT(a.appointment_id) AS total_appointments,
       COALESCE(SUM(a.appointment_status = 'COMPLETED'), 0) AS completed_appointments,
       COALESCE(SUM(a.appointment_status = 'CANCELLED'), 0) AS cancelled_appointments,
       COALESCE(SUM(a.appointment_status = 'NO_SHOW'), 0) AS no_show_appointments,
       ROUND(100.0 * SUM(a.appointment_status = 'COMPLETED') / NULLIF(COUNT(a.appointment_id), 0), 2) AS completion_pct,
       ROUND(100.0 * SUM(a.appointment_status = 'CANCELLED') / NULLIF(COUNT(a.appointment_id), 0), 2) AS cancellation_pct,
       ROUND(100.0 * SUM(a.appointment_status = 'NO_SHOW') / NULLIF(COUNT(a.appointment_id), 0), 2) AS no_show_pct
FROM baseline_clinics c
LEFT JOIN baseline_appointments a ON a.clinic_id = c.clinic_id
GROUP BY c.clinic_id, c.clinic_name
ORDER BY total_appointments DESC, c.clinic_id;
