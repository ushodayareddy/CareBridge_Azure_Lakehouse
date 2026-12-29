-- Synthetic patient identifiers only. Rank by total visits and show clinic distribution.
USE CareBridge_Analytics_DB;
WITH patient_totals AS (
    SELECT patient_id, COUNT(*) AS total_visits FROM baseline_visits GROUP BY patient_id
), ranked AS (
    SELECT patient_id, total_visits, DENSE_RANK() OVER (ORDER BY total_visits DESC) AS frequency_rank
    FROM patient_totals
), clinic_visits AS (
    SELECT patient_id, clinic_id, COUNT(*) AS clinic_visit_count
    FROM baseline_visits GROUP BY patient_id, clinic_id
)
SELECT r.patient_id, r.total_visits, r.frequency_rank, c.clinic_id, c.clinic_name, v.clinic_visit_count
FROM ranked r JOIN clinic_visits v ON v.patient_id = r.patient_id
JOIN baseline_clinics c ON c.clinic_id = v.clinic_id
ORDER BY r.frequency_rank, r.patient_id, c.clinic_id;
