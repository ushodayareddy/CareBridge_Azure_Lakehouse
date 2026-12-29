-- Preliminary source baseline only. Dates are UTC. No Gold or SCD data is implied.
USE CareBridge_Analytics_DB;
CREATE OR REPLACE VIEW report_preliminary_activity AS
SELECT DATE(a.appointment_datetime) AS activity_date, c.clinic_id, c.clinic_name, c.city,
       a.booking_channel, 'APPOINTMENT' AS record_type, COUNT(*) AS appointments,
       SUM(a.appointment_status = 'COMPLETED') AS completed_appointments,
       SUM(a.appointment_status = 'CANCELLED') AS cancelled_appointments,
       SUM(a.appointment_status = 'NO_SHOW') AS no_show_appointments,
       0 AS visits, CAST(0 AS DECIMAL(18,2)) AS gross_revenue, CAST(0 AS DECIMAL(18,2)) AS discounts,
       CAST(0 AS DECIMAL(18,2)) AS net_revenue, CAST(0 AS DECIMAL(18,2)) AS successful_collections,
       CAST(NULL AS CHAR(32)) AS bill_status, 0 AS bill_count
FROM baseline_appointments a JOIN baseline_clinics c ON c.clinic_id = a.clinic_id
GROUP BY DATE(a.appointment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel
UNION ALL
SELECT DATE(v.visit_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel, 'VISIT',
       0, 0, 0, 0, COUNT(*), 0, 0, 0, 0, NULL, 0
FROM baseline_visits v JOIN baseline_appointments a ON a.appointment_id = v.appointment_id
JOIN baseline_clinics c ON c.clinic_id = v.clinic_id
GROUP BY DATE(v.visit_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel
UNION ALL
SELECT b.bill_date, c.clinic_id, c.clinic_name, c.city, a.booking_channel, 'BILL',
       0, 0, 0, 0, 0, SUM(b.gross_amount), SUM(b.discount_amount), SUM(b.net_amount), 0, b.bill_status, COUNT(*)
FROM baseline_billing b JOIN baseline_visits v ON v.visit_id = b.visit_id
JOIN baseline_appointments a ON a.appointment_id = v.appointment_id
JOIN baseline_clinics c ON c.clinic_id = v.clinic_id
GROUP BY b.bill_date, c.clinic_id, c.clinic_name, c.city, a.booking_channel, b.bill_status
UNION ALL
SELECT DATE(p.payment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel, 'PAYMENT',
       0, 0, 0, 0, 0, 0, 0, 0, SUM(p.payment_amount), NULL, 0
FROM baseline_payments p JOIN baseline_billing b ON b.bill_id = p.bill_id
JOIN baseline_visits v ON v.visit_id = b.visit_id JOIN baseline_appointments a ON a.appointment_id = v.appointment_id
JOIN baseline_clinics c ON c.clinic_id = v.clinic_id
WHERE p.payment_status = 'SUCCESS'
GROUP BY DATE(p.payment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel;
