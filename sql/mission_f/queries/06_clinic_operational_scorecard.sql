-- Aggregate each fact independently to avoid multiplying appointments, visits and bills.
USE CareBridge_Analytics_DB;
WITH appointments AS (
    SELECT clinic_id, COUNT(*) AS appointment_count,
           SUM(appointment_status = 'COMPLETED') AS completed_count
    FROM baseline_appointments GROUP BY clinic_id
), visits AS (
    SELECT clinic_id, COUNT(*) AS visit_count FROM baseline_visits GROUP BY clinic_id
), bills AS (
    SELECT v.clinic_id, COUNT(*) AS bill_count, SUM(b.gross_amount) AS gross_revenue,
           SUM(b.discount_amount) AS discounts, SUM(b.net_amount) AS net_revenue
    FROM baseline_billing b JOIN baseline_visits v ON v.visit_id = b.visit_id GROUP BY v.clinic_id
), payments AS (
    SELECT v.clinic_id, SUM(p.payment_amount) AS collected_amount
    FROM baseline_payments p JOIN baseline_billing b ON b.bill_id = p.bill_id
    JOIN baseline_visits v ON v.visit_id = b.visit_id
    WHERE p.payment_status = 'SUCCESS' GROUP BY v.clinic_id
)
SELECT c.clinic_id, c.clinic_name, c.city, COALESCE(a.appointment_count, 0) AS appointments,
       COALESCE(a.completed_count, 0) AS completed_appointments,
       ROUND(100.0 * a.completed_count / NULLIF(a.appointment_count, 0), 2) AS completion_pct,
       COALESCE(v.visit_count, 0) AS visits, COALESCE(b.bill_count, 0) AS bills,
       COALESCE(b.gross_revenue, 0) AS gross_revenue, COALESCE(b.discounts, 0) AS discounts,
       COALESCE(b.net_revenue, 0) AS net_revenue, COALESCE(p.collected_amount, 0) AS collected_amount
FROM baseline_clinics c LEFT JOIN appointments a ON a.clinic_id = c.clinic_id
LEFT JOIN visits v ON v.clinic_id = c.clinic_id LEFT JOIN bills b ON b.clinic_id = c.clinic_id
LEFT JOIN payments p ON p.clinic_id = c.clinic_id
ORDER BY net_revenue DESC, c.clinic_id;
