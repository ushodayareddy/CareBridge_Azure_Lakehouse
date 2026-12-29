-- Bill-date revenue at the current source baseline grain, one row per bill ID.
-- Replace the baseline with the confirmed current Gold bill grain after CDC integration.
USE CareBridge_Analytics_DB;
SELECT DATE_FORMAT(b.bill_date, '%Y-%m-01') AS revenue_month, c.clinic_id, c.clinic_name,
       SUM(b.gross_amount) AS gross_revenue, SUM(b.discount_amount) AS total_discounts,
       SUM(b.net_amount) AS net_revenue
FROM baseline_billing b
JOIN baseline_visits v ON v.visit_id = b.visit_id
JOIN baseline_clinics c ON c.clinic_id = v.clinic_id
GROUP BY DATE_FORMAT(b.bill_date, '%Y-%m-01'), c.clinic_id, c.clinic_name
ORDER BY revenue_month, c.clinic_id;
