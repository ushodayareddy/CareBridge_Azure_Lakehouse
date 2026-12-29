-- Independent MySQL checks for the loaded post-CDC Silver reporting tables.
USE CareBridge_Analytics_DB;
SELECT COUNT(*) AS invalid_intervals FROM silver_patient_history
WHERE (current_flag = 1 AND effective_to IS NOT NULL)
   OR (current_flag = 0 AND (effective_to IS NULL OR effective_to <= effective_from));
WITH versions AS (
    SELECT patient_id, effective_to,
           LEAD(effective_from) OVER (PARTITION BY patient_id ORDER BY effective_from) AS next_from
    FROM silver_patient_history
)
SELECT COUNT(*) AS overlapping_intervals FROM versions
WHERE next_from IS NOT NULL AND (effective_to IS NULL OR effective_to > next_from);
SELECT COUNT(*) AS duplicate_current_keys FROM (
    SELECT patient_id FROM silver_patient_history WHERE current_flag = 1
    GROUP BY patient_id HAVING COUNT(*) > 1
) d;
SELECT COUNT(*) AS missing_or_mismatched_current FROM silver_patients p
LEFT JOIN silver_patient_history h ON h.patient_id = p.patient_id AND h.current_flag = 1
WHERE h.patient_id IS NULL OR h.city <> p.city;
SELECT COUNT(*) AS orphan_current FROM silver_patient_history h
LEFT JOIN silver_patients p ON p.patient_id = h.patient_id
WHERE h.current_flag = 1 AND p.patient_id IS NULL;
SELECT COUNT(*) AS invalid_billing FROM silver_billing
WHERE gross_amount < 0 OR discount_amount < 0 OR net_amount < 0
   OR discount_amount > gross_amount OR net_amount <> gross_amount - discount_amount;
WITH settled AS (
    SELECT bill_id, SUM(payment_amount) AS paid FROM silver_payments
    WHERE payment_status = 'SUCCESS' GROUP BY bill_id
)
SELECT COUNT(*) AS reconciliation_mismatches
FROM silver_billing b
LEFT JOIN settled s ON s.bill_id = b.bill_id
LEFT JOIN silver_billing_reconciliation r ON r.bill_id = b.bill_id
WHERE r.bill_id IS NULL OR r.visit_id <> b.visit_id OR r.bill_date <> b.bill_date
   OR r.gross_amount <> b.gross_amount OR r.discount_amount <> b.discount_amount
   OR r.net_amount <> b.net_amount OR r.paid_amount <> COALESCE(s.paid, 0)
   OR r.balance <> b.net_amount - COALESCE(s.paid, 0)
   OR r.payment_category <> CASE WHEN COALESCE(s.paid, 0) = b.net_amount THEN 'FULLY_PAID'
       WHEN COALESCE(s.paid, 0) = 0 THEN 'UNPAID'
       WHEN s.paid < b.net_amount THEN 'PARTIALLY_PAID' ELSE 'OVERPAID' END;
