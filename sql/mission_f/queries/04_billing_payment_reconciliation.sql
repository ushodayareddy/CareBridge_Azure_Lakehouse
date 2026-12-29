-- Only SUCCESS payments count as collections. One output row per bill.
USE CareBridge_Analytics_DB;
WITH settled AS (
    SELECT bill_id, SUM(payment_amount) AS paid_amount
    FROM baseline_payments WHERE payment_status = 'SUCCESS' GROUP BY bill_id
)
SELECT b.bill_id, b.net_amount, COALESCE(s.paid_amount, 0.00) AS paid_amount,
       COALESCE(s.paid_amount, 0.00) - b.net_amount AS collection_difference,
       CASE WHEN COALESCE(s.paid_amount, 0.00) = b.net_amount THEN 'FULLY_PAID'
            WHEN COALESCE(s.paid_amount, 0.00) = 0 THEN 'UNPAID'
            WHEN s.paid_amount < b.net_amount THEN 'PARTIALLY_PAID'
            ELSE 'OVERPAID' END AS collection_status
FROM baseline_billing b LEFT JOIN settled s ON s.bill_id = b.bill_id
ORDER BY b.bill_id;
