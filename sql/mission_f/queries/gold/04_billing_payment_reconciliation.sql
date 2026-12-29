-- Derive classification independently from the published amounts. Negative
-- balance means an overpayment. No failed payment is added here.
SELECT bill_id, clinic_id, clinic_name, net_amount, paid_amount, balance, payment_category,
       CASE WHEN paid_amount = net_amount THEN 'FULLY_PAID'
            WHEN paid_amount > net_amount THEN 'OVERPAID'
            WHEN paid_amount = 0 THEN 'UNPAID' ELSE 'PARTIALLY_PAID' END AS calculated_category
FROM gold_billing_reconciliation WHERE batch_id = @gold_batch ORDER BY bill_id;
