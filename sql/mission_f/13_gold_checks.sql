-- Set @gold_batch before running. Every mismatch count must be zero.
SELECT COUNT(*) AS orphan_daily_clinics FROM gold_daily_appointments d
LEFT JOIN gold_clinic_scorecard c ON c.batch_id=d.batch_id AND c.clinic_id=d.clinic_id
WHERE d.batch_id=@gold_batch AND c.clinic_id IS NULL;
SELECT COUNT(*) AS invalid_bill_equations FROM gold_billing_reconciliation
WHERE batch_id=@gold_batch AND (net_amount < 0 OR paid_amount < 0 OR net_amount-paid_amount <> balance
 OR payment_category <> CASE WHEN paid_amount=net_amount THEN 'FULLY_PAID'
 WHEN paid_amount>net_amount THEN 'OVERPAID' WHEN paid_amount=0 THEN 'UNPAID' ELSE 'PARTIALLY_PAID' END);
SELECT COUNT(*) AS overlapping_history_intervals FROM gold_patient_history a
JOIN gold_patient_history b ON a.batch_id=b.batch_id AND a.patient_id=b.patient_id
 AND a.effective_from < b.effective_from AND (a.effective_to IS NULL OR b.effective_from < a.effective_to)
WHERE a.batch_id=@gold_batch;
SELECT COUNT(*) AS invalid_history_flags FROM gold_patient_history WHERE batch_id=@gold_batch
AND ((current_flag=1 AND effective_to IS NOT NULL) OR (current_flag=0 AND effective_to IS NULL)
 OR (effective_to IS NOT NULL AND effective_to <= effective_from));
SELECT SUM(net_revenue) AS net_revenue, SUM(collections) AS collections, SUM(net_balance) AS net_balance,
 SUM(gross_revenue-total_discount-net_revenue) AS gross_equation_difference,
 SUM(net_revenue-collections-net_balance) AS balance_equation_difference
FROM gold_monthly_revenue WHERE batch_id=@gold_batch;
SELECT payment_category, COUNT(*) AS bills, SUM(net_amount) AS net_amount, SUM(paid_amount) AS paid_amount,
 SUM(balance) AS balance FROM gold_billing_reconciliation WHERE batch_id=@gold_batch GROUP BY payment_category;
