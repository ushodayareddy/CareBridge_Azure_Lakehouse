-- Corrected billing values grouped by bill month and clinic. Collections are
-- successful payments attributed to the bill month in the published Gold table.
SELECT bill_month, clinic_id, clinic_name, gross_revenue, total_discount, net_revenue, collections, net_balance
FROM gold_monthly_revenue WHERE batch_id = @gold_batch ORDER BY bill_month, clinic_id;
