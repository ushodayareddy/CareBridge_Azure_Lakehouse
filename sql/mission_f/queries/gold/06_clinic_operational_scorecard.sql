-- Published clinic-level appointment, visit and financial metrics.
SELECT clinic_id, clinic_name, clinic_city, region, total_appointments, completed, cancelled, no_show,
       completed_rate, cancelled_rate, no_show_rate, total_visits, net_revenue, collections, net_balance
FROM gold_clinic_scorecard WHERE batch_id = @gold_batch ORDER BY clinic_id;
