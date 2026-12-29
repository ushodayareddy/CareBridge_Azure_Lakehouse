-- Read-only MySQL evidence queries for the post-CDC Silver reporting database.
USE CareBridge_Analytics_DB;

-- 1. Actual imported row counts
SELECT 'clinics' AS dataset, COUNT(*) AS records FROM silver_clinics
UNION ALL SELECT 'patients', COUNT(*) FROM silver_patients
UNION ALL SELECT 'appointments', COUNT(*) FROM silver_appointments
UNION ALL SELECT 'visits', COUNT(*) FROM silver_visits
UNION ALL SELECT 'billing', COUNT(*) FROM silver_billing
UNION ALL SELECT 'payments', COUNT(*) FROM silver_payments
UNION ALL SELECT 'patient_history', COUNT(*) FROM silver_patient_history
UNION ALL SELECT 'billing_reconciliation', COUNT(*) FROM silver_billing_reconciliation;

-- 2. Actual table schemas and column types
SELECT table_name, GROUP_CONCAT(CONCAT(column_name, ' ', column_type)
       ORDER BY ordinal_position SEPARATOR ', ') AS columns_and_types
FROM information_schema.columns
WHERE table_schema = 'CareBridge_Analytics_DB'
  AND table_name IN ('silver_clinics','silver_patients','silver_appointments','silver_visits',
      'silver_billing','silver_payments','silver_patient_history','silver_billing_reconciliation')
GROUP BY table_name ORDER BY table_name;

-- 3. Null and duplicate business keys; history uses patient plus effective start
SELECT 'clinics' AS dataset, COUNT(*) - COUNT(clinic_id) AS null_keys,
       COUNT(clinic_id) - COUNT(DISTINCT clinic_id) AS duplicate_keys FROM silver_clinics
UNION ALL SELECT 'patients', COUNT(*) - COUNT(patient_id), COUNT(patient_id) - COUNT(DISTINCT patient_id) FROM silver_patients
UNION ALL SELECT 'appointments', COUNT(*) - COUNT(appointment_id), COUNT(appointment_id) - COUNT(DISTINCT appointment_id) FROM silver_appointments
UNION ALL SELECT 'visits', COUNT(*) - COUNT(visit_id), COUNT(visit_id) - COUNT(DISTINCT visit_id) FROM silver_visits
UNION ALL SELECT 'billing', COUNT(*) - COUNT(bill_id), COUNT(bill_id) - COUNT(DISTINCT bill_id) FROM silver_billing
UNION ALL SELECT 'payments', COUNT(*) - COUNT(payment_id), COUNT(payment_id) - COUNT(DISTINCT payment_id) FROM silver_payments
UNION ALL SELECT 'patient_history', COUNT(*) - COUNT(patient_id), COUNT(*) - COUNT(DISTINCT patient_id, effective_from) FROM silver_patient_history
UNION ALL SELECT 'billing_reconciliation', COUNT(*) - COUNT(bill_id), COUNT(bill_id) - COUNT(DISTINCT bill_id) FROM silver_billing_reconciliation;

-- 4. Broken references and inconsistent visit identities
SELECT 'appointment_patient' AS check_name, COUNT(*) AS failures FROM silver_appointments a
LEFT JOIN silver_patients p ON p.patient_id = a.patient_id WHERE p.patient_id IS NULL
UNION ALL SELECT 'appointment_clinic', COUNT(*) FROM silver_appointments a
LEFT JOIN silver_clinics c ON c.clinic_id = a.clinic_id WHERE c.clinic_id IS NULL
UNION ALL SELECT 'visit_appointment_or_identity', COUNT(*) FROM silver_visits v
LEFT JOIN silver_appointments a ON a.appointment_id = v.appointment_id
WHERE a.appointment_id IS NULL OR a.patient_id <> v.patient_id OR a.clinic_id <> v.clinic_id
UNION ALL SELECT 'bill_visit', COUNT(*) FROM silver_billing b
LEFT JOIN silver_visits v ON v.visit_id = b.visit_id WHERE v.visit_id IS NULL
UNION ALL SELECT 'payment_bill', COUNT(*) FROM silver_payments p
LEFT JOIN silver_billing b ON b.bill_id = p.bill_id WHERE b.bill_id IS NULL;

-- 5. Corrected revenue and successful collections
SELECT b.gross, b.discounts, b.net AS corrected_revenue, p.paid AS successful_payments,
       b.net - p.paid AS net_balance
FROM (SELECT SUM(gross_amount) AS gross, SUM(discount_amount) AS discounts, SUM(net_amount) AS net FROM silver_billing) b
CROSS JOIN (SELECT SUM(payment_amount) AS paid FROM silver_payments WHERE payment_status = 'SUCCESS') p;

-- 6. Payment classification and signed balance
SELECT payment_category, COUNT(*) AS bills, SUM(balance) AS total_balance
FROM silver_billing_reconciliation GROUP BY payment_category ORDER BY payment_category;
SELECT bill_id, net_amount, paid_amount, balance, payment_category
FROM silver_billing_reconciliation WHERE bill_id = 'B000001';

-- 7. Actual historical versions and lookup at an exclusive interval boundary
SELECT patient_id, city, effective_from, effective_to, current_flag, source_sequence
FROM silver_patient_history WHERE patient_id = 'P00001' ORDER BY effective_from;
SELECT patient_id, city, effective_from, effective_to, current_flag
FROM silver_patient_history WHERE patient_id = 'P00001'
  AND effective_from <= '2026-12-28 12:01:00'
  AND (effective_to IS NULL OR '2026-12-28 12:01:00' < effective_to);
