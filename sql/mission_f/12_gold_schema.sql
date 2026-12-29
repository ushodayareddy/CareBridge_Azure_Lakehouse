-- Separate, versioned Gold reporting tables. Existing Silver tables are untouched.
USE CareBridge_Analytics_DB;
CREATE TABLE IF NOT EXISTS gold_loads (
  batch_id VARCHAR(64) PRIMARY KEY,
  source_fingerprint CHAR(64) NOT NULL,
  run_id VARCHAR(32) NOT NULL,
  loaded_at DATETIME(6) NOT NULL,
  row_counts JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_verified_runs (
  run_id VARCHAR(32) PRIMARY KEY, batch_id VARCHAR(64) NOT NULL,
  source_fingerprint CHAR(64) NOT NULL, verified_at DATETIME(6) NOT NULL,
  FOREIGN KEY (batch_id) REFERENCES gold_loads(batch_id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_clinic_scorecard (
  clinic_id VARCHAR(32) NOT NULL, clinic_name VARCHAR(200) NOT NULL,
  clinic_city VARCHAR(100) NOT NULL, region VARCHAR(100) NOT NULL,
  total_appointments BIGINT NOT NULL, completed BIGINT NOT NULL, cancelled BIGINT NOT NULL, no_show BIGINT NOT NULL,
  completed_rate DECIMAL(7,2) NOT NULL, cancelled_rate DECIMAL(7,2) NOT NULL, no_show_rate DECIMAL(7,2) NOT NULL,
  total_visits BIGINT NOT NULL, net_revenue DECIMAL(18,2) NOT NULL,
  collections DECIMAL(18,2) NOT NULL, net_balance DECIMAL(18,2) NOT NULL,
  batch_id VARCHAR(64) NOT NULL, PRIMARY KEY (batch_id, clinic_id),
  CHECK (total_appointments >= 0 AND total_visits >= 0 AND net_revenue - collections = net_balance)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_daily_appointments (
  appointment_date DATE NOT NULL, clinic_id VARCHAR(32) NOT NULL, clinic_name VARCHAR(200) NOT NULL,
  clinic_city VARCHAR(100) NOT NULL, booking_channel VARCHAR(80) NOT NULL,
  total_appointments BIGINT NOT NULL, batch_id VARCHAR(64) NOT NULL,
  PRIMARY KEY (batch_id, appointment_date, clinic_id, booking_channel),
  FOREIGN KEY (batch_id, clinic_id) REFERENCES gold_clinic_scorecard(batch_id, clinic_id),
  CHECK (total_appointments >= 0)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_appointment_performance (
  clinic_id VARCHAR(32) NOT NULL, clinic_name VARCHAR(200) NOT NULL,
  total_appointments BIGINT NOT NULL, completed BIGINT NOT NULL, cancelled BIGINT NOT NULL, no_show BIGINT NOT NULL,
  completed_rate DECIMAL(7,2) NOT NULL, cancelled_rate DECIMAL(7,2) NOT NULL, no_show_rate DECIMAL(7,2) NOT NULL,
  batch_id VARCHAR(64) NOT NULL, PRIMARY KEY (batch_id, clinic_id),
  FOREIGN KEY (batch_id, clinic_id) REFERENCES gold_clinic_scorecard(batch_id, clinic_id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_monthly_revenue (
  bill_month CHAR(7) NOT NULL, clinic_id VARCHAR(32) NOT NULL, clinic_name VARCHAR(200) NOT NULL,
  gross_revenue DECIMAL(18,2) NOT NULL, total_discount DECIMAL(18,2) NOT NULL,
  net_revenue DECIMAL(18,2) NOT NULL, collections DECIMAL(18,2) NOT NULL, net_balance DECIMAL(18,2) NOT NULL,
  batch_id VARCHAR(64) NOT NULL, PRIMARY KEY (batch_id, bill_month, clinic_id),
  FOREIGN KEY (batch_id, clinic_id) REFERENCES gold_clinic_scorecard(batch_id, clinic_id),
  CHECK (gross_revenue - total_discount = net_revenue AND net_revenue - collections = net_balance)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_billing_reconciliation (
  bill_id VARCHAR(32) NOT NULL, clinic_id VARCHAR(32) NOT NULL, clinic_name VARCHAR(200) NOT NULL,
  net_amount DECIMAL(18,2) NOT NULL, paid_amount DECIMAL(18,2) NOT NULL, balance DECIMAL(18,2) NOT NULL,
  payment_category VARCHAR(32) NOT NULL, batch_id VARCHAR(64) NOT NULL,
  PRIMARY KEY (batch_id, bill_id), INDEX (batch_id, clinic_id, payment_category),
  FOREIGN KEY (batch_id, clinic_id) REFERENCES gold_clinic_scorecard(batch_id, clinic_id),
  CHECK (net_amount >= 0 AND paid_amount >= 0 AND net_amount - paid_amount = balance)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_patient_visit_frequency (
  patient_id VARCHAR(32) NOT NULL, visit_count BIGINT NOT NULL, batch_id VARCHAR(64) NOT NULL,
  PRIMARY KEY (batch_id, patient_id), CHECK (visit_count >= 0)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS gold_patient_history (
  patient_id VARCHAR(32) NOT NULL, city VARCHAR(100) NOT NULL, effective_from DATETIME(6) NOT NULL,
  effective_to DATETIME(6) NULL, current_flag BOOLEAN NOT NULL, source_sequence BIGINT NOT NULL,
  batch_id VARCHAR(64) NOT NULL, PRIMARY KEY (batch_id, patient_id, effective_from),
  INDEX (batch_id, patient_id, current_flag),
  CHECK (effective_to IS NULL OR effective_to > effective_from),
  CHECK ((current_flag = 1 AND effective_to IS NULL) OR (current_flag = 0 AND effective_to IS NOT NULL))
) ENGINE=InnoDB;
