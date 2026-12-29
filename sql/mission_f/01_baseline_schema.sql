-- MySQL 8.0.16+. Source baseline only. No Silver, Gold or SCD history is implied.
CREATE DATABASE IF NOT EXISTS CareBridge_Analytics_DB CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
USE CareBridge_Analytics_DB;

CREATE TABLE IF NOT EXISTS baseline_clinics (
    clinic_id VARCHAR(32) PRIMARY KEY,
    clinic_name VARCHAR(160) NOT NULL,
    city VARCHAR(100) NOT NULL,
    region VARCHAR(100) NOT NULL,
    active_flag TINYINT NOT NULL CHECK (active_flag IN (0, 1))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_patients (
    patient_id VARCHAR(32) PRIMARY KEY,
    city VARCHAR(100),
    registration_date DATE NOT NULL,
    source_system VARCHAR(80) NOT NULL,
    updated_at DATETIME(6) NOT NULL COMMENT 'UTC source baseline'
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_appointments (
    appointment_id VARCHAR(32) PRIMARY KEY,
    patient_id VARCHAR(32) NOT NULL,
    clinic_id VARCHAR(32) NOT NULL,
    appointment_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    appointment_status VARCHAR(40) NOT NULL,
    booking_channel VARCHAR(40) NOT NULL,
    updated_at DATETIME(6) NOT NULL COMMENT 'UTC',
    FOREIGN KEY (patient_id) REFERENCES baseline_patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES baseline_clinics(clinic_id),
    INDEX ix_appointment_clinic_date (clinic_id, appointment_datetime),
    INDEX ix_appointment_status (appointment_status)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_visits (
    visit_id VARCHAR(32) PRIMARY KEY,
    appointment_id VARCHAR(32) NOT NULL,
    patient_id VARCHAR(32) NOT NULL,
    clinic_id VARCHAR(32) NOT NULL,
    visit_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    visit_type VARCHAR(60) NOT NULL,
    visit_status VARCHAR(40) NOT NULL,
    FOREIGN KEY (appointment_id) REFERENCES baseline_appointments(appointment_id),
    FOREIGN KEY (patient_id) REFERENCES baseline_patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES baseline_clinics(clinic_id),
    INDEX ix_visit_clinic_date (clinic_id, visit_datetime),
    INDEX ix_visit_patient (patient_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_billing (
    bill_id VARCHAR(32) PRIMARY KEY,
    visit_id VARCHAR(32) NOT NULL,
    bill_date DATE NOT NULL,
    gross_amount DECIMAL(18,2) NOT NULL CHECK (gross_amount >= 0),
    discount_amount DECIMAL(18,2) NOT NULL,
    net_amount DECIMAL(18,2) NOT NULL,
    bill_status VARCHAR(40) NOT NULL,
    updated_at DATETIME(6) NOT NULL COMMENT 'UTC',
    CHECK (discount_amount >= 0 AND discount_amount <= gross_amount),
    CHECK (net_amount >= 0 AND net_amount = gross_amount - discount_amount),
    FOREIGN KEY (visit_id) REFERENCES baseline_visits(visit_id),
    INDEX ix_bill_date (bill_date)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_payments (
    payment_id VARCHAR(32) PRIMARY KEY,
    bill_id VARCHAR(32) NOT NULL,
    payment_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    payment_amount DECIMAL(18,2) NOT NULL CHECK (payment_amount >= 0),
    payment_status VARCHAR(40) NOT NULL,
    payment_reference VARCHAR(100),
    FOREIGN KEY (bill_id) REFERENCES baseline_billing(bill_id),
    INDEX ix_payment_bill_status (bill_id, payment_status)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_loads (
    batch_id VARCHAR(80) PRIMARY KEY,
    source_fingerprint CHAR(64) NOT NULL,
    source_label VARCHAR(200) NOT NULL,
    loaded_at_utc DATETIME(6) NOT NULL,
    row_counts JSON NOT NULL,
    billing_totals JSON NOT NULL,
    verification_status VARCHAR(30) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS baseline_quality_scorecards (
    batch_id VARCHAR(80) NOT NULL,
    dataset_name VARCHAR(40) NOT NULL,
    total_records BIGINT NOT NULL,
    accepted_records BIGINT NOT NULL,
    rejected_records BIGINT NOT NULL,
    duplicate_records BIGINT NOT NULL,
    late_records BIGINT NULL COMMENT 'NULL when no watermark was supplied',
    validation_status VARCHAR(20) NOT NULL,
    reconciliation_status VARCHAR(30) NOT NULL,
    gold_gate_status VARCHAR(30) NOT NULL,
    PRIMARY KEY (batch_id, dataset_name),
    FOREIGN KEY (batch_id) REFERENCES baseline_loads(batch_id)
) ENGINE=InnoDB;
