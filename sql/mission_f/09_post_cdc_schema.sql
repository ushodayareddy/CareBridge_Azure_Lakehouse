-- MySQL 8.0.16+. Post-CDC Silver reporting tables. Baseline tables remain unchanged.
CREATE DATABASE IF NOT EXISTS CareBridge_Analytics_DB CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
USE CareBridge_Analytics_DB;

CREATE TABLE IF NOT EXISTS silver_clinics (
    clinic_id VARCHAR(32) PRIMARY KEY,
    clinic_name VARCHAR(160) NOT NULL,
    city VARCHAR(100) NOT NULL,
    region VARCHAR(100) NOT NULL,
    active_flag TINYINT NOT NULL CHECK (active_flag IN (0, 1))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_patients (
    patient_id VARCHAR(32) PRIMARY KEY,
    city VARCHAR(100),
    registration_date DATE NOT NULL,
    source_system VARCHAR(80) NOT NULL,
    updated_at DATETIME(6) NOT NULL COMMENT 'UTC post-CDC Silver'
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_appointments (
    appointment_id VARCHAR(32) PRIMARY KEY,
    patient_id VARCHAR(32) NOT NULL,
    clinic_id VARCHAR(32) NOT NULL,
    appointment_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    appointment_status VARCHAR(40) NOT NULL,
    booking_channel VARCHAR(40) NOT NULL,
    updated_at DATETIME(6) NOT NULL COMMENT 'UTC',
    FOREIGN KEY (patient_id) REFERENCES silver_patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES silver_clinics(clinic_id),
    INDEX ix_appointment_clinic_date (clinic_id, appointment_datetime),
    INDEX ix_appointment_status (appointment_status)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_visits (
    visit_id VARCHAR(32) PRIMARY KEY,
    appointment_id VARCHAR(32) NOT NULL,
    patient_id VARCHAR(32) NOT NULL,
    clinic_id VARCHAR(32) NOT NULL,
    visit_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    visit_type VARCHAR(60) NOT NULL,
    visit_status VARCHAR(40) NOT NULL,
    FOREIGN KEY (appointment_id) REFERENCES silver_appointments(appointment_id),
    FOREIGN KEY (patient_id) REFERENCES silver_patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES silver_clinics(clinic_id),
    INDEX ix_visit_clinic_date (clinic_id, visit_datetime),
    INDEX ix_visit_patient (patient_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_billing (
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
    FOREIGN KEY (visit_id) REFERENCES silver_visits(visit_id),
    INDEX ix_bill_date (bill_date)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_payments (
    payment_id VARCHAR(32) PRIMARY KEY,
    bill_id VARCHAR(32) NOT NULL,
    payment_datetime DATETIME(6) NOT NULL COMMENT 'UTC',
    payment_amount DECIMAL(18,2) NOT NULL CHECK (payment_amount >= 0),
    payment_status VARCHAR(40) NOT NULL,
    payment_reference VARCHAR(100),
    FOREIGN KEY (bill_id) REFERENCES silver_billing(bill_id),
    INDEX ix_payment_bill_status (bill_id, payment_status)
) ENGINE=InnoDB;

-- Historical versions may belong to deleted patients and therefore do not reference the active-only patient table.
CREATE TABLE IF NOT EXISTS silver_patient_history (
    patient_id VARCHAR(32) NOT NULL, city VARCHAR(100) NOT NULL,
    effective_from DATETIME(6) NOT NULL, effective_to DATETIME(6) NULL,
    current_flag TINYINT NOT NULL, source_sequence BIGINT NOT NULL,
    PRIMARY KEY (patient_id, effective_from),
    INDEX ix_history_current (patient_id, current_flag),
    CHECK (current_flag IN (0,1)),
    CHECK ((current_flag = 1 AND effective_to IS NULL) OR
           (current_flag = 0 AND effective_to IS NOT NULL AND effective_to > effective_from))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_billing_reconciliation (
    bill_id VARCHAR(32) PRIMARY KEY, visit_id VARCHAR(32) NOT NULL, bill_date DATE NOT NULL,
    gross_amount DECIMAL(18,2) NOT NULL, discount_amount DECIMAL(18,2) NOT NULL,
    net_amount DECIMAL(18,2) NOT NULL, paid_amount DECIMAL(18,2) NOT NULL,
    balance DECIMAL(18,2) NOT NULL COMMENT 'Net less successful payments, negative means overpaid',
    payment_category VARCHAR(40) NOT NULL,
    FOREIGN KEY (bill_id) REFERENCES silver_billing(bill_id),
    FOREIGN KEY (visit_id) REFERENCES silver_visits(visit_id),
    CHECK (paid_amount >= 0 AND balance = net_amount - paid_amount),
    CHECK (payment_category IN ('FULLY_PAID','UNPAID','PARTIALLY_PAID','OVERPAID'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS silver_loads (
    batch_id VARCHAR(80) PRIMARY KEY, source_fingerprint CHAR(64) NOT NULL,
    source_label VARCHAR(200) NOT NULL, loaded_at_utc DATETIME(6) NOT NULL,
    row_counts JSON NOT NULL, financial_figures JSON NOT NULL, verification_status VARCHAR(30) NOT NULL
) ENGINE=InnoDB;
