import json

from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from processing.spark_session import create_spark_session
from processing.schemas import SCHEMAS, PRIMARY_KEYS
from processing.data_cleaning import clean_dataset
from processing.scd_type2 import build_scd_type2
from processing.billing_correction import reconcile_payments


BATCH = "CAREBRIDGE_BATCH_001"

OUTPUT = "data/silver/post_cdc"


def read_silver(spark, dataset):

    return (
        spark.read.format("delta")
        .load(f"data/silver/{dataset}/{BATCH}")
        .select(*SCHEMAS[dataset].fieldNames())
    )


def save_delta(df, name):

    path = f"{OUTPUT}/{name}"

    (
        df.write.format("delta")
        .mode("overwrite")
        .save(path)
    )


def read_events(spark):

    raw = (
        spark.read.format("delta")
        .load("data/bronze/cdc_changes")
        .filter(F.col("_batch_id") == BATCH)
    )

    events = raw.select(
        "entity",
        "business_key",
        "operation",
        F.col("source_sequence").cast("long"),
        F.col("event_timestamp").cast("timestamp"),
        "payload"
    ).dropDuplicates()

    invalid = events.filter(
        F.col("source_sequence").isNull()
        | F.col("event_timestamp").isNull()
        | F.col("business_key").isNull()
        | F.col("operation").isNull()
        | F.col("entity").isNull()
        | ~F.col("operation").isin(
            "INSERT", "UPDATE", "DELETE"
        )
        | ~F.col("entity").isin(
            "patients", "clinics", "billing"
        )
    )

    if invalid.limit(1).count():
        raise ValueError("Invalid CDC event")

    conflicts = (
        events.groupBy(
            "entity",
            "business_key",
            "source_sequence"
        )
        .count()
        .filter(F.col("count") > 1)
    )

    if conflicts.limit(1).count():
        raise ValueError("Conflicting CDC events")

    print("\nCDC EVENT SUMMARY")
    print("Raw events       :", raw.count())
    print("Unique events    :", events.count())
    print("Duplicate events :", raw.count() - events.count())

    events.groupBy(
        "entity", "operation"
    ).count().orderBy(
        "entity", "operation"
    ).show(truncate=False)

    return events


def apply_entity(spark, baseline, events, dataset):

    key = PRIMARY_KEYS[dataset]

    columns = SCHEMAS[dataset].fieldNames()

    changes = events.filter(
        F.col("entity") == dataset
    )

    non_delete = changes.filter(
        F.col("operation") != "DELETE"
    )

    extracted = non_delete.select(
        *[
            F.get_json_object(
                "payload", f"$.{c}"
            ).alias(c)
            for c in columns
        ],
        "business_key",
        "source_sequence"
    )

    if extracted.filter(
        ~F.col(key).eqNullSafe(F.col("business_key"))
    ).limit(1).count():

        raise ValueError(
            f"CDC business key mismatch: {dataset}"
        )

    cleaned = clean_dataset(
        extracted, dataset
    )

    if cleaned.filter(
        ~F.col("is_valid")
    ).limit(1).count():

        raise ValueError(
            f"Invalid CDC payload: {dataset}"
        )

    updates = cleaned.select(
        *columns,
        "source_sequence"
    )

    base = baseline.withColumn(
        "source_sequence",
        F.lit(0).cast("long")
    )

    combined = base.unionByName(updates)

    window = (
        Window.partitionBy(key)
        .orderBy(F.col("source_sequence").desc())
    )

    latest_data = (
        combined
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    latest_window = (
        Window.partitionBy("business_key")
        .orderBy(F.col("source_sequence").desc())
    )

    latest_events = (
        changes
        .withColumn("_rn", F.row_number().over(latest_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("business_key").alias(key),
            F.col("operation").alias("_latest_operation"),
            F.col("source_sequence").alias("_latest_sequence")
        )
    )

    result = (
        latest_data.join(latest_events, key, "left")
        .withColumn(
            "is_deleted",
            F.coalesce(
                F.col("_latest_operation") == "DELETE",
                F.lit(False)
            )
        )
        .withColumn(
            "source_sequence",
            F.coalesce(
                F.col("_latest_sequence"),
                F.col("source_sequence")
            )
        )
        .drop("_latest_operation", "_latest_sequence")
    )

    return result


def patient_history(patients, events):

    baseline = patients.select(
        F.lit("patients").alias("entity"),
        F.col("patient_id").alias("business_key"),
        F.lit("INSERT").alias("operation"),
        F.lit(0).cast("long").alias("source_sequence"),
        F.col("updated_at").alias("event_timestamp"),
        "city"
    )

    changes = (
        events.filter(F.col("entity") == "patients")
        .select(
            "entity",
            "business_key",
            "operation",
            "source_sequence",
            "event_timestamp",
            F.get_json_object(
                "payload", "$.city"
            ).alias("city")
        )
    )

    combined = baseline.unionByName(changes)

    return build_scd_type2(combined)


def total(df, column):

    return df.agg(
        F.sum(column)
    ).first()[0]


def main(spark):

    print("=" * 75)
    print("CAREBRIDGE ACTUAL CDC AND SCD TYPE 2 INTEGRATION")
    print("=" * 75)

    events = read_events(spark).cache()

    patients = read_silver(spark, "patients")
    clinics = read_silver(spark, "clinics")
    billing = read_silver(spark, "billing")
    payments = read_silver(spark, "payments")

    patient_current = apply_entity(
        spark, patients, events, "patients"
    ).cache()

    clinic_current = apply_entity(
        spark, clinics, events, "clinics"
    ).cache()

    bill_current = apply_entity(
        spark, billing, events, "billing"
    ).cache()

    history = patient_history(
        patients, events
    ).cache()

    active = patient_current.filter(
        ~F.col("is_deleted")
    )

    deleted = patient_current.filter(
        F.col("is_deleted")
    )

    print("\nACTUAL PATIENT CDC RESULTS")

    patient_current.filter(
        F.col("patient_id").isin(
            "P00001", "P05001", "P05002"
        )
    ).select(
        "patient_id",
        "city",
        "source_sequence",
        "is_deleted"
    ).orderBy("patient_id").show(truncate=False)

    print("\nPATIENT SUMMARY")

    print("Original patients :", patients.count())
    print("All patient keys  :", patient_current.count())
    print("Active patients   :", active.count())
    print("Deleted patients  :", deleted.count())

    print("\nACTUAL SCD TYPE 2 HISTORY")

    history.filter(
        F.col("patient_id").isin(
            "P00001", "P05001", "P05002"
        )
    ).orderBy(
        "patient_id", "effective_from"
    ).show(truncate=False)

    print("\nCLINIC CDC RESULTS")

    clinic_current.filter(
        F.col("clinic_id") == "C001"
    ).select(
        "clinic_id",
        "clinic_name",
        "city",
        "region",
        "active_flag",
        "source_sequence"
    ).show(truncate=False)

    print("\nACTUAL BILLING CORRECTION")

    active_bills = bill_current.filter(
        ~F.col("is_deleted")
    )

    reconciliation = reconcile_payments(
        active_bills, payments
    ).cache()

    reconciliation.filter(
        F.col("bill_id") == "B000001"
    ).select(
        "bill_id",
        "gross_amount",
        "discount_amount",
        "net_amount",
        "paid_amount",
        "balance",
        "payment_category"
    ).show(truncate=False)

    original_revenue = total(
        billing, "net_amount"
    )

    corrected_revenue = total(
        active_bills, "net_amount"
    )

    collections = total(
        payments.filter(
            F.col("payment_status") == "SUCCESS"
        ),
        "payment_amount"
    )

    print("\nFINANCIAL RECONCILIATION")

    print("Original net revenue :", original_revenue)
    print("Corrected revenue    :", corrected_revenue)
    print("Revenue reduction    :",
          original_revenue - corrected_revenue)
    print("Successful payments  :", collections)
    print("Net balance          :",
          corrected_revenue - collections)

    print("\nPAYMENT CATEGORY SUMMARY")

    reconciliation.groupBy(
        "payment_category"
    ).agg(
        F.count("*").alias("bill_count"),
        F.sum("balance").alias("total_balance")
    ).show(truncate=False)

    current_history = history.filter(
        F.col("current_flag")
    )

    duplicates = (
        current_history.groupBy("patient_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    history_mismatch = (
        active.select("patient_id", "city")
        .exceptAll(
            current_history.select("patient_id", "city")
        ).count()
    )

    corrected_bill = reconciliation.filter(
        F.col("bill_id") == "B000001"
    ).first()

    checks = {

        "Unique CDC events":
            events.count() == 9,

        "Total patient keys":
            patient_current.count() == 5002,

        "Active patient count":
            active.count() == 5001,

        "Soft deleted patient count":
            deleted.count() == 1,

        "Latest patient city":
            active.filter(
                (F.col("patient_id") == "P00001")
                & (F.col("city") == "Pune")
            ).count() == 1,

        "Deleted patient verified":
            deleted.filter(
                F.col("patient_id") == "P05001"
            ).count() == 1,

        "New patient inserted":
            active.filter(
                F.col("patient_id") == "P05002"
            ).count() == 1,

        "Late historical city retained":
            history.filter(
                (F.col("patient_id") == "P00001")
                & (F.col("city") == "Chennai")
            ).count() == 1,

        "P00001 historical versions":
            history.filter(
                F.col("patient_id") == "P00001"
            ).count() == 4,

        "SCD current record uniqueness":
            duplicates == 0,

        "SCD current count":
            current_history.count() == 5001,

        "SCD city reconciliation":
            history_mismatch == 0,

        "Clinic count":
            clinic_current.count() == 20,

        "Clinic update applied":
            clinic_current.filter(
                (F.col("clinic_id") == "C001")
                & (F.col("source_sequence") == 1007)
            ).count() == 1,

        "Billing count preserved":
            active_bills.count() == 10000,

        "Corrected net revenue":
            corrected_revenue == Decimal("71123382.00"),

        "Revenue reduction":
            original_revenue - corrected_revenue
            == Decimal("150.00"),

        "Successful collections":
            collections == Decimal("63029526.73"),

        "Corrected bill overpayment":
            corrected_bill["balance"] == Decimal("-150.00"),

        "Corrected net balance":
            corrected_revenue - collections
            == Decimal("8093855.27")
    }

    print("\n" + "=" * 75)
    print("ACTUAL CDC VALIDATION RESULTS")
    print("=" * 75)

    for name, passed in checks.items():

        print(
            f"{name:<48}"
            f"{'PASS' if passed else 'FAIL'}"
        )

    if not all(checks.values()):
        raise AssertionError("Actual CDC validation failed")

    print("\nWRITING POST CDC DELTA TABLES")

    outputs = {
        "patients": patient_current,
        "clinics": clinic_current,
        "billing": bill_current,
        "patient_history": history,
        "billing_reconciliation": reconciliation,
        "cdc_events": events
    }

    for name, df in outputs.items():

        save_delta(df, name)

        stored_count = (
            spark.read.format("delta")
            .load(f"{OUTPUT}/{name}")
            .count()
        )

        if stored_count != df.count():
            raise ValueError(
                f"Storage mismatch: {name}"
            )

        print(f"{name:<30} {stored_count:>8} records")

    report = {
        "batch": BATCH,
        "unique_cdc_events": events.count(),
        "active_patients": active.count(),
        "deleted_patients": deleted.count(),
        "history_rows": history.count(),
        "original_revenue": str(original_revenue),
        "corrected_revenue": str(corrected_revenue),
        "successful_payments": str(collections),
        "net_balance": str(corrected_revenue - collections),
        "checks": checks
    }

    Path("outputs/actual_cdc_validation.json").write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("=" * 75)
    print(f"ALL {len(checks)} ACTUAL CDC CHECKS PASSED")
    print("POST CDC DELTA TABLES CREATED SUCCESSFULLY")
    print("=" * 75)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        main(spark)
    finally:
        spark.stop()
