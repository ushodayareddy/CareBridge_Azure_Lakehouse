import json

from pathlib import Path

from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.data_cleaning import clean_dataset
from processing.deduplication import deduplicate
from processing.quarantine import (
    prepare_quarantine,
    save_quarantine
)
from processing.referential_integrity import (
    validate_foreign_keys
)
from processing.schemas import SCHEMAS, PRIMARY_KEYS


BATCH_ID = "CAREBRIDGE_BATCH_001"

PROCESSING_ORDER = [
    "patients",
    "clinics",
    "appointments",
    "visits",
    "billing",
    "payments"
]


def read_bronze(spark, dataset, batch_id):

    path = f"data/bronze/{dataset}"

    df = (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_id") == batch_id)
    )

    expected = set(SCHEMAS[dataset].fieldNames())

    actual = {
        c for c in df.columns
        if not c.startswith("_")
    }

    if expected != actual:
        raise ValueError(
            f"Schema mismatch for {dataset}. "
            f"Missing: {expected - actual}. "
            f"Additional: {actual - expected}"
        )

    df = df.withColumn(
        "raw_record",
        F.to_json(
            F.struct(*[
                F.col(c) for c in sorted(actual)
            ])
        )
    )

    return df


def extra_validation(df, dataset):

    required = {

        "patients": [
            "registration_date",
            "updated_at"
        ],

        "clinics": [
            "clinic_name",
            "active_flag"
        ],

        "appointments": [
            "appointment_datetime",
            "appointment_status",
            "updated_at"
        ],

        "visits": [
            "visit_datetime",
            "visit_status"
        ],

        "billing": [
            "bill_date",
            "bill_status",
            "updated_at"
        ],

        "payments": [
            "payment_datetime",
            "payment_status"
        ]
    }

    rules = []

    for c in required.get(dataset, []):

        rules.append(
            F.when(
                F.col(c).isNull(),
                F.lit(f"MISSING_OR_INVALID_{c.upper()}")
            )
        )

    if dataset == "appointments":

        rules.append(
            F.when(
                ~F.col("appointment_status").isin(
                    "COMPLETED",
                    "CANCELLED",
                    "NO_SHOW",
                    "SCHEDULED",
                    "BOOKED"
                ),
                F.lit("INVALID_APPOINTMENT_STATUS")
            )
        )

    if dataset == "payments":

        rules.append(
            F.when(
                ~F.col("payment_status").isin(
                    "SUCCESS",
                    "FAILED",
                    "PENDING"
                ),
                F.lit("INVALID_PAYMENT_STATUS")
            )
        )

    if dataset == "patients":

        rules.append(
            F.when(
                F.col("date_of_birth")
                > F.col("registration_date"),
                F.lit("DOB_AFTER_REGISTRATION")
            )
        )

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            " | ",
            F.when(
                F.length("rejection_reason") > 0,
                F.col("rejection_reason")
            ),
            *rules
        )
    )

    return df.withColumn(
        "is_valid",
        F.length("rejection_reason") == 0
    )


def process_dataset(
    spark, dataset, references, batch_id
):

    print("\n" + "=" * 70)
    print("PROCESSING DATASET:", dataset.upper())
    print("=" * 70)

    raw = read_bronze(
        spark, dataset, batch_id
    )

    source_count = raw.count()

    if source_count == 0:
        raise ValueError(f"Empty Bronze batch: {dataset}")

    cleaned = clean_dataset(raw, dataset)

    cleaned = extra_validation(
        cleaned, dataset
    )

    checked = validate_foreign_keys(
        cleaned,
        dataset,
        references
    ).cache()

    valid = checked.filter(F.col("is_valid"))

    rejected = checked.filter(~F.col("is_valid"))

    accepted, duplicates = deduplicate(
        valid, dataset
    )

    accepted = accepted.cache()

    accepted_count = accepted.count()
    rejected_count = rejected.count()
    duplicate_count = duplicates.count()

    difference = (
        source_count
        - accepted_count
        - rejected_count
        - duplicate_count
    )

    if difference != 0:
        raise ValueError(
            f"Reconciliation failed for {dataset}"
        )

    if rejected_count > 0:

        quarantine = prepare_quarantine(
            rejected,
            dataset,
            batch_id,
            f"{dataset}.csv"
        )

        save_quarantine(
            spark,
            quarantine,
            f"data/quarantine/{dataset}"
        )

        print("\nREJECTION REASONS")

        rejected.groupBy(
            "rejection_reason"
        ).count().show(truncate=False)

    duplicate_path = (
        f"data/quarantine/duplicates/"
        f"{dataset}/{batch_id}"
    )

    (
        duplicates.write
        .format("delta")
        .mode("overwrite")
        .save(duplicate_path)
    )

    silver = accepted.drop(
        "is_valid",
        "rejection_reason",
        "raw_record"
    )

    path = f"data/silver/{dataset}/{batch_id}"

    (
        silver.write
        .format("delta")
        .mode("overwrite")
        .save(path)
    )

    stored = spark.read.format("delta").load(path)

    stored_count = stored.count()

    unique_count = stored.select(
        PRIMARY_KEYS[dataset]
    ).distinct().count()

    if stored_count != accepted_count:
        raise ValueError("Silver storage count mismatch")

    if unique_count != stored_count:
        raise ValueError("Duplicate Silver business keys")

    references[dataset] = stored

    print("Bronze records       :", source_count)
    print("Silver records       :", stored_count)
    print("Rejected records     :", rejected_count)
    print("Duplicate records    :", duplicate_count)
    print("Count difference     :", difference)
    print("Unique business keys :", unique_count)
    print("Reconciliation       : PASS")
    print("Silver Delta storage : SUCCESS")

    checked.unpersist()
    accepted.unpersist()

    return {
        "dataset": dataset,
        "bronze": source_count,
        "silver": stored_count,
        "rejected": rejected_count,
        "duplicates": duplicate_count,
        "difference": difference,
        "batch_id": batch_id
    }


def run_silver(spark, batch_id=BATCH_ID):

    print("=" * 80)
    print("CAREBRIDGE BRONZE TO SILVER TRANSFORMATION")
    print("=" * 80)

    references = {}
    results = []

    for dataset in PROCESSING_ORDER:

        result = process_dataset(
            spark,
            dataset,
            references,
            batch_id
        )

        results.append(result)

    print("\n" + "=" * 80)
    print("SILVER LAYER FINAL SUMMARY")
    print("=" * 80)

    print(
        f"{'Dataset':<16}"
        f"{'Bronze':>10}"
        f"{'Silver':>10}"
        f"{'Rejected':>12}"
        f"{'Duplicates':>14}"
        f"{'Difference':>14}"
    )

    for r in results:

        print(
            f"{r['dataset']:<16}"
            f"{r['bronze']:>10}"
            f"{r['silver']:>10}"
            f"{r['rejected']:>12}"
            f"{r['duplicates']:>14}"
            f"{r['difference']:>14}"
        )

    total_bronze = sum(r["bronze"] for r in results)
    total_silver = sum(r["silver"] for r in results)
    total_rejected = sum(r["rejected"] for r in results)
    total_duplicates = sum(r["duplicates"] for r in results)

    difference = (
        total_bronze
        - total_silver
        - total_rejected
        - total_duplicates
    )

    print("=" * 80)
    print("Total Bronze records :", total_bronze)
    print("Total Silver records :", total_silver)
    print("Total rejected       :", total_rejected)
    print("Total duplicates     :", total_duplicates)
    print("Total difference     :", difference)
    print("CDC handled separately: YES")
    print("Reconciliation       : PASS")

    output = Path("outputs/silver_validation.json")

    output.parent.mkdir(parents=True, exist_ok=True)

    output.write_text(
        json.dumps(results, indent=4),
        encoding="utf-8"
    )

    print("Validation report    :", output)
    print("SILVER PROCESSING COMPLETED")
    print("=" * 80)

    return results


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_silver(spark)
    finally:
        spark.stop()
