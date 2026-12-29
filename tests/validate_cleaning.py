from processing.spark_session import create_spark_session
from processing.data_cleaning import clean_dataset
from processing.deduplication import deduplicate
from pyspark.sql import functions as F


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE DATA CLEANING VALIDATION")
    print("=" * 65)

    columns = [
        "Appointment ID",
        "patient_id",
        "clinic_id",
        "appointment_datetime",
        "appointment_status",
        "booking_channel",
        "updated_at"
    ]

    records = [
        (" A001 ", "P001", "C01",
         "2026-12-01 10:00:00",
         " completed ", "Online",
         "2026-12-01 11:00:00"),

        ("A002", "P002", "C02",
         "2026-12-01 11:00:00",
         "cancel", "Walk-in",
         "2026-12-01 12:00:00"),

        ("A003", "P003", "C03",
         "2026-12-01 12:00:00",
         "no show", "Online",
         "2026-12-01 13:00:00"),

        ("A001", "P001", "C01",
         "2026-12-01 10:00:00",
         "BOOKED", "Online",
         "2026-12-01 09:00:00"),

        (None, "P004", "C04",
         "2026-12-01 14:00:00",
         "BOOKED", "Online",
         "2026-12-01 14:00:00"),

        ("A005", "P005", "C05",
         "INVALID_DATE",
         "BOOKED", "Phone",
         "2026-12-01 15:00:00"),

        ("A006", "P006", "C06",
         "01-12-2026 16:00:00",
         "Done", "Phone",
         "2026-12-01 17:00:00")
    ]

    raw = spark.createDataFrame(records, columns)

    print("\nRAW INPUT RECORDS")

    raw.show(truncate=False)

    cleaned = clean_dataset(
        raw, "appointments"
    ).cache()

    valid = cleaned.filter(F.col("is_valid"))

    rejected = cleaned.filter(
        ~F.col("is_valid")
    )

    unique, duplicates = deduplicate(
        valid, "appointments"
    )

    unique = unique.cache()

    print("\nCLEANED UNIQUE RECORDS")

    unique.select(
        "appointment_id",
        "patient_id",
        "appointment_status",
        "appointment_datetime"
    ).orderBy("appointment_id").show(
        truncate=False
    )

    print("\nREJECTED RECORDS")

    rejected.select(
        "appointment_id",
        "rejection_reason"
    ).show(truncate=False)

    print("\nDUPLICATE RECORDS")

    duplicates.select(
        "appointment_id",
        "appointment_status",
        "updated_at"
    ).show(truncate=False)

    total = raw.count()
    accepted = unique.count()
    invalid = rejected.count()
    duplicate_count = duplicates.count()

    results = {
        row["appointment_id"]: row["appointment_status"]
        for row in unique.collect()
    }

    checks = {

        "Input record count":
            total == 7,

        "Unique record count":
            accepted == 4,

        "Rejected record count":
            invalid == 2,

        "Duplicate record count":
            duplicate_count == 1,

        "Latest record retained":
            results.get("A001") == "COMPLETED",

        "Cancellation standardisation":
            results.get("A002") == "CANCELLED",

        "No-show standardisation":
            results.get("A003") == "NO_SHOW",

        "Alternative date format":
            results.get("A006") == "COMPLETED",

        "Record reconciliation":
            total == accepted + invalid + duplicate_count
    }

    print("\n" + "=" * 65)
    print("DATA QUALITY SUMMARY")
    print("=" * 65)

    print("Total input records :", total)
    print("Unique valid records:", accepted)
    print("Rejected records    :", invalid)
    print("Duplicate records   :", duplicate_count)

    print("\nVALIDATION RESULTS")

    for name, passed in checks.items():

        print(
            f"{name:<40}"
            f"{'PASS' if passed else 'FAIL'}"
        )

    if not all(checks.values()):
        raise AssertionError("Validation failed")

    print("=" * 65)
    print("ALL 9 CLEANING VALIDATION CHECKS PASSED")
    print("=" * 65)

    unique.unpersist()
    cleaned.unpersist()


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
