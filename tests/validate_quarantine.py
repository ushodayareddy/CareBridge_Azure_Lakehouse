import tempfile
from pathlib import Path

from processing.spark_session import create_spark_session
from processing.data_cleaning import clean_dataset
from processing.quarantine import (
    prepare_quarantine,
    save_quarantine
)

from delta.tables import DeltaTable
from pyspark.sql import functions as F


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE QUARANTINE MANAGEMENT TEST")
    print("=" * 65)

    columns = [
        "appointment_id",
        "patient_id",
        "clinic_id",
        "appointment_datetime",
        "appointment_status",
        "booking_channel",
        "updated_at"
    ]

    records = [

        ("A001", "P001", "C01",
         "2026-12-01 10:00:00",
         "COMPLETED", "Online",
         "2026-12-01 11:00:00"),

        (None, "P002", "C02",
         "2026-12-01 11:00:00",
         "BOOKED", "Online",
         "2026-12-01 12:00:00"),

        ("A003", "P003", "C03",
         "INVALID_DATE",
         "BOOKED", "Phone",
         "2026-12-01 13:00:00"),

        ("A004", "P004", "C04",
         "2026-12-01 14:00:00",
         "CANCELLED", "Online",
         "INVALID_TIMESTAMP"),

        ("A005", "P005", "C05",
         "2026-12-01 15:00:00",
         "COMPLETED", "Online",
         "2026-12-01 16:00:00")
    ]

    raw = spark.createDataFrame(records, columns)

    raw = raw.withColumn(
        "raw_record",
        F.to_json(F.struct(*[F.col(c) for c in columns]))
    )

    cleaned = clean_dataset(
        raw, "appointments"
    ).cache()

    rejected = cleaned.filter(~F.col("is_valid"))

    valid = cleaned.filter(F.col("is_valid"))

    quarantine = prepare_quarantine(
        rejected,
        "appointments",
        "BATCH_001",
        "appointments.csv"
    ).cache()

    print("\nQUARANTINED RECORDS")

    quarantine.select(
        "record_key",
        "rejection_reason",
        "batch_id",
        "resolution_status"
    ).orderBy("record_key").show(truncate=False)

    print("\nQUARANTINE METADATA")

    quarantine.select(
        "dataset_name",
        "source_file",
        "batch_id",
        "quarantined_at"
    ).show(truncate=False)

    with tempfile.TemporaryDirectory() as temp_dir:

        path = str(Path(temp_dir) / "quarantine_delta")

        first = save_quarantine(
            spark, quarantine, path
        )

        first_count = first.count()

        print("\nFIRST EXECUTION")
        print("Quarantine records stored :", first_count)

        replay = prepare_quarantine(
            rejected,
            "appointments",
            "BATCH_001",
            "appointments.csv"
        )

        second = save_quarantine(
            spark, replay, path
        )

        second_count = second.count()

        print("\nDUPLICATE REPLAY EXECUTION")
        print("Records after replay :", second_count)
        print("Extra records added  :", second_count - first_count)

        print("\nDELTA TABLE HISTORY")

        table = DeltaTable.forPath(spark, path)

        table.history().select(
            "version",
            "operation",
            "timestamp"
        ).show(truncate=False)

        reasons = {
            row["record_key"]: row["rejection_reason"]
            for row in second.collect()
        }

        checks = {

            "Total input records":
                raw.count() == 5,

            "Valid records":
                valid.count() == 2,

            "Rejected records":
                rejected.count() == 3,

            "Missing primary key detection":
                reasons.get("MISSING_KEY")
                == "MISSING_PRIMARY_KEY",

            "Invalid appointment date detection":
                reasons.get("A003")
                == "INVALID_APPOINTMENT_DATETIME",

            "Invalid update timestamp detection":
                reasons.get("A004")
                == "INVALID_UPDATED_AT",

            "Delta quarantine storage":
                first_count == 3,

            "Duplicate replay prevention":
                second_count == first_count == 3,

            "Unique quarantine identifiers":
                second.select(
                    "quarantine_id"
                ).distinct().count() == 3,

            "Batch tracking":
                second.filter(
                    F.col("batch_id") == "BATCH_001"
                ).count() == 3,

            "Resolution status tracking":
                second.filter(
                    F.col("resolution_status") == "PENDING"
                ).count() == 3,

            "Source file tracking":
                second.filter(
                    F.col("source_file") == "appointments.csv"
                ).count() == 3,

            "Raw invalid value preservation":
                second.filter(
                    F.col("record_data").contains("INVALID_DATE")
                ).count() == 1,

            "Record reconciliation":
                raw.count() == valid.count() + second_count
        }

        print("\n" + "=" * 65)
        print("QUARANTINE VALIDATION RESULTS")
        print("=" * 65)

        for name, passed in checks.items():

            print(
                f"{name:<45}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        print("=" * 65)

        if not all(checks.values()):
            raise AssertionError("Quarantine validation failed")

        print(f"ALL {len(checks)} QUARANTINE CHECKS PASSED")
        print("=" * 65)

    cleaned.unpersist()
    quarantine.unpersist()


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
