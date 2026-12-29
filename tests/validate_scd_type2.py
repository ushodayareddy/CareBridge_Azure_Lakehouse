import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.cdc_processing import process_cdc
from processing.scd_type2 import (
    build_scd_type2,
    historical_lookup,
    save_scd_dimension
)


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE SCD TYPE 2 VALIDATION")
    print("=" * 65)

    columns = [
        "entity",
        "business_key",
        "operation",
        "source_sequence",
        "event_timestamp",
        "payload"
    ]

    records = [
        ("patients", "P001", "INSERT", 1,
         "2026-12-01 09:00:00",
         '{"city":"Tirupati"}'),

        ("patients", "P001", "UPDATE", 3,
         "2026-12-03 09:00:00",
         '{"city":"Bangalore"}'),

        ("patients", "P002", "INSERT", 1,
         "2026-12-01 09:00:00",
         '{"city":"Chennai"}'),

        ("patients", "P002", "DELETE", 2,
         "2026-12-03 10:00:00",
         '{}'),

        ("patients", "P003", "INSERT", 1,
         "2026-12-01 09:00:00",
         '{"city":"Mumbai"}')
    ]

    late_records = [
        ("patients", "P001", "UPDATE", 2,
         "2026-12-02 09:00:00",
         '{"city":"Vijayawada"}')
    ]

    initial_df = spark.createDataFrame(records, columns)

    late_df = spark.createDataFrame(late_records, columns)

    with tempfile.TemporaryDirectory() as temp_dir:

        event_path = str(Path(temp_dir) / "events")

        dimension_path = str(
            Path(temp_dir) / "patient_dimension"
        )

        process_cdc(spark, initial_df, event_path)

        initial_events = spark.read.format(
            "delta"
        ).load(event_path)

        initial_dimension = build_scd_type2(
            initial_events
        )

        print("\nINITIAL DIMENSION HISTORY")

        initial_dimension.orderBy(
            "patient_id", "effective_from"
        ).show(truncate=False)

        initial_count = initial_dimension.count()

        print("\nLATE ARRIVING UPDATE")

        late_df.show(truncate=False)

        process_cdc(spark, late_df, event_path)

        events = spark.read.format(
            "delta"
        ).load(event_path)

        dimension = build_scd_type2(events).cache()

        save_scd_dimension(dimension, dimension_path)

        stored = spark.read.format(
            "delta"
        ).load(dimension_path)

        print("\nSCD TYPE 2 COMPLETE HISTORY")

        stored.orderBy(
            "patient_id", "effective_from"
        ).show(truncate=False)

        current = stored.filter(F.col("current_flag"))

        print("\nCURRENT ACTIVE DIMENSION")

        current.orderBy("patient_id").show(truncate=False)

        print("\nHISTORICAL LOOKUP - DECEMBER 1")

        day1 = historical_lookup(
            stored, "2026-12-01 12:00:00"
        )

        day1.orderBy("patient_id").show(truncate=False)

        print("\nHISTORICAL LOOKUP - DECEMBER 2")

        day2 = historical_lookup(
            stored, "2026-12-02 12:00:00"
        )

        day2.orderBy("patient_id").show(truncate=False)

        print("\nHISTORICAL LOOKUP - DECEMBER 3")

        day3 = historical_lookup(
            stored, "2026-12-03 12:00:00"
        )

        day3.orderBy("patient_id").show(truncate=False)

        def patient_city(df, patient_id):
            rows = df.filter(
                F.col("patient_id") == patient_id
            ).select("city").collect()

            return rows[0]["city"] if len(rows) == 1 else None

        print("\nDUPLICATE CDC REPLAY TEST")

        before = stored.orderBy(
            "patient_id", "effective_from"
        ).collect()

        process_cdc(spark, initial_df, event_path)
        process_cdc(spark, late_df, event_path)

        replay_events = spark.read.format(
            "delta"
        ).load(event_path)

        replay_dimension = build_scd_type2(replay_events)

        after = replay_dimension.orderBy(
            "patient_id", "effective_from"
        ).collect()

        print("History before replay :", len(before))
        print("History after replay  :", len(after))
        print("Extra records         :", len(after) - len(before))
        print("History unchanged     :", before == after)

        duplicate_current = (
            current.groupBy("patient_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        invalid_intervals = stored.filter(
            F.col("effective_to").isNotNull()
            & (
                F.col("effective_to")
                <= F.col("effective_from")
            )
        ).count()

        boundary = historical_lookup(
            stored, "2026-12-02 09:00:00"
        )

        checks = {

            "Initial dimension count":
                initial_count == 4,

            "Final dimension count":
                stored.count() == 5,

            "Current active patients":
                current.count() == 2,

            "One current record per active key":
                duplicate_current == 0,

            "P001 historical versions":
                stored.filter(
                    F.col("patient_id") == "P001"
                ).count() == 3,

            "December 1 historical city":
                patient_city(day1, "P001") == "Tirupati",

            "December 2 historical city":
                patient_city(day2, "P001") == "Vijayawada",

            "December 3 historical city":
                patient_city(day3, "P001") == "Bangalore",

            "Deleted patient excluded":
                day3.filter(
                    F.col("patient_id") == "P002"
                ).count() == 0,

            "Deleted patient history preserved":
                patient_city(day1, "P002") == "Chennai",

            "Current city preserved":
                patient_city(current, "P001") == "Bangalore",

            "No invalid effective date intervals":
                invalid_intervals == 0,

            "Exact boundary lookup":
                patient_city(boundary, "P001") == "Vijayawada",

            "Duplicate replay history unchanged":
                before == after,

            "CDC event count preserved":
                replay_events.count() == 6,

            "Unchanged patient preserved":
                patient_city(current, "P003") == "Mumbai"
        }

        print("\n" + "=" * 65)
        print("SCD TYPE 2 VALIDATION RESULTS")
        print("=" * 65)

        for name, passed in checks.items():

            print(
                f"{name:<47}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(checks.values()):
            raise AssertionError("SCD validation failed")

        print("=" * 65)
        print(f"ALL {len(checks)} SCD TYPE 2 CHECKS PASSED")
        print("=" * 65)

        dimension.unpersist()


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
