import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from processing.spark_session import create_spark_session
from processing.cdc_processing import process_cdc


def snapshot(df):

    return {
        row["patient_id"]: (
            row["city"],
            row["source_sequence"],
            row["is_deleted"]
        )
        for row in df.collect()
    }


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE CHANGE DATA CAPTURE VALIDATION")
    print("=" * 65)

    columns = [
        "entity",
        "business_key",
        "operation",
        "source_sequence",
        "event_timestamp",
        "payload"
    ]

    initial_data = [
        ("patients", "P001", "INSERT", 1,
         "2026-12-01 09:00:00",
         '{"city":"Tirupati"}'),

        ("patients", "P002", "INSERT", 1,
         "2026-12-01 09:10:00",
         '{"city":"Chennai"}'),

        ("patients", "P003", "INSERT", 1,
         "2026-12-01 09:20:00",
         '{"city":"Mumbai"}')
    ]

    change_data = [
        ("patients", "P001", "UPDATE", 3,
         "2026-12-03 10:00:00",
         '{"city":"Bangalore"}'),

        ("patients", "P002", "DELETE", 2,
         "2026-12-02 11:00:00",
         '{}'),

        ("patients", "P004", "INSERT", 1,
         "2026-12-02 12:00:00",
         '{"city":"Hyderabad"}')
    ]

    stale_data = [
        ("patients", "P001", "UPDATE", 2,
         "2026-12-02 10:00:00",
         '{"city":"Vijayawada"}')
    ]

    initial_df = spark.createDataFrame(
        initial_data, columns
    )

    change_df = spark.createDataFrame(
        change_data, columns
    )

    stale_df = spark.createDataFrame(
        stale_data, columns
    )

    with tempfile.TemporaryDirectory() as temp_dir:

        path = str(Path(temp_dir) / "cdc_events")

        print("\nSTEP 1 - INITIAL INSERT")

        initial = process_cdc(
            spark, initial_df, path
        )

        initial.orderBy("patient_id").show(
            truncate=False
        )

        initial_state = snapshot(initial)

        print("\nSTEP 2 - INSERT UPDATE DELETE")

        updated = process_cdc(
            spark, change_df, path
        )

        updated.orderBy("patient_id").show(
            truncate=False
        )

        updated_state = snapshot(updated)

        event_count_before = (
            spark.read.format("delta")
            .load(path).count()
        )

        print("\nSTEP 3 - DUPLICATE CDC DELIVERY")

        replay = process_cdc(
            spark, change_df, path
        )

        replay_state = snapshot(replay)

        event_count_after = (
            spark.read.format("delta")
            .load(path).count()
        )

        print("Events before replay :", event_count_before)
        print("Events after replay  :", event_count_after)
        print(
            "Extra events         :",
            event_count_after - event_count_before
        )

        print("\nSTEP 4 - OUT OF ORDER CDC EVENT")

        stale_df.show(truncate=False)

        final = process_cdc(
            spark, stale_df, path
        )

        final_state = snapshot(final)

        print("\nFINAL CURRENT STATE")

        final.orderBy("patient_id").show(
            truncate=False
        )

        print("\nACTIVE PATIENT RECORDS")

        active = final.filter(
            ~F.col("is_deleted")
        )

        active.orderBy("patient_id").show(
            truncate=False
        )

        print("\nCDC EVENT HISTORY")

        history = spark.read.format(
            "delta"
        ).load(path)

        history.select(
            "business_key",
            "operation",
            "source_sequence",
            "city"
        ).orderBy(
            "business_key",
            "source_sequence"
        ).show(truncate=False)

        checks = {

            "Initial insert count":
                len(initial_state) == 3,

            "Initial city verification":
                initial_state["P001"][0] == "Tirupati",

            "Update operation":
                updated_state["P001"][0] == "Bangalore",

            "New patient insertion":
                updated_state["P004"][0] == "Hyderabad",

            "Soft delete operation":
                updated_state["P002"][2] is True,

            "Deleted record city preserved":
                updated_state["P002"][0] == "Chennai",

            "Unchanged patient preserved":
                updated_state["P003"] == initial_state["P003"],

            "Duplicate replay current state":
                replay_state == updated_state,

            "Duplicate replay history count":
                event_count_before == event_count_after == 6,

            "Out-of-order protection":
                final_state == updated_state,

            "Latest source sequence retained":
                final_state["P001"][1] == 3,

            "Active patient count":
                active.count() == 3,

            "Deleted patient count":
                final.filter(F.col("is_deleted")).count() == 1,

            "Unique patient keys":
                final.select(
                    "patient_id"
                ).distinct().count() == final.count() == 4,

            "Late event retained in history":
                history.count() == 7
        }

        print("\n" + "=" * 65)
        print("CDC VALIDATION RESULTS")
        print("=" * 65)

        for name, passed in checks.items():

            print(
                f"{name:<45}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(checks.values()):
            raise AssertionError("CDC validation failed")

        print("=" * 65)
        print(f"ALL {len(checks)} CDC CHECKS PASSED")
        print("=" * 65)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
