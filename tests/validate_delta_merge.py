import tempfile
from pathlib import Path

from delta.tables import DeltaTable

from processing.spark_session import create_spark_session
from processing.delta_merge import merge_incremental


def snapshot(df):

    return {
        row["appointment_id"]: (
            row["appointment_status"],
            row["source_sequence"]
        )
        for row in df.collect()
    }


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE DELTA MERGE VALIDATION")
    print("=" * 65)

    columns = [
        "appointment_id",
        "appointment_status",
        "source_sequence"
    ]

    initial_data = [
        ("A001", "BOOKED", 1),
        ("A002", "BOOKED", 1),
        ("A003", "COMPLETED", 1)
    ]

    incremental_data = [
        ("A001", "COMPLETED", 2),
        ("A002", "CANCELLED", 2),
        ("A004", "BOOKED", 1)
    ]

    stale_data = [
        ("A001", "BOOKED", 1)
    ]

    initial_df = spark.createDataFrame(
        initial_data, columns
    )

    incremental_df = spark.createDataFrame(
        incremental_data, columns
    )

    stale_df = spark.createDataFrame(
        stale_data, columns
    )

    with tempfile.TemporaryDirectory() as temp_dir:

        path = str(
            Path(temp_dir) / "appointments_delta"
        )

        print("\nSTEP 1 - INITIAL FULL LOAD")

        initial = merge_incremental(
            spark,
            initial_df,
            path,
            "appointment_id"
        )

        initial.orderBy(
            "appointment_id"
        ).show(truncate=False)

        initial_count = initial.count()

        print("\nSTEP 2 - INCREMENTAL MERGE")

        merged = merge_incremental(
            spark,
            incremental_df,
            path,
            "appointment_id"
        )

        merged.orderBy(
            "appointment_id"
        ).show(truncate=False)

        merged_count = merged.count()

        merged_state = snapshot(merged)

        print("\nSTEP 3 - DUPLICATE BATCH REPLAY")

        replay = merge_incremental(
            spark,
            incremental_df,
            path,
            "appointment_id"
        )

        replay_count = replay.count()

        replay_state = snapshot(replay)

        print("Before replay :", merged_count)
        print("After replay  :", replay_count)
        print("Extra records :", replay_count - merged_count)

        print("\nSTEP 4 - OUT-OF-ORDER UPDATE")

        final = merge_incremental(
            spark,
            stale_df,
            path,
            "appointment_id"
        )

        final.orderBy(
            "appointment_id"
        ).show(truncate=False)

        final_count = final.count()

        final_state = snapshot(final)

        print("\nSTEP 5 - DELTA TABLE HISTORY")

        table = DeltaTable.forPath(spark, path)

        history = table.history()

        history.select(
            "version",
            "operation",
            "timestamp"
        ).show(truncate=False)

        operations = [
            row["operation"]
            for row in history.collect()
        ]

        checks = {

            "Initial load count":
                initial_count == 3,

            "Incremental load count":
                merged_count == 4,

            "New record insertion":
                merged_state.get("A004") == ("BOOKED", 1),

            "Existing record update":
                merged_state.get("A001") == ("COMPLETED", 2),

            "Cancellation update":
                merged_state.get("A002") == ("CANCELLED", 2),

            "Unchanged record preservation":
                merged_state.get("A003") == ("COMPLETED", 1),

            "Duplicate replay count":
                replay_count == merged_count,

            "Duplicate replay data integrity":
                replay_state == merged_state,

            "Out-of-order update protection":
                final_state == merged_state,

            "Final record count":
                final_count == 4,

            "Business key uniqueness":
                final.select(
                    "appointment_id"
                ).distinct().count() == final_count,

            "Delta MERGE history":
                "MERGE" in operations
        }

        print("\n" + "=" * 65)
        print("INCREMENTAL PROCESSING SUMMARY")
        print("=" * 65)

        print("Initial records     :", initial_count)
        print("Incremental records :", incremental_df.count())
        print("After merge         :", merged_count)
        print("After replay        :", replay_count)
        print("Final records       :", final_count)

        print("\nDELTA MERGE VALIDATION RESULTS")

        for name, passed in checks.items():

            print(
                f"{name:<45}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        print("=" * 65)

        if not all(checks.values()):
            raise AssertionError("Delta MERGE validation failed")

        print(f"ALL {len(checks)} DELTA MERGE CHECKS PASSED")
        print("=" * 65)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
