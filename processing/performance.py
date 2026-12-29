import json
import statistics
import time

from pathlib import Path
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session


BATCH = "CAREBRIDGE_BATCH_001"


def measure(df):

    start = time.perf_counter()

    result = (
        df.groupBy("clinic_id", "clinic_name")
        .agg(
            F.count("appointment_id").alias("appointments")
        )
        .collect()
    )

    elapsed = time.perf_counter() - start

    result = sorted(
        tuple(row) for row in result
    )

    return elapsed, result


def main(spark):

    print("=" * 75)
    print("CAREBRIDGE SPARK PERFORMANCE OPTIMISATION")
    print("=" * 75)

    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold",
        "-1"
    )

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "false"
    )

    appointments = (
        spark.read.format("delta")
        .load(f"data/silver/appointments/{BATCH}")
        .select("appointment_id", "clinic_id")
        .cache()
    )

    clinics = (
        spark.read.format("delta")
        .load("data/silver/post_cdc/clinics")
        .filter(~F.col("is_deleted"))
        .select("clinic_id", "clinic_name")
        .cache()
    )

    appointment_count = appointments.count()
    clinic_count = clinics.count()

    print("\nSOURCE DATASET SUMMARY")
    print("Appointments :", appointment_count)
    print("Clinics      :", clinic_count)
    print("Spark master :", spark.sparkContext.master)
    print("Caching      : ENABLED")

    normal_join = (
        appointments.hint("merge")
        .join(
            clinics.hint("merge"),
            "clinic_id",
            "inner"
        )
    )

    broadcast_join = appointments.join(
        F.broadcast(clinics),
        "clinic_id",
        "inner"
    )

    normal_plan = (
        normal_join._jdf.queryExecution()
        .executedPlan().toString()
    )

    broadcast_plan = (
        broadcast_join._jdf.queryExecution()
        .executedPlan().toString()
    )

    print("\nNORMAL JOIN EXECUTION PLAN")

    for line in normal_plan.splitlines():

        if "Join" in line or "Exchange" in line:
            print(line)

    print("\nBROADCAST JOIN EXECUTION PLAN")

    for line in broadcast_plan.splitlines():

        if "Join" in line or "Exchange" in line:
            print(line)

    Path("outputs").mkdir(exist_ok=True)

    Path("outputs/normal_join_plan.txt").write_text(
        normal_plan,
        encoding="utf-8"
    )

    Path("outputs/broadcast_join_plan.txt").write_text(
        broadcast_plan,
        encoding="utf-8"
    )

    print("\nWARM-UP EXECUTION")

    measure(normal_join)
    measure(broadcast_join)

    print("Warm-up completed")

    normal_times = []
    broadcast_times = []

    print("\nPERFORMANCE BENCHMARK")

    for i in range(6):

        if i % 2 == 0:

            normal_time, normal_result = measure(
                normal_join
            )

            broadcast_time, broadcast_result = measure(
                broadcast_join
            )

        else:

            broadcast_time, broadcast_result = measure(
                broadcast_join
            )

            normal_time, normal_result = measure(
                normal_join
            )

        if normal_result != broadcast_result:
            raise AssertionError("Join results differ")

        normal_times.append(normal_time)
        broadcast_times.append(broadcast_time)

        print(
            f"Run {i+1} | "
            f"Normal: {normal_time:.4f}s | "
            f"Broadcast: {broadcast_time:.4f}s"
        )

    normal_median = statistics.median(normal_times)

    broadcast_median = statistics.median(
        broadcast_times
    )

    improvement = (
        (normal_median - broadcast_median)
        / normal_median * 100
    )

    print("\n" + "=" * 75)
    print("PERFORMANCE COMPARISON SUMMARY")
    print("=" * 75)

    print(
        "Normal join median    :",
        round(normal_median, 4), "seconds"
    )

    print(
        "Broadcast join median :",
        round(broadcast_median, 4), "seconds"
    )

    print(
        "Runtime reduction     :",
        round(improvement, 2), "%"
    )

    print(
        "Normal joined records :",
        normal_join.count()
    )

    print(
        "Broadcast records     :",
        broadcast_join.count()
    )

    print("\nCLINIC-WISE APPOINTMENTS")

    (
        broadcast_join
        .groupBy("clinic_id", "clinic_name")
        .count()
        .orderBy(F.desc("count"))
        .show(10, truncate=False)
    )

    checks = {

        "Appointment source count":
            appointment_count == 16000,

        "Clinic source count":
            clinic_count == 20,

        "Normal join count preserved":
            normal_join.count() == appointment_count,

        "Broadcast join count preserved":
            broadcast_join.count() == appointment_count,

        "Normal join uses SortMergeJoin":
            "SortMergeJoin" in normal_plan,

        "BroadcastHashJoin detected":
            "BroadcastHashJoin" in broadcast_plan,

        "Broadcast exchange detected":
            "BroadcastExchange" in broadcast_plan,

        "Identical aggregated results":
            normal_result == broadcast_result,

        "Identical joined record contents":
            normal_join.exceptAll(
                broadcast_join
            ).count() == 0
            and broadcast_join.exceptAll(
                normal_join
            ).count() == 0,

        "No unmatched clinic references":
            appointments.join(
                clinics,
                "clinic_id",
                "left_anti"
            ).count() == 0,

        "Caching enabled":
            appointments.is_cached and clinics.is_cached,

        "All benchmark runs completed":
            len(normal_times) == len(broadcast_times) == 6
    }

    print("\n" + "=" * 75)
    print("SPARK OPTIMISATION VALIDATION RESULTS")
    print("=" * 75)

    for name, passed in checks.items():

        print(
            f"{name:<50}"
            f"{'PASS' if passed else 'FAIL'}"
        )

    report = {
        "appointments": appointment_count,
        "clinics": clinic_count,
        "normal_join_seconds": normal_times,
        "broadcast_join_seconds": broadcast_times,
        "normal_median": normal_median,
        "broadcast_median": broadcast_median,
        "runtime_reduction_percentage": improvement,
        "checks": checks
    }

    Path("outputs/performance_report.json").write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    if not all(checks.values()):

        raise AssertionError(
            "Performance validation failed"
        )

    print("=" * 75)
    print(f"ALL {len(checks)} OPTIMISATION CHECKS PASSED")
    print("=" * 75)

    appointments.unpersist()
    clinics.unpersist()


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        main(spark)
    finally:
        spark.stop()
