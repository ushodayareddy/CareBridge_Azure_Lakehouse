import json
import subprocess
import sys
import tempfile
import uuid

from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F
from processing.spark_session import create_spark_session


BATCH = "CAREBRIDGE_BATCH_001"

SOURCE = Path("outputs/post_cdc_silver")

CDC_REPORT = Path("outputs/actual_cdc_validation.json")


def quality_gate():

    print("=" * 75)
    print("CAREBRIDGE GOLD PUBLICATION QUALITY GATE")
    print("=" * 75)

    with tempfile.TemporaryDirectory() as directory:

        report = Path(directory) / "validation.json"

        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "quality.post_cdc_validation",
                "--folder",
                str(SOURCE),
                "--cdc-report",
                str(CDC_REPORT),
                "--report",
                str(report)
            ],
            capture_output=True,
            text=True
        )

        if result.returncode != 0 or not report.exists():

            print(result.stdout)
            print(result.stderr)

            raise RuntimeError(
                "GOLD PUBLICATION BLOCKED: validation failed"
            )

        quality = json.loads(
            report.read_text(encoding="utf-8")
        )

    if quality.get("status") != "PASS":
        raise RuntimeError("GOLD PUBLICATION BLOCKED")

    if quality.get("batch") != BATCH:
        raise RuntimeError("Incorrect quality validation batch")

    expected = {
        "patients", "appointments", "visits",
        "clinics", "billing", "payments",
        "patient_history", "billing_reconciliation"
    }

    datasets = quality.get("datasets", [])

    if (
        len(datasets) != 8
        or {d["dataset"] for d in datasets} != expected
    ):
        raise RuntimeError("Incomplete quality report")

    for dataset in datasets:

        if (
            dataset["status"] != "PASS"
            or dataset.get("issues")
        ):
            raise RuntimeError(
                f"Critical failure: {dataset['dataset']}"
            )

        print(
            f"{dataset['dataset']:<30}"
            f"{dataset['records']:>10}    PASS"
        )

    print("QUALITY GATE: PASS")
    print("GOLD PUBLICATION AUTHORIZED")

    return quality


def read_csv(spark, name):

    return (
        spark.read
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(SOURCE / f"{name}.csv"))
    )


def build_gold(spark, quality):

    appointments = read_csv(spark, "appointments")

    visits = read_csv(spark, "visits")

    clinics = read_csv(spark, "clinics")

    patients = read_csv(spark, "patients")

    history = read_csv(spark, "patient_history")

    bills = read_csv(spark, "billing_reconciliation")

    for field in [
        "gross_amount",
        "discount_amount",
        "net_amount",
        "paid_amount",
        "balance"
    ]:

        bills = bills.withColumn(
            field,
            F.col(field).cast("decimal(18,2)")
        )

    appointments = appointments.withColumn(
        "appointment_date",
        F.to_date("appointment_datetime")
    )

    bills = bills.withColumn(
        "bill_month",
        F.date_format(
            F.to_date("bill_date"),
            "yyyy-MM"
        )
    )

    clinic_lookup = clinics.select(
        "clinic_id",
        "clinic_name",
        F.col("city").alias("clinic_city"),
        "region"
    )

    appointments_enriched = appointments.join(
        F.broadcast(clinic_lookup),
        "clinic_id",
        "inner"
    )

    billing_enriched = bills.join(
        visits.select("visit_id", "clinic_id"),
        "visit_id",
        "inner"
    ).join(
        F.broadcast(clinic_lookup),
        "clinic_id",
        "inner"
    )

    daily = appointments_enriched.groupBy(
        "appointment_date",
        "clinic_id",
        "clinic_name",
        "clinic_city",
        "booking_channel"
    ).agg(
        F.count("*").alias("total_appointments")
    )

    performance = appointments_enriched.groupBy(
        "clinic_id",
        "clinic_name"
    ).agg(

        F.count("*").alias("total_appointments"),

        F.sum(
            F.when(
                F.col("appointment_status") == "COMPLETED",
                1
            ).otherwise(0)
        ).alias("completed"),

        F.sum(
            F.when(
                F.col("appointment_status") == "CANCELLED",
                1
            ).otherwise(0)
        ).alias("cancelled"),

        F.sum(
            F.when(
                F.col("appointment_status") == "NO_SHOW",
                1
            ).otherwise(0)
        ).alias("no_show")
    )

    for name in ["completed", "cancelled", "no_show"]:

        performance = performance.withColumn(
            f"{name}_rate",
            F.round(
                F.col(name) * 100
                / F.col("total_appointments"),
                2
            )
        )

    monthly = billing_enriched.groupBy(
        "bill_month",
        "clinic_id",
        "clinic_name"
    ).agg(
        F.sum("gross_amount").alias("gross_revenue"),
        F.sum("discount_amount").alias("total_discount"),
        F.sum("net_amount").alias("net_revenue"),
        F.sum("paid_amount").alias("collections"),
        F.sum("balance").alias("net_balance")
    )

    payment_summary = billing_enriched.select(
        "bill_id",
        "clinic_id",
        "clinic_name",
        "net_amount",
        "paid_amount",
        "balance",
        "payment_category"
    )

    frequency = (
        patients.select("patient_id")
        .join(
            visits.groupBy("patient_id").agg(
                F.count("*").alias("visit_count")
            ),
            "patient_id",
            "left"
        )
        .fillna({"visit_count": 0})
    )

    visit_summary = visits.groupBy(
        "clinic_id"
    ).agg(
        F.count("*").alias("total_visits")
    )

    revenue_summary = billing_enriched.groupBy(
        "clinic_id"
    ).agg(
        F.sum("net_amount").alias("net_revenue"),
        F.sum("paid_amount").alias("collections"),
        F.sum("balance").alias("net_balance")
    )

    scorecard = (
        clinic_lookup
        .join(
            performance.drop("clinic_name"),
            "clinic_id",
            "left"
        )
        .join(
            visit_summary,
            "clinic_id",
            "left"
        )
        .join(
            revenue_summary,
            "clinic_id",
            "left"
        )
        .fillna(0)
    )

    historical = history.select(
        "patient_id",
        "city",
        F.col("effective_from").cast("timestamp"),
        F.col("effective_to").cast("timestamp"),
        F.col("current_flag").cast("boolean"),
        F.col("source_sequence").cast("long")
    )

    tables = {
        "daily_appointments": daily,
        "appointment_performance": performance,
        "monthly_revenue": monthly,
        "billing_reconciliation": payment_summary,
        "patient_visit_frequency": frequency,
        "clinic_scorecard": scorecard,
        "patient_history": historical
    }

    print("\nGENERATING GOLD ANALYTICS")

    for name, df in tables.items():

        restricted = {
            "full_name",
            "date_of_birth",
            "raw_record",
            "payload"
        }

        if restricted.intersection(df.columns):
            raise RuntimeError(
                f"Sensitive fields detected in {name}"
            )

        df.cache()

    def total(df, column):
        return df.agg(F.sum(column)).first()[0]

    figures = quality["figures"]

    revenue = total(monthly, "net_revenue")
    collections = total(monthly, "collections")
    balance = total(monthly, "net_balance")

    categories = {
        r["payment_category"]: r["count"]
        for r in payment_summary.groupBy(
            "payment_category"
        ).count().collect()
    }

    checks = {

        "Daily appointment reconciliation":
            total(daily, "total_appointments") == 16000,

        "Completed appointments":
            total(performance, "completed") == 12000,

        "Cancelled appointments":
            total(performance, "cancelled") == 1800,

        "No-show appointments":
            total(performance, "no_show") == 1200,

        "Clinic scorecard count":
            scorecard.count() == 20,

        "Visit reconciliation":
            total(scorecard, "total_visits") == 12000,

        "Billing count":
            payment_summary.count() == 10000,

        "Unique bills":
            payment_summary.select(
                "bill_id"
            ).distinct().count() == 10000,

        "Active patient count":
            frequency.count() == figures["active_patients"],

        "Patient history count":
            historical.count() == figures["history_rows"],

        "Corrected revenue":
            revenue == Decimal(figures["corrected_revenue"]),

        "Successful collections":
            collections == Decimal(figures["successful_payments"]),

        "Net balance":
            balance == Decimal(figures["net_balance"]),

        "Financial equation":
            revenue - collections == balance,

        "Payment categories":
            categories == figures["payment_categories"],

        "Scorecard revenue reconciliation":
            total(scorecard, "net_revenue") == revenue,

        "Null appointment dates":
            daily.filter(
                F.col("appointment_date").isNull()
            ).count() == 0,

        "Null billing months":
            monthly.filter(
                F.col("bill_month").isNull()
            ).count() == 0
    }

    print("\n" + "=" * 75)
    print("GOLD RECONCILIATION RESULTS")
    print("=" * 75)

    for name, passed in checks.items():

        print(
            f"{name:<48}"
            f"{'PASS' if passed else 'FAIL'}"
        )

    if not all(checks.values()):
        raise RuntimeError(
            "GOLD PUBLICATION BLOCKED: reconciliation failed"
        )

    print("\nGOLD FINANCIAL SUMMARY")
    print("Net revenue     :", revenue)
    print("Collections     :", collections)
    print("Net balance     :", balance)

    print("\nCLINIC PERFORMANCE PREVIEW")

    scorecard.select(
        "clinic_id",
        "total_appointments",
        "total_visits",
        "net_revenue"
    ).orderBy(
        F.desc("net_revenue")
    ).show(10, truncate=False)

    run_id = uuid.uuid4().hex[:12]

    delta_root = Path("data/gold") / run_id
    export_root = Path("outputs/gold_csv") / run_id

    export_root.mkdir(parents=True, exist_ok=False)

    print("\nGOLD TABLE PUBLICATION")

    counts = {}

    for name, df in tables.items():

        df = df.withColumn(
            "batch_id",
            F.lit(BATCH)
        )

        path = str(delta_root / name)

        df.write.format("delta").mode(
            "errorifexists"
        ).save(path)

        stored = spark.read.format(
            "delta"
        ).load(path)

        count = stored.count()

        if count != df.count():
            raise RuntimeError(
                f"Storage mismatch: {name}"
            )

        stored.toPandas().to_csv(
            export_root / f"{name}.csv",
            index=False
        )

        counts[name] = count

        print(f"{name:<35}{count:>10,} records")

    report = {
        "batch_id": BATCH,
        "run_id": run_id,
        "quality_gate": "PASS",
        "publication_status": "PUBLISHED",
        "delta_path": str(delta_root),
        "csv_path": str(export_root),
        "tables": counts,
        "net_revenue": str(revenue),
        "collections": str(collections),
        "net_balance": str(balance),
        "checks": checks
    }

    report_path = Path("outputs/gold_validation.json")

    temporary = report_path.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    temporary.replace(report_path)

    print("=" * 75)
    print("Gold tables created :", len(tables))
    print("Gold export folder  :", export_root)
    print(f"ALL {len(checks)} GOLD CHECKS PASSED")
    print("GOLD PUBLICATION SUCCESSFUL")
    print("=" * 75)

    for df in tables.values():
        df.unpersist()


if __name__ == "__main__":

    validation = quality_gate()

    spark = create_spark_session()

    try:
        build_gold(spark, validation)
    finally:
        spark.stop()
