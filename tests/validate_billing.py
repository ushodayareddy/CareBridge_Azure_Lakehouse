import tempfile
from pathlib import Path
from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.billing_correction import (
    apply_billing_changes,
    reconcile_payments,
    read_previous_version
)


def revenue(df):

    return df.agg(
        F.sum("net_amount")
    ).first()[0]


def run_tests(spark):

    print("=" * 65)
    print("CAREBRIDGE BILLING CORRECTION VALIDATION")
    print("=" * 65)

    billing_schema = """
        bill_id STRING,
        gross_amount DECIMAL(18,2),
        discount_amount DECIMAL(18,2),
        net_amount DECIMAL(18,2),
        source_sequence LONG
    """

    original = spark.createDataFrame([
        ("B001", Decimal("5000"), Decimal("0"),
         Decimal("5000"), 1),

        ("B002", Decimal("3000"), Decimal("0"),
         Decimal("3000"), 1),

        ("B003", Decimal("2000"), Decimal("0"),
         Decimal("2000"), 1),

        ("B004", Decimal("1000"), Decimal("0"),
         Decimal("1000"), 1)
    ], billing_schema)

    correction = spark.createDataFrame([
        ("B001", Decimal("5000"), Decimal("500"),
         Decimal("4500"), 2)
    ], billing_schema)

    payments = spark.createDataFrame([
        ("PAY01", "B001", Decimal("5000"), "SUCCESS"),
        ("PAY02", "B002", Decimal("1500"), "SUCCESS"),
        ("PAY03", "B003", Decimal("2000"), "SUCCESS"),
        ("PAY04", "B004", Decimal("1000"), "FAILED")
    ], """
        payment_id STRING,
        bill_id STRING,
        payment_amount DECIMAL(18,2),
        payment_status STRING
    """)

    with tempfile.TemporaryDirectory() as temp_dir:

        path = str(Path(temp_dir) / "billing_delta")

        print("\nSTEP 1 - ORIGINAL BILLING")

        initial = apply_billing_changes(
            spark, original, path
        )

        initial.orderBy("bill_id").show(truncate=False)

        original_revenue = revenue(initial)

        print("Original revenue :", original_revenue)

        print("\nSTEP 2 - LATE BILLING CORRECTION")

        corrected = apply_billing_changes(
            spark, correction, path
        )

        corrected.orderBy("bill_id").show(truncate=False)

        corrected_revenue = revenue(corrected)

        print("Corrected revenue :", corrected_revenue)

        print(
            "Revenue reduction :",
            original_revenue - corrected_revenue
        )

        print("\nSTEP 3 - PAYMENT RECONCILIATION")

        result = reconcile_payments(
            corrected, payments
        )

        result.select(
            "bill_id",
            "net_amount",
            "paid_amount",
            "balance",
            "payment_category"
        ).orderBy("bill_id").show(truncate=False)

        states = {
            row["bill_id"]: row.asDict()
            for row in result.collect()
        }

        print("\nSTEP 4 - DUPLICATE CORRECTION REPLAY")

        replay = apply_billing_changes(
            spark, correction, path
        )

        replay_revenue = revenue(replay)

        print("Before replay :", corrected_revenue)
        print("After replay  :", replay_revenue)
        print("Bill count    :", replay.count())

        print("\nSTEP 5 - DELTA TIME TRAVEL")

        previous = read_previous_version(
            spark, path, 0
        )

        previous.orderBy("bill_id").show(truncate=False)

        previous_revenue = revenue(previous)

        print("Version 0 revenue :", previous_revenue)
        print("Current revenue   :", replay_revenue)

        print("\nDELTA VERSION HISTORY")

        table = DeltaTable.forPath(spark, path)

        table.history().select(
            "version",
            "operation",
            "timestamp"
        ).show(truncate=False)

        checks = {

            "Original revenue":
                original_revenue == Decimal("11000"),

            "Corrected revenue":
                corrected_revenue == Decimal("10500"),

            "Revenue reduction":
                original_revenue - corrected_revenue
                == Decimal("500"),

            "Bill count preserved":
                replay.count() == 4,

            "No duplicate bill IDs":
                replay.select(
                    "bill_id"
                ).distinct().count() == 4,

            "Overpayment detection":
                states["B001"]["payment_category"]
                == "OVERPAID",

            "Excess payment amount":
                states["B001"]["balance"]
                == Decimal("-500"),

            "Partial payment detection":
                states["B002"]["payment_category"]
                == "PARTIALLY_PAID",

            "Full payment detection":
                states["B003"]["payment_category"]
                == "FULLY_PAID",

            "Unpaid bill detection":
                states["B004"]["payment_category"]
                == "UNPAID",

            "Failed payment excluded":
                states["B004"]["paid_amount"]
                == Decimal("0"),

            "Duplicate replay prevention":
                replay_revenue == corrected_revenue,

            "Previous Delta version retrieval":
                previous_revenue == original_revenue,

            "Original bill preserved in history":
                previous.filter(
                    F.col("bill_id") == "B001"
                ).first()["net_amount"] == Decimal("5000"),

            "Corrected bill retained":
                replay.filter(
                    F.col("bill_id") == "B001"
                ).first()["net_amount"] == Decimal("4500")
        }

        print("\n" + "=" * 65)
        print("BILLING AND TIME TRAVEL VALIDATION RESULTS")
        print("=" * 65)

        for name, passed in checks.items():

            print(
                f"{name:<47}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(checks.values()):
            raise AssertionError("Billing validation failed")

        print("=" * 65)
        print(f"ALL {len(checks)} BILLING CHECKS PASSED")
        print("=" * 65)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
