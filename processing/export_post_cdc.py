import json

from pathlib import Path
from decimal import Decimal

import pandas as pd
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.schemas import SCHEMAS


BATCH = "CAREBRIDGE_BATCH_001"
OUTPUT = Path("outputs/post_cdc_silver")


def main(spark):

    OUTPUT.mkdir(parents=True, exist_ok=True)

    expected = {
        "patients": 5001,
        "clinics": 20,
        "appointments": 16000,
        "visits": 12000,
        "billing": 10000,
        "payments": 9500,
        "patient_history": 5006,
        "billing_reconciliation": 10000
    }

    results = []

    print("=" * 70)
    print("CAREBRIDGE POST CDC SILVER EXPORT")
    print("=" * 70)

    for dataset, expected_count in expected.items():

        if dataset in [
            "appointments",
            "visits",
            "payments"
        ]:

            path = f"data/silver/{dataset}/{BATCH}"

        else:

            path = f"data/silver/post_cdc/{dataset}"

        df = spark.read.format("delta").load(path)

        if "is_deleted" in df.columns:
            df = df.filter(~F.col("is_deleted"))

        if dataset in SCHEMAS:

            allowed = [
                c for c in SCHEMAS[dataset].fieldNames()
                if c not in [
                    "full_name",
                    "date_of_birth"
                ]
            ]

            df = df.select(*allowed)

        elif dataset == "patient_history":

            df = df.select(
                "patient_id",
                "city",
                "effective_from",
                "effective_to",
                "current_flag",
                "source_sequence"
            )

        elif dataset == "billing_reconciliation":

            df = df.select(
                "bill_id",
                "visit_id",
                "bill_date",
                "gross_amount",
                "discount_amount",
                "net_amount",
                "paid_amount",
                "balance",
                "payment_category"
            )

        forbidden = {
            "full_name",
            "date_of_birth",
            "raw_record",
            "payload",
            "_raw_event"
        }

        if forbidden.intersection(df.columns):
            raise ValueError(
                f"Restricted columns detected: {dataset}"
            )

        target = OUTPUT / f"{dataset}.csv"

        pdf = df.toPandas()

        pdf.to_csv(
            target,
            index=False,
            encoding="utf-8"
        )

        exported = pd.read_csv(
            target,
            dtype=str,
            keep_default_na=False
        )

        actual_count = len(exported)

        if actual_count != expected_count:
            raise ValueError(
                f"{dataset} count mismatch: {actual_count}"
            )

        if dataset == "billing":

            revenue = sum(
                Decimal(v)
                for v in exported["net_amount"]
            )

            if revenue != Decimal("71123382.00"):
                raise ValueError("Revenue mismatch")

        if dataset == "billing_reconciliation":

            balance = sum(
                Decimal(v)
                for v in exported["balance"]
            )

            if balance != Decimal("8093855.27"):
                raise ValueError("Balance mismatch")

        results.append({
            "dataset": dataset,
            "records": actual_count,
            "status": "PASS"
        })

        print(
            f"{dataset:<30}"
            f"{actual_count:>10,} records   PASS"
        )

    report = {
        "stage": "POST_CDC_SILVER",
        "batch": BATCH,
        "timezone": "UTC",
        "datasets": results,
        "corrected_revenue": str(revenue),
        "net_balance": str(balance),
        "sensitive_patient_fields_excluded": True
    }

    (OUTPUT / "export_summary.json").write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("=" * 70)
    print("Total datasets exported :", len(results))
    print("Corrected net revenue   :", revenue)
    print("Net balance             :", balance)
    print("Privacy validation      : PASS")
    print("POST CDC EXPORT SUCCESSFUL")
    print("=" * 70)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        main(spark)
    finally:
        spark.stop()
