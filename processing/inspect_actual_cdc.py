import json
from collections import defaultdict
from decimal import Decimal

from pyspark.sql import functions as F
from processing.spark_session import create_spark_session


BATCH_ID = "CAREBRIDGE_BATCH_001"


def main(spark):

    events = (
        spark.read.format("delta")
        .load("data/bronze/cdc_changes")
        .filter(F.col("_batch_id") == BATCH_ID)
        .orderBy("_source_row_number")
        .collect()
    )

    billing = spark.read.format("delta").load(
        f"data/silver/billing/{BATCH_ID}"
    )

    patients = spark.read.format("delta").load(
        f"data/silver/patients/{BATCH_ID}"
    )

    clinics = spark.read.format("delta").load(
        f"data/silver/clinics/{BATCH_ID}"
    )

    payments = spark.read.format("delta").load(
        f"data/silver/payments/{BATCH_ID}"
    )

    print("=" * 80)
    print("CAREBRIDGE ACTUAL CDC EVENT INSPECTION")
    print("=" * 80)

    print("Total CDC events:", len(events))

    grouped = defaultdict(list)
    last_sequence = {}

    for row in events:

        entity = row["entity"]
        key = row["business_key"]
        operation = row["operation"]
        sequence = int(row["source_sequence"])

        payload = json.loads(row["payload"] or "{}")

        event_key = (entity, key, sequence)

        grouped[event_key].append((
            operation,
            row["event_timestamp"],
            json.dumps(payload, sort_keys=True)
        ))

        previous = last_sequence.get((entity, key))

        out_of_order = (
            previous is not None
            and sequence < previous
        )

        last_sequence[(entity, key)] = max(
            sequence,
            previous if previous is not None else sequence
        )

        print("\n" + "-" * 65)
        print("Source row     :", row["_source_row_number"])
        print("Entity         :", entity)
        print("Business key   :", key)
        print("Operation      :", operation)
        print("Sequence       :", sequence)
        print("Event timestamp:", row["event_timestamp"])
        print("Out of order   :", out_of_order)

        if entity == "patients":

            original = (
                patients.filter(
                    F.col("patient_id") == key
                )
                .select("city", "updated_at")
                .first()
            )

            print(
                "Original city  :",
                original["city"] if original else "NEW"
            )

            print("Incoming city  :", payload.get("city"))

            print(
                "Original update:",
                original["updated_at"] if original else None
            )

        elif entity == "clinics":

            original = (
                clinics.filter(
                    F.col("clinic_id") == key
                )
                .select(
                    "city",
                    "region",
                    "active_flag"
                )
                .first()
            )

            print(
                "Original clinic:",
                original.asDict() if original else "NEW"
            )

            print("Incoming city  :", payload.get("city"))
            print("Incoming region:", payload.get("region"))
            print("Incoming active:", payload.get("active_flag"))

        elif entity == "billing":

            original = (
                billing.filter(
                    F.col("bill_id") == key
                )
                .select(
                    "gross_amount",
                    "discount_amount",
                    "net_amount",
                    "updated_at"
                )
                .first()
            )

            amount_paid = (
                payments.filter(
                    (F.col("bill_id") == key)
                    & (F.col("payment_status") == "SUCCESS")
                )
                .agg(F.sum("payment_amount"))
                .first()[0]
            )

            paid = amount_paid or Decimal("0")

            old_net = (
                original["net_amount"]
                if original else Decimal("0")
            )

            new_net = Decimal(
                str(payload.get("net_amount", old_net))
            )

            print("Original net   :", old_net)
            print("Incoming net   :", new_net)
            print("Revenue change :", new_net - old_net)
            print("Successful paid:", paid)
            print("Updated balance:", new_net - paid)

            print(
                "Incoming gross :",
                payload.get("gross_amount")
            )

            print(
                "New discount   :",
                payload.get("discount_amount")
            )

    print("\n" + "=" * 80)
    print("CDC DUPLICATE AND CONFLICT ANALYSIS")
    print("=" * 80)

    duplicate_count = 0
    conflict_count = 0

    for key, values in grouped.items():

        if len(values) > 1:

            if len(set(values)) == 1:

                duplicate_count += len(values) - 1

                print("IDENTICAL REPLAY:", key)

            else:

                conflict_count += 1

                print("CONFLICTING EVENT KEY:", key)

    print("\nTotal delivered events :", len(events))
    print("Distinct event keys    :", len(grouped))
    print("Identical extra events :", duplicate_count)
    print("Conflicting event keys :", conflict_count)

    print("\n" + "=" * 80)
    print("BASELINE FINANCIAL SUMMARY")
    print("=" * 80)

    net_revenue = billing.agg(
        F.sum("net_amount")
    ).first()[0]

    successful_payments = (
        payments.filter(
            F.col("payment_status") == "SUCCESS"
        )
        .agg(F.sum("payment_amount"))
        .first()[0]
    )

    print("Original net revenue  :", net_revenue)
    print("Successful collections:", successful_payments)
    print(
        "Net balance           :",
        net_revenue - successful_payments
    )

    print("=" * 80)
    print("CDC INSPECTION COMPLETED")
    print("=" * 80)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        main(spark)
    finally:
        spark.stop()
