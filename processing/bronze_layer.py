import csv
import json
import hashlib

from pathlib import Path

from delta.tables import DeltaTable

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

from processing.spark_session import create_spark_session
from processing.schemas import PRIMARY_KEYS


LANDING = Path("data/landing")
BRONZE = Path("data/bronze")

BATCH_ID = "CAREBRIDGE_BATCH_001"


def checksum(path):

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def load_csv(spark, path):

    with path.open(
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        columns = next(reader)

        if len(columns) != len(set(columns)):
            raise ValueError("Duplicate source columns")

        records = []

        for number, row in enumerate(reader, start=1):

            if len(row) != len(columns):
                raise ValueError(
                    f"Malformed row {number} in {path.name}"
                )

            records.append(tuple(row) + (number,))

    schema = StructType(
        [
            StructField(c, StringType(), True)
            for c in columns
        ] + [
            StructField(
                "_source_row_number",
                LongType(),
                False
            )
        ]
    )

    return spark.createDataFrame(records, schema)


def load_cdc(spark, path):

    text = path.read_text(encoding="utf-8-sig")

    try:

        data = json.loads(text)

        if isinstance(data, list):
            records = data

        elif isinstance(data, dict):

            records = next(
                (
                    data[k]
                    for k in [
                        "events", "changes", "records", "data"
                    ]
                    if isinstance(data.get(k), list)
                ),
                [data]
            )

        else:
            raise ValueError("Unsupported CDC format")

    except json.JSONDecodeError:

        records = [
            json.loads(line)
            for line in text.splitlines()
            if line.strip()
        ]

    rows = []

    for number, record in enumerate(records, start=1):

        payload = record.get("payload")

        if isinstance(payload, (dict, list)):
            payload = json.dumps(
                payload,
                sort_keys=True,
                ensure_ascii=False
            )

        sequence = record.get("source_sequence")

        rows.append((
            record.get("entity"),
            record.get("business_key"),
            record.get("operation"),
            str(sequence) if sequence is not None else None,
            record.get("event_timestamp"),
            payload,
            json.dumps(record, ensure_ascii=False),
            number
        ))

    schema = """
        entity STRING,
        business_key STRING,
        operation STRING,
        source_sequence STRING,
        event_timestamp STRING,
        payload STRING,
        _raw_event STRING,
        _source_row_number LONG
    """

    return spark.createDataFrame(rows, schema)


def add_metadata(df, path, dataset, batch_id):

    return (
        df
        .withColumn("_source_file", F.lit(path.name))
        .withColumn("_dataset", F.lit(dataset))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_checksum", F.lit(checksum(path)))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def save_bronze(spark, df, dataset, batch_id):

    target_path = str(BRONZE / dataset)

    if DeltaTable.isDeltaTable(spark, target_path):

        existing = spark.read.format(
            "delta"
        ).load(target_path)

        previous = existing.filter(
            F.col("_batch_id") == batch_id
        )

        if previous.limit(1).count():

            old_checksums = {
                r[0] for r in previous.select(
                    "_source_checksum"
                ).distinct().collect()
            }

            new_checksum = df.select(
                "_source_checksum"
            ).first()[0]

            if old_checksums != {new_checksum}:
                raise ValueError(
                    f"Source changed for existing batch: {dataset}"
                )

            if previous.count() != df.count():
                raise ValueError(
                    f"Existing batch count mismatch: {dataset}"
                )

            return "SKIPPED_REPLAY"

        df.write.format("delta").mode(
            "append"
        ).save(target_path)

        return "APPENDED"

    df.write.format("delta").mode(
        "errorifexists"
    ).save(target_path)

    return "CREATED"


def run_bronze(spark, batch_id=BATCH_ID):

    BRONZE.mkdir(parents=True, exist_ok=True)

    print("=" * 75)
    print("CAREBRIDGE BRONZE DELTA LAKE INGESTION")
    print("=" * 75)

    print("Batch ID:", batch_id)

    datasets = list(PRIMARY_KEYS) + ["cdc_changes"]

    results = []

    for dataset in datasets:

        if dataset == "cdc_changes":

            path = LANDING / "cdc_changes.json"

            df = load_cdc(spark, path)

        else:

            path = LANDING / f"{dataset}.csv"

            df = load_csv(spark, path)

        df = add_metadata(
            df, path, dataset, batch_id
        ).cache()

        try:

            source_count = df.count()

            if source_count == 0:
                raise ValueError(
                    f"Empty source dataset: {dataset}"
                )

            status = save_bronze(
                spark, df, dataset, batch_id
            )

            target_path = str(BRONZE / dataset)

            stored = (
                spark.read.format("delta")
                .load(target_path)
                .filter(F.col("_batch_id") == batch_id)
            )

            target_count = stored.count()

            unique_rows = stored.select(
                "_source_row_number"
            ).distinct().count()

            passed = (
                source_count == target_count
                and unique_rows == source_count
            )

            print(f"\nDATASET       : {dataset.upper()}")
            print("Source count  :", source_count)
            print("Bronze count  :", target_count)
            print("Storage       : DELTA")
            print("Load status   :", status)
            print("Reconciliation:", "PASS" if passed else "FAIL")

            if not passed:
                raise ValueError(
                    f"Bronze reconciliation failed: {dataset}"
                )

            results.append({
                "dataset": dataset,
                "source": source_count,
                "bronze": target_count,
                "status": status,
                "checksum": checksum(path),
                "batch_id": batch_id,
                "reconciliation": "PASS"
            })

        finally:
            df.unpersist()

    print("\n" + "=" * 75)
    print("BRONZE LAYER FINAL SUMMARY")
    print("=" * 75)

    print(
        f"{'Dataset':<18}"
        f"{'Source':>10}"
        f"{'Bronze':>10}"
        f"{'Status':>20}"
        f"{'Check':>10}"
    )

    for result in results:

        print(
            f"{result['dataset']:<18}"
            f"{result['source']:>10}"
            f"{result['bronze']:>10}"
            f"{result['status']:>20}"
            f"{result['reconciliation']:>10}"
        )

    source_total = sum(r["source"] for r in results)
    bronze_total = sum(r["bronze"] for r in results)

    print("=" * 75)
    print("Total datasets      :", len(results))
    print("Total source records:", source_total)
    print("Total bronze records:", bronze_total)
    print("Difference          :", source_total - bronze_total)

    report = Path("outputs/bronze_validation.json")

    report.parent.mkdir(parents=True, exist_ok=True)

    report.write_text(
        json.dumps(results, indent=4),
        encoding="utf-8"
    )

    print("Report saved        :", report)
    print("BRONZE INGESTION SUCCESSFUL")
    print("=" * 75)

    return results


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_bronze(spark)
    finally:
        spark.stop()
