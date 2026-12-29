from pathlib import Path
import json

from processing.spark_session import create_spark_session
from processing.schemas import SCHEMAS


BATCH_ID = "CAREBRIDGE_BATCH_001"

DATASETS = [
    "patients",
    "clinics",
    "appointments",
    "visits",
    "billing",
    "payments"
]


def export_silver(spark):

    output = Path("outputs/silver_csv")

    output.mkdir(parents=True, exist_ok=True)

    results = []

    print("=" * 65)
    print("CAREBRIDGE SILVER CSV EXPORT")
    print("=" * 65)

    for dataset in DATASETS:

        path = f"data/silver/{dataset}/{BATCH_ID}"

        df = spark.read.format("delta").load(path)

        columns = SCHEMAS[dataset].fieldNames()

        df = df.select(*columns)

        if dataset == "patients":

            df = df.drop(
                "full_name",
                "date_of_birth"
            )

        count = df.count()

        target = output / f"{dataset}.csv"

        pdf = df.toPandas()

        pdf.to_csv(
            target,
            index=False,
            encoding="utf-8"
        )

        import pandas as pd

        exported = len(
            pd.read_csv(target, dtype=str)
        )

        if count != exported:
            raise ValueError(
                f"Export mismatch: {dataset}"
            )

        results.append({
            "dataset": dataset,
            "records": count,
            "exported": exported,
            "status": "PASS"
        })

        print(
            f"{dataset:<20}"
            f"{count:>10,} records    PASS"
        )

    total = sum(r["records"] for r in results)

    print("=" * 65)
    print("Total datasets exported :", len(results))
    print("Total records exported  :", total)
    print("Sensitive fields excluded: YES")
    print("Dataset stage: PRE-CDC SILVER")
    print("EXPORT SUCCESSFUL")
    print("=" * 65)

    (output / "export_summary.json").write_text(
        json.dumps(results, indent=4),
        encoding="utf-8"
    )


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        export_silver(spark)
    finally:
        spark.stop()
