import json
import tempfile

from pathlib import Path
from delta.tables import DeltaTable

from pyspark.sql import functions as F
from processing.spark_session import create_spark_session


def run_cdf(spark):

    print("=" * 70)
    print("CAREBRIDGE DELTA CHANGE DATA FEED")
    print("=" * 70)

    with tempfile.TemporaryDirectory() as directory:

        path = str(Path(directory) / "cdf_patients")

        initial = spark.createDataFrame(
            [
                ("P001", "Tirupati"),
                ("P002", "Chennai"),
                ("P003", "Mumbai")
            ],
            ["patient_id", "city"]
        )

        (
            initial.write
            .format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .mode("overwrite")
            .save(path)
        )

        table = DeltaTable.forPath(spark, path)

        print("\nSTEP 1 - INITIAL DELTA TABLE")

        table.toDF().orderBy(
            "patient_id"
        ).show(truncate=False)

        properties = table.detail().select(
            "properties"
        ).first()[0]

        print(
            "Change Data Feed enabled:",
            properties.get("delta.enableChangeDataFeed")
        )

        print("\nSTEP 2 - INSERT NEW PATIENT")

        incoming = spark.createDataFrame(
            [("P004", "Hyderabad")],
            ["patient_id", "city"]
        )

        incoming.write.format("delta").mode(
            "append"
        ).save(path)

        print("Inserted P004 - Hyderabad")

        print("\nSTEP 3 - UPDATE EXISTING PATIENT")

        table.update(
            condition=F.col("patient_id") == "P001",
            set={"city": F.lit("Bangalore")}
        )

        print("Updated P001 - Tirupati to Bangalore")

        print("\nSTEP 4 - DELETE PATIENT")

        table.delete(
            F.col("patient_id") == "P002"
        )

        print("Deleted P002 from demonstration table")

        print("\nSTEP 5 - CHANGE DATA FEED OUTPUT")

        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", 1)
            .load(path)
            .cache()
        )

        changes.select(
            "patient_id",
            "city",
            "_change_type",
            "_commit_version",
            "_commit_timestamp"
        ).orderBy(
            "_commit_version",
            "_change_type"
        ).show(truncate=False)

        print("\nSTEP 6 - CHANGE TYPE SUMMARY")

        changes.groupBy(
            "_change_type"
        ).count().orderBy(
            "_change_type"
        ).show(truncate=False)

        print("\nSTEP 7 - FINAL CURRENT TABLE")

        final = table.toDF()

        final.orderBy(
            "patient_id"
        ).show(truncate=False)

        print("\nSTEP 8 - DELTA VERSION HISTORY")

        history = table.history()

        history.select(
            "version",
            "operation",
            "timestamp"
        ).show(truncate=False)

        counts = {
            row["_change_type"]: row["count"]
            for row in changes.groupBy(
                "_change_type"
            ).count().collect()
        }

        checks = {

            "Change Data Feed enabled":
                properties.get(
                    "delta.enableChangeDataFeed"
                ) == "true",

            "Insert captured":
                counts.get("insert") == 1,

            "Update preimage captured":
                counts.get("update_preimage") == 1,

            "Update postimage captured":
                counts.get("update_postimage") == 1,

            "Delete captured":
                counts.get("delete") == 1,

            "Total change rows":
                changes.count() == 4,

            "Original city captured":
                changes.filter(
                    (F.col("_change_type") == "update_preimage")
                    & (F.col("city") == "Tirupati")
                ).count() == 1,

            "Updated city captured":
                changes.filter(
                    (F.col("_change_type") == "update_postimage")
                    & (F.col("city") == "Bangalore")
                ).count() == 1,

            "Deleted patient verified":
                final.filter(
                    F.col("patient_id") == "P002"
                ).count() == 0,

            "Inserted patient verified":
                final.filter(
                    F.col("patient_id") == "P004"
                ).count() == 1,

            "Final table record count":
                final.count() == 3,

            "Delta version history":
                history.count() == 4
        }

        print("\n" + "=" * 70)
        print("CHANGE DATA FEED VALIDATION RESULTS")
        print("=" * 70)

        for name, passed in checks.items():

            print(
                f"{name:<48}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        report = {
            "change_type_counts": counts,
            "total_change_rows": changes.count(),
            "final_records": final.count(),
            "validation": checks
        }

        Path("outputs").mkdir(exist_ok=True)

        Path("outputs/cdf_validation.json").write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        (
            changes.orderBy("_commit_version")
            .toPandas()
            .to_csv(
                "outputs/cdf_changes.csv",
                index=False
            )
        )

        if not all(checks.values()):
            raise AssertionError("CDF validation failed")

        print("=" * 70)
        print(f"ALL {len(checks)} CDF CHECKS PASSED")
        print("DELTA CHANGE DATA FEED SUCCESSFUL")
        print("=" * 70)

        changes.unpersist()


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_cdf(spark)
    finally:
        spark.stop()
