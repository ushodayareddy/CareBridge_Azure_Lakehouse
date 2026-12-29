import os
import sys
import tempfile
from pathlib import Path
from importlib.metadata import version

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


def create_spark_session():

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    builder = (
        SparkSession.builder
        .appName("CareBridge_Azure_Lakehouse")
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    return spark


def test_delta_lake(spark):

    print("\n" + "=" * 60)
    print("CAREBRIDGE AZURE LAKEHOUSE")
    print("PYSPARK AND DELTA LAKE VALIDATION")
    print("=" * 60)

    print("Spark Version :", spark.version)
    print("Delta Version :", version("delta-spark"))
    print("Spark Master  :", spark.sparkContext.master)
    print("Spark Session : SUCCESS")

    data = [
        ("P001", "Tirupati", 101),
        ("P002", "Bangalore", 102),
        ("P003", "Chennai", 103),
        ("P004", "Hyderabad", 104),
        ("P005", "Mumbai", 105)
    ]

    columns = [
        "patient_id",
        "city",
        "clinic_id"
    ]

    df = spark.createDataFrame(data, columns)

    print("\nSYNTHETIC PATIENT RECORDS")
    df.show(truncate=False)

    with tempfile.TemporaryDirectory() as temp_dir:

        delta_path = str(
            Path(temp_dir) / "test_patients"
        )

        df.write.format("delta").mode(
            "overwrite"
        ).save(delta_path)

        print("Delta Lake Write : SUCCESS")

        result = spark.read.format(
            "delta"
        ).load(delta_path)

        print("\nDELTA LAKE READ OUTPUT")

        result.orderBy("patient_id").show(
            truncate=False
        )

        actual = sorted(
            tuple(row) for row in result.collect()
        )

        if actual != sorted(data):
            raise ValueError("Data validation failed")

        print("Delta Lake Read  : SUCCESS")
        print("Expected Records :", len(data))
        print("Actual Records   :", len(actual))
        print("Data Validation  : PASS")

        delta_table = DeltaTable.forPath(
            spark, delta_path
        )

        print("\nDELTA TABLE HISTORY")

        history = delta_table.history()

        history.select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        if history.count() < 1:
            raise ValueError("Delta history missing")

        print("=" * 60)
        print("SPARK SESSION TEST       : PASS")
        print("DELTA TABLE WRITE TEST   : PASS")
        print("DELTA TABLE READ TEST    : PASS")
        print("RECORD VALIDATION TEST   : PASS")
        print("DELTA HISTORY TEST       : PASS")
        print("=" * 60)
        print("ALL 5 VALIDATION TESTS PASSED")
        print("=" * 60)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        test_delta_lake(spark)
    finally:
        spark.stop()
