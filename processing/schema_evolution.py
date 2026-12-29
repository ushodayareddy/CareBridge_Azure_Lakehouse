import tempfile
from pathlib import Path

from delta.tables import DeltaTable

from processing.spark_session import create_spark_session


def validate_evolution(existing, incoming, approved):

    old = {
        f.name: f.dataType.simpleString()
        for f in existing.schema.fields
    }

    new = {
        f.name: f.dataType.simpleString()
        for f in incoming.schema.fields
    }

    missing = set(old) - set(new)
    additional = set(new) - set(old)

    changed = {
        c for c in set(old) & set(new)
        if old[c] != new[c]
    }

    unauthorized = additional - set(approved)

    if missing:
        raise ValueError(
            f"Missing existing columns: {missing}"
        )

    if changed:
        raise ValueError(
            f"Incompatible data types: {changed}"
        )

    if unauthorized:
        raise ValueError(
            f"Unapproved columns: {unauthorized}"
        )

    for column in additional:

        if new[column] != approved[column]:

            raise ValueError(
                f"Invalid approved column type: {column}"
            )

    return sorted(additional)


def run_tests(spark):

    print("=" * 70)
    print("CAREBRIDGE CONTROLLED SCHEMA EVOLUTION")
    print("=" * 70)

    original = spark.createDataFrame(
        [
            ("C001", "CareBridge Central", "Hyderabad"),
            ("C002", "CareBridge South", "Chennai")
        ],
        ["clinic_id", "clinic_name", "city"]
    )

    incoming = spark.createDataFrame(
        [
            ("C003", "CareBridge North",
             "Bangalore", "DIAGNOSTIC")
        ],
        [
            "clinic_id",
            "clinic_name",
            "city",
            "clinic_type"
        ]
    )

    with tempfile.TemporaryDirectory() as directory:

        path = str(Path(directory) / "clinics_delta")

        original.write.format("delta").save(path)

        existing = spark.read.format("delta").load(path)

        print("\nSTEP 1 - ORIGINAL SCHEMA")

        existing.printSchema()
        existing.show(truncate=False)

        print("\nSTEP 2 - UNAPPROVED SCHEMA CHANGE")

        blocked = False

        try:

            validate_evolution(
                existing, incoming, {}
            )

        except ValueError as error:

            blocked = True
            print("Schema drift detected:", error)
            print("Unapproved change blocked successfully")

        print("\nSTEP 3 - APPROVED SCHEMA EVOLUTION")

        approved = {
            "clinic_type": "string"
        }

        additions = validate_evolution(
            existing, incoming, approved
        )

        print("Approved new columns:", additions)

        (
            incoming.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(path)
        )

        evolved = spark.read.format("delta").load(path)

        print("\nEVOLVED DELTA SCHEMA")

        evolved.printSchema()

        evolved.orderBy("clinic_id").show(
            truncate=False
        )

        print("\nSTEP 4 - INCOMPATIBLE TYPE TEST")

        wrong_type = spark.createDataFrame(
            [(1004, "CareBridge East", "Mumbai", "GENERAL")],
            [
                "clinic_id",
                "clinic_name",
                "city",
                "clinic_type"
            ]
        )

        type_blocked = False

        try:

            validate_evolution(
                evolved, wrong_type, {}
            )

        except ValueError as error:

            type_blocked = True
            print("Incompatible type blocked:", error)

        print("\nSTEP 5 - MISSING COLUMN TEST")

        missing_blocked = False

        try:

            validate_evolution(
                evolved,
                incoming.drop("city"),
                {}
            )

        except ValueError as error:

            missing_blocked = True
            print("Missing column blocked:", error)

        print("\nDELTA TABLE HISTORY")

        history = DeltaTable.forPath(
            spark, path
        ).history()

        history.select(
            "version",
            "operation",
            "timestamp"
        ).show(truncate=False)

        previous = (
            spark.read.format("delta")
            .option("versionAsOf", 0)
            .load(path)
        )

        checks = {

            "Original schema preserved in version 0":
                len(previous.columns) == 3,

            "Unapproved schema change blocked":
                blocked,

            "Approved addition accepted":
                additions == ["clinic_type"],

            "New column created":
                "clinic_type" in evolved.columns,

            "Final schema column count":
                len(evolved.columns) == 4,

            "Original records preserved":
                evolved.filter(
                    "clinic_id IN ('C001','C002')"
                ).count() == 2,

            "Original rows have null new field":
                evolved.filter(
                    "clinic_type IS NULL"
                ).count() == 2,

            "New record inserted":
                evolved.filter(
                    "clinic_type = 'DIAGNOSTIC'"
                ).count() == 1,

            "Incompatible type blocked":
                type_blocked,

            "Missing column blocked":
                missing_blocked,

            "Final row count":
                evolved.count() == 3,

            "Delta table history preserved":
                history.count() == 2
        }

        print("\n" + "=" * 70)
        print("SCHEMA EVOLUTION VALIDATION RESULTS")
        print("=" * 70)

        for name, passed in checks.items():

            print(
                f"{name:<50}"
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(checks.values()):
            raise AssertionError(
                "Schema evolution validation failed"
            )

        print("=" * 70)
        print(f"ALL {len(checks)} SCHEMA EVOLUTION CHECKS PASSED")
        print("=" * 70)


if __name__ == "__main__":

    spark = create_spark_session()

    try:
        run_tests(spark)
    finally:
        spark.stop()
