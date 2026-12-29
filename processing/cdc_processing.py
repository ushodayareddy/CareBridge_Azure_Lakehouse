from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def normalize_events(df):

    events = df.select(
        F.lower(F.trim("entity")).alias("entity"),
        F.trim("business_key").alias("business_key"),
        F.upper(F.trim("operation")).alias("operation"),
        F.expr(
            "try_cast(source_sequence AS BIGINT)"
        ).alias("source_sequence"),
        F.expr(
            "try_cast(event_timestamp AS TIMESTAMP)"
        ).alias("event_timestamp"),
        F.col("payload").cast("string").alias("payload")
    )

    events = events.withColumn(
        "city",
        F.trim(F.get_json_object("payload", "$.city"))
    )

    invalid = events.filter(
        F.col("entity").isNull()
        | (F.col("entity") != "patients")
        | F.col("business_key").isNull()
        | (F.col("business_key") == "")
        | F.col("operation").isNull()
        | (~F.col("operation").isin(
            "INSERT", "UPDATE", "DELETE"
        ))
        | F.col("source_sequence").isNull()
        | (F.col("source_sequence") < 1)
        | F.col("event_timestamp").isNull()
        | (
            (F.col("operation") != "DELETE")
            & (
                F.col("city").isNull()
                | (F.col("city") == "")
            )
        )
    )

    if invalid.limit(1).count():
        raise ValueError("Invalid patient CDC event")

    return events.dropDuplicates()


def process_cdc(spark, df, path):

    events = normalize_events(df)

    keys = [
        "entity",
        "business_key",
        "source_sequence"
    ]

    conflicts = (
        events.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )

    if conflicts.limit(1).count():
        raise ValueError("Conflicting CDC sequence")

    if DeltaTable.isDeltaTable(spark, path):

        target = DeltaTable.forPath(spark, path)

        existing = target.toDF()

        matched = (
            events.alias("s")
            .join(existing.alias("t"), keys, "inner")
        )

        conflicts = matched.filter(
            ~F.col("s.operation").eqNullSafe(
                F.col("t.operation")
            )
            | ~F.col("s.payload").eqNullSafe(
                F.col("t.payload")
            )
            | ~F.col("s.event_timestamp").eqNullSafe(
                F.col("t.event_timestamp")
            )
        )

        if conflicts.limit(1).count():
            raise ValueError(
                "CDC event conflicts with stored history"
            )

        (
            target.alias("t")
            .merge(
                events.alias("s"),
                """
                t.entity = s.entity
                AND t.business_key = s.business_key
                AND t.source_sequence = s.source_sequence
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:

        events.write.format("delta").mode(
            "errorifexists"
        ).save(path)

    history = spark.read.format("delta").load(path)

    sequence_window = (
        Window.partitionBy("entity", "business_key")
        .orderBy("source_sequence")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    latest_window = (
        Window.partitionBy("entity", "business_key")
        .orderBy(F.col("source_sequence").desc())
    )

    current = (
        history
        .withColumn(
            "city",
            F.last(
                F.when(
                    F.col("operation") != "DELETE",
                    F.col("city")
                ),
                ignorenulls=True
            ).over(sequence_window)
        )
        .withColumn(
            "is_deleted",
            F.col("operation") == "DELETE"
        )
        .withColumn(
            "_rank",
            F.row_number().over(latest_window)
        )
        .filter(F.col("_rank") == 1)
        .select(
            F.col("business_key").alias("patient_id"),
            "city",
            "operation",
            "source_sequence",
            "event_timestamp",
            "is_deleted"
        )
    )

    return current
