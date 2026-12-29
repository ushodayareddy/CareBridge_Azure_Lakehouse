from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_scd_type2(events):

    window = (
        Window.partitionBy("entity", "business_key")
        .orderBy("source_sequence")
    )

    history = events.withColumn(
        "previous_timestamp",
        F.lag("event_timestamp").over(window)
    )

    invalid = history.filter(
        F.col("previous_timestamp").isNotNull()
        & (
            F.col("event_timestamp")
            <= F.col("previous_timestamp")
        )
    )

    if invalid.limit(1).count():
        raise ValueError(
            "Event timestamps conflict with source sequence"
        )

    history = history.withColumn(
        "previous_city",
        F.lag("city").over(window)
    ).withColumn(
        "previous_operation",
        F.lag("operation").over(window)
    )

    changes = history.filter(
        F.col("previous_operation").isNull()
        | (F.col("operation") == "DELETE")
        | (F.col("previous_operation") == "DELETE")
        | ~F.col("city").eqNullSafe(F.col("previous_city"))
    )

    changes = changes.withColumn(
        "effective_from",
        F.col("event_timestamp")
    )

    changes = changes.withColumn(
        "effective_to",
        F.lead("event_timestamp").over(window)
    )

    changes = changes.withColumn(
        "current_flag",
        F.col("effective_to").isNull()
    )

    dimension = (
        changes
        .filter(F.col("operation") != "DELETE")
        .select(
            F.col("business_key").alias("patient_id"),
            "city",
            "effective_from",
            "effective_to",
            "current_flag",
            "source_sequence"
        )
    )

    return dimension


def historical_lookup(dimension, as_of):

    lookup_time = F.to_timestamp(F.lit(as_of))

    return dimension.filter(
        (F.col("effective_from") <= lookup_time)
        & (
            F.col("effective_to").isNull()
            | (F.col("effective_to") > lookup_time)
        )
    )


def save_scd_dimension(dimension, path):

    (
        dimension.write
        .format("delta")
        .mode("overwrite")
        .save(path)
    )
