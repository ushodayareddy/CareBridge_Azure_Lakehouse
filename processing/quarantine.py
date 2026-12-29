from pyspark.sql import functions as F
from delta.tables import DeltaTable

from processing.schemas import PRIMARY_KEYS


def prepare_quarantine(
    rejected_df,
    dataset,
    batch_id,
    source_file
):

    key = PRIMARY_KEYS[dataset]

    original_columns = sorted(rejected_df.columns)

    df = rejected_df.filter(
        ~F.col("is_valid")
    )

    df = df.withColumn(
        "record_key",
        F.coalesce(
            F.col(key).cast("string"),
            F.lit("MISSING_KEY")
        )
    )

    df = df.withColumn(
        "dataset_name",
        F.lit(dataset)
    )

    df = df.withColumn(
        "batch_id",
        F.lit(batch_id)
    )

    df = df.withColumn(
        "source_file",
        F.lit(source_file)
    )

    df = df.withColumn(
        "record_data",
        F.to_json(
            F.struct(*[
                F.col(c) for c in original_columns
            ])
        )
    )

    df = df.withColumn(
        "quarantine_id",
        F.sha2(
            F.to_json(
                F.struct(
                    "dataset_name",
                    "batch_id",
                    "source_file",
                    "record_data"
                )
            ),
            256
        )
    )

    df = df.withColumn(
        "quarantined_at",
        F.current_timestamp()
    )

    df = df.withColumn(
        "resolution_status",
        F.lit("PENDING")
    )

    return df.select(
        "quarantine_id",
        "dataset_name",
        "record_key",
        "source_file",
        "batch_id",
        "rejection_reason",
        "record_data",
        "quarantined_at",
        "resolution_status"
    ).dropDuplicates(["quarantine_id"])


def save_quarantine(spark, df, path):

    if DeltaTable.isDeltaTable(spark, path):

        target = DeltaTable.forPath(spark, path)

        (
            target.alias("target")
            .merge(
                df.alias("source"),
                "target.quarantine_id = source.quarantine_id"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:

        df.write.format("delta").mode(
            "errorifexists"
        ).save(path)

    return spark.read.format("delta").load(path)
