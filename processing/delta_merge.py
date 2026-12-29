from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def prepare_incremental_batch(df, key, sequence):

    required = {key, sequence}

    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    df = df.withColumn(
        sequence,
        F.expr(f"try_cast(`{sequence}` AS BIGINT)")
    )

    invalid = df.filter(
        F.col(key).isNull()
        | (F.trim(F.col(key).cast("string")) == "")
        | F.col(sequence).isNull()
    )

    if invalid.limit(1).count() > 0:
        raise ValueError("Invalid business key or sequence")

    df = df.dropDuplicates()

    conflicts = (
        df.groupBy(key, sequence)
        .count()
        .filter(F.col("count") > 1)
    )

    if conflicts.limit(1).count() > 0:
        raise ValueError("Conflicting records at same sequence")

    window = Window.partitionBy(key).orderBy(
        F.col(sequence).desc()
    )

    return (
        df.withColumn(
            "_rank",
            F.row_number().over(window)
        )
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def merge_incremental(
    spark,
    df,
    path,
    key,
    sequence="source_sequence"
):

    source = prepare_incremental_batch(
        df, key, sequence
    )

    if DeltaTable.isDeltaTable(spark, path):

        target = DeltaTable.forPath(spark, path)

        target_schema = {
            f.name: f.dataType
            for f in target.toDF().schema.fields
        }

        source_schema = {
            f.name: f.dataType
            for f in source.schema.fields
        }

        if target_schema != source_schema:
            raise ValueError("Source and target schema mismatch")

        (
            target.alias("target")
            .merge(
                source.alias("source"),
                f"target.`{key}` = source.`{key}`"
            )
            .whenMatchedUpdateAll(
                condition=(
                    f"source.`{sequence}` > "
                    f"target.`{sequence}`"
                )
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:

        (
            source.write
            .format("delta")
            .mode("errorifexists")
            .save(path)
        )

    return spark.read.format("delta").load(path)
