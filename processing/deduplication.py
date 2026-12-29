from pyspark.sql import functions as F
from pyspark.sql.window import Window

from processing.schemas import PRIMARY_KEYS


def deduplicate(df, dataset):

    key = PRIMARY_KEYS[dataset]

    ordering = []

    if "source_sequence" in df.columns:

        ordering.append(
            F.col("source_sequence")
            .cast("long")
            .desc_nulls_last()
        )

    for column in [
        "updated_at",
        "payment_datetime",
        "visit_datetime"
    ]:

        if column in df.columns:

            ordering.append(
                F.col(column).desc_nulls_last()
            )

    record_columns = sorted(df.columns)

    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(*[
                    F.col(c) for c in record_columns
                ])
            ),
            256
        )
    )

    ordering.append(
        F.col("_record_hash").desc()
    )

    window = Window.partitionBy(key).orderBy(*ordering)

    ranked = df.withColumn(
        "_row_number",
        F.row_number().over(window)
    )

    unique_records = ranked.filter(
        F.col("_row_number") == 1
    ).drop("_row_number", "_record_hash")

    duplicates = ranked.filter(
        F.col("_row_number") > 1
    ).drop("_row_number", "_record_hash")

    return unique_records, duplicates
