import re

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    TimestampType,
    DateType,
    DecimalType
)

from processing.schemas import SCHEMAS, PRIMARY_KEYS


def standardize_columns(df):

    names = [
        re.sub(r"[^a-z0-9]+", "_", c.strip().lower()).strip("_")
        for c in df.columns
    ]

    if len(names) != len(set(names)):
        raise ValueError("Duplicate normalized column names")

    return df.toDF(*names)


def clean_strings(df):

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            c = field.name

            df = df.withColumn(
                c,
                F.when(
                    F.trim(F.col(c)) == "",
                    F.lit(None)
                ).otherwise(F.trim(F.col(c)))
            )

    return df


def standardize_status(df):

    for c in df.columns:

        if c.endswith("_status"):

            value = F.regexp_replace(
                F.upper(F.trim(F.col(c))),
                r"[\s-]+",
                "_"
            )

            df = df.withColumn(c, value)

    if "appointment_status" in df.columns:

        status = F.col("appointment_status")

        df = df.withColumn(
            "appointment_status",
            F.when(
                status.isin("COMPLETE", "COMPLETED", "DONE"),
                "COMPLETED"
            ).when(
                status.isin("CANCEL", "CANCELLED", "CANCELED"),
                "CANCELLED"
            ).when(
                status.isin("NOSHOW", "NO_SHOW"),
                "NO_SHOW"
            ).otherwise(status)
        )

    return df


def convert_types(df, dataset):

    errors = []

    for field in SCHEMAS[dataset].fields:

        c = field.name
        dtype = field.dataType

        if c not in df.columns:
            raise ValueError(f"Missing required column: {c}")

        if isinstance(dtype, StringType):
            df = df.withColumn(c, F.col(c).cast("string"))
            continue

        original = F.col(c)

        if isinstance(dtype, TimestampType):

            converted = F.coalesce(
                F.expr(f"try_cast(`{c}` AS TIMESTAMP)"),
                F.try_to_timestamp(
                    original,
                    F.lit("dd-MM-yyyy HH:mm:ss")
                )
            )

        elif isinstance(dtype, DateType):

            converted = F.coalesce(
                F.expr(f"try_cast(`{c}` AS DATE)"),
                F.to_date(
                    F.try_to_timestamp(
                        original,
                        F.lit("dd-MM-yyyy")
                    )
                )
            )

        else:

            converted = F.expr(
                f"try_cast(`{c}` AS {dtype.simpleString()})"
            )

        error_col = f"_invalid_{c}"

        df = df.withColumn(
            error_col,
            original.isNotNull() & converted.isNull()
        )

        errors.append(error_col)

        df = df.withColumn(c, converted)

    return df, errors


def validate_records(df, dataset, error_columns):

    rules = []

    key = PRIMARY_KEYS[dataset]

    rules.append(
        F.when(
            F.col(key).isNull(),
            F.lit("MISSING_PRIMARY_KEY")
        )
    )

    for c in error_columns:

        rules.append(
            F.when(
                F.col(c),
                F.lit(c.upper().lstrip("_"))
            )
        )

    for field in SCHEMAS[dataset].fields:

        c = field.name

        if isinstance(field.dataType, DecimalType):

            rules.append(
                F.when(
                    F.col(c).isNull(),
                    F.lit(f"MISSING_{c.upper()}")
                )
            )

            rules.append(
                F.when(
                    F.col(c) < 0,
                    F.lit(f"NEGATIVE_{c.upper()}")
                )
            )

    if dataset == "billing":

        rules.append(
            F.when(
                F.col("gross_amount")
                - F.col("discount_amount")
                != F.col("net_amount"),
                F.lit("BILLING_AMOUNT_MISMATCH")
            )
        )

    if dataset == "patients":

        rules.append(
            F.when(
                F.col("date_of_birth") > F.current_date(),
                F.lit("FUTURE_DATE_OF_BIRTH")
            )
        )

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(" | ", *rules)
    )

    df = df.withColumn(
        "is_valid",
        F.length(F.col("rejection_reason")) == 0
    )

    return df.drop(*error_columns)


def clean_dataset(df, dataset):

    if dataset not in PRIMARY_KEYS:
        raise ValueError(f"Unsupported dataset: {dataset}")

    df = standardize_columns(df)
    df = clean_strings(df)
    df = standardize_status(df)

    df, errors = convert_types(df, dataset)

    df = validate_records(df, dataset, errors)

    return df
