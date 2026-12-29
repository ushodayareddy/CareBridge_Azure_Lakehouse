from pyspark.sql import functions as F

from processing.delta_merge import merge_incremental


def apply_billing_changes(spark, df, path):

    invalid = df.filter(
        F.col("bill_id").isNull()
        | F.col("gross_amount").isNull()
        | F.col("discount_amount").isNull()
        | F.col("net_amount").isNull()
        | (F.col("gross_amount") < 0)
        | (F.col("discount_amount") < 0)
        | (F.col("net_amount") < 0)
        | (
            F.col("gross_amount")
            - F.col("discount_amount")
            != F.col("net_amount")
        )
    )

    if invalid.limit(1).count():
        raise ValueError("Invalid billing records")

    return merge_incremental(
        spark,
        df,
        path,
        "bill_id",
        "source_sequence"
    )


def reconcile_payments(bills, payments):

    successful = payments.filter(
        F.upper(F.col("payment_status"))
        == "SUCCESS"
    )

    totals = successful.groupBy(
        "bill_id"
    ).agg(
        F.sum("payment_amount").alias("paid_amount")
    )

    result = bills.join(
        totals,
        "bill_id",
        "left"
    ).fillna({"paid_amount": 0})

    result = result.withColumn(
        "balance",
        F.col("net_amount") - F.col("paid_amount")
    )

    result = result.withColumn(
        "payment_category",
        F.when(
            F.col("balance") < 0,
            "OVERPAID"
        ).when(
            F.col("balance") == 0,
            "FULLY_PAID"
        ).when(
            F.col("paid_amount") == 0,
            "UNPAID"
        ).otherwise(
            "PARTIALLY_PAID"
        )
    )

    return result


def read_previous_version(spark, path, version):

    return (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .load(path)
    )
