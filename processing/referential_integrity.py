from pyspark.sql import functions as F


RELATIONSHIPS = {

    "appointments": [
        ("patient_id", "patients"),
        ("clinic_id", "clinics")
    ],

    "visits": [
        ("appointment_id", "appointments"),
        ("patient_id", "patients"),
        ("clinic_id", "clinics")
    ],

    "billing": [
        ("visit_id", "visits")
    ],

    "payments": [
        ("bill_id", "billing")
    ]
}


def validate_foreign_keys(df, dataset, references):

    for key, parent in RELATIONSHIPS.get(dataset, []):

        if parent not in references:
            raise ValueError(
                f"Missing reference dataset: {parent}"
            )

        lookup = (
            references[parent]
            .select(key)
            .distinct()
            .withColumn("_reference_found", F.lit(True))
        )

        if parent == "clinics":
            lookup = F.broadcast(lookup)

        df = df.join(
            lookup,
            on=key,
            how="left"
        )

        invalid = F.col("_reference_found").isNull()

        reason = F.when(
            F.col(key).isNull(),
            F.lit(f"MISSING_{key.upper()}")
        ).otherwise(
            F.lit(f"UNKNOWN_{key.upper()}")
        )

        df = df.withColumn(
            "rejection_reason",
            F.when(
                invalid,
                F.concat_ws(
                    " | ",
                    F.when(
                        F.length("rejection_reason") > 0,
                        F.col("rejection_reason")
                    ),
                    reason
                )
            ).otherwise(
                F.col("rejection_reason")
            )
        )

        df = df.drop("_reference_found")

    if dataset == "visits":

        appointment_lookup = references[
            "appointments"
        ].select(
            "appointment_id",
            F.col("patient_id").alias("_appointment_patient"),
            F.col("clinic_id").alias("_appointment_clinic")
        )

        df = df.join(
            appointment_lookup,
            "appointment_id",
            "left"
        )

        mismatch = (
            F.col("_appointment_patient").isNotNull()
            & (
                (F.col("patient_id") != F.col("_appointment_patient"))
                | (F.col("clinic_id") != F.col("_appointment_clinic"))
            )
        )

        df = df.withColumn(
            "rejection_reason",
            F.when(
                mismatch,
                F.concat_ws(
                    " | ",
                    F.when(
                        F.length("rejection_reason") > 0,
                        F.col("rejection_reason")
                    ),
                    F.lit("VISIT_APPOINTMENT_MISMATCH")
                )
            ).otherwise(F.col("rejection_reason"))
        ).drop(
            "_appointment_patient",
            "_appointment_clinic"
        )

    return df.withColumn(
        "is_valid",
        F.length(F.col("rejection_reason")) == 0
    )
