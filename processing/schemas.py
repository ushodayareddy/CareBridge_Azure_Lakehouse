from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DateType,
    DecimalType,
    BooleanType,
    LongType
)

SCHEMAS = {

    "patients": StructType([
        StructField("patient_id", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("date_of_birth", DateType(), True),
        StructField("city", StringType(), True),
        StructField("registration_date", DateType(), True),
        StructField("source_system", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "appointments": StructType([
        StructField("appointment_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("clinic_id", StringType(), True),
        StructField("appointment_datetime", TimestampType(), True),
        StructField("appointment_status", StringType(), True),
        StructField("booking_channel", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "visits": StructType([
        StructField("visit_id", StringType(), True),
        StructField("appointment_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("clinic_id", StringType(), True),
        StructField("visit_datetime", TimestampType(), True),
        StructField("visit_type", StringType(), True),
        StructField("visit_status", StringType(), True)
    ]),

    "billing": StructType([
        StructField("bill_id", StringType(), True),
        StructField("visit_id", StringType(), True),
        StructField("bill_date", DateType(), True),
        StructField("gross_amount", DecimalType(18, 2), True),
        StructField("discount_amount", DecimalType(18, 2), True),
        StructField("net_amount", DecimalType(18, 2), True),
        StructField("bill_status", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ]),

    "payments": StructType([
        StructField("payment_id", StringType(), True),
        StructField("bill_id", StringType(), True),
        StructField("payment_datetime", TimestampType(), True),
        StructField("payment_amount", DecimalType(18, 2), True),
        StructField("payment_status", StringType(), True),
        StructField("payment_reference", StringType(), True)
    ]),

    "clinics": StructType([
        StructField("clinic_id", StringType(), True),
        StructField("clinic_name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("region", StringType(), True),
        StructField("active_flag", BooleanType(), True)
    ]),

    "cdc_changes": StructType([
        StructField("entity", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("operation", StringType(), True),
        StructField("source_sequence", LongType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("payload", StringType(), True)
    ])
}


PRIMARY_KEYS = {
    "patients": "patient_id",
    "appointments": "appointment_id",
    "visits": "visit_id",
    "billing": "bill_id",
    "payments": "payment_id",
    "clinics": "clinic_id"
}


def validate_schema(df, dataset):

    expected = set(SCHEMAS[dataset].fieldNames())
    actual = set(df.columns)

    missing = sorted(expected - actual)
    additional = sorted(actual - expected)

    return {
        "dataset": dataset,
        "missing_columns": missing,
        "additional_columns": additional,
        "valid": not missing and not additional
    }


if __name__ == "__main__":

    print("=" * 65)
    print("CAREBRIDGE HEALTHCARE SCHEMA REGISTRY")
    print("=" * 65)

    for name, schema in SCHEMAS.items():

        print(f"\nDataset : {name.upper()}")
        print(f"Columns : {len(schema.fields)}")

        for field in schema.fields:
            print(
                f"  {field.name:<25}"
                f"{field.dataType.simpleString()}"
            )

    print("\n" + "=" * 65)
    print("DATASET SUMMARY")
    print("=" * 65)

    for name, schema in SCHEMAS.items():

        print(
            f"{name:<20}"
            f"{len(schema.fields)} columns"
        )

    print("=" * 65)
    print("Total datasets registered :", len(SCHEMAS))
    print("Total primary keys defined :", len(PRIMARY_KEYS))
    print("SCHEMA REGISTRATION SUCCESSFUL")
    print("=" * 65)
