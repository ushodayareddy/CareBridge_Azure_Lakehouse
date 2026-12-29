from processing.schemas import SCHEMAS, validate_schema


class SampleDataFrame:

    def __init__(self, columns):
        self.columns = columns


def test_valid_schema():

    columns = SCHEMAS["patients"].fieldNames()

    result = validate_schema(
        SampleDataFrame(columns),
        "patients"
    )

    assert result["valid"] is True


def test_missing_column():

    columns = SCHEMAS["patients"].fieldNames()

    columns.remove("patient_id")

    result = validate_schema(
        SampleDataFrame(columns),
        "patients"
    )

    assert result["valid"] is False
    assert "patient_id" in result["missing_columns"]


def test_additional_column():

    columns = SCHEMAS["patients"].fieldNames()

    columns.append("unexpected_column")

    result = validate_schema(
        SampleDataFrame(columns),
        "patients"
    )

    assert result["valid"] is False
    assert "unexpected_column" in result["additional_columns"]


def test_renamed_column():

    columns = SCHEMAS["billing"].fieldNames()

    columns.remove("net_amount")
    columns.append("final_amount")

    result = validate_schema(
        SampleDataFrame(columns),
        "billing"
    )

    assert result["valid"] is False
    assert "net_amount" in result["missing_columns"]
    assert "final_amount" in result["additional_columns"]


def test_all_registered_schemas():

    assert len(SCHEMAS) == 7

    for name, schema in SCHEMAS.items():

        result = validate_schema(
            SampleDataFrame(schema.fieldNames()),
            name
        )

        assert result["valid"] is True
