import pytest
from datetime import date
from pathlib import Path
from collections import Counter
from healthcare_pipeline.ingestion import load_hospital_a_claims, load_claims
from healthcare_pipeline.validation import *
from decimal import Decimal
from hypothesis import given, settings, strategies as st
from pyspark.sql.types import (
    StructType,
    StructField,
    DecimalType,
    StringType,
    DateType
)

MONETARY_SCHEMA = StructType([
    StructField("billed_amount", DecimalType(12, 2), False),
    StructField("approved_amount", DecimalType(12, 2), True),
])

STATUS_SCHEMA = StructType([
    StructField("status", StringType(), False),
    StructField("approved_amount", DecimalType(12, 2), True),
])

def test_missing_required_fields_condition(spark):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = project_root / "data" / "raw" / "hospital_a" / "claims_validation_missing.csv"

    df = load_hospital_a_claims(spark, str(claims_path))
    condition = missing_required_fields_condition(df)
    invalid_claims = df.filter(condition)
    valid_claims = df.filter(~condition)
    invalid_ids = {
        row.claim_id
        for row in invalid_claims.select("claim_id").collect()
    }

    valid_ids = {
        row.claim_id
        for row in valid_claims.select("claim_id").collect()
    }
    assert df.count() == 8
    assert invalid_claims.count() == 6
    assert valid_claims.count() == 2
    assert invalid_ids == {
        None, #CLM002 and CLM007
        "CLM003",
        "CLM004",
        "CLM005",
        "CLM006",
    }
    assert valid_ids == {
        "CLM001",
        "CLM008",
    }

def test_monetary_constraints_condition(spark):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = project_root / "data" / "raw" / "hospital_a" / "claims_validation_monetary.csv"

    df = load_hospital_a_claims(spark, str(claims_path))
    condition = monetary_constraints_condition()
    invalid_claims = df.filter(condition)
    valid_claims = df.filter(~condition)
    assert df.count() == 8
    assert invalid_claims.count() == 3
    assert valid_claims.count() == 5
    invalid_ids = {
        row.claim_id
        for row in invalid_claims.select("claim_id").collect()
    }
    valid_ids = {
        row.claim_id
        for row in valid_claims.select("claim_id").collect()
    }
    assert invalid_ids == {
        "CLM002",
        "CLM005",
        "CLM007",
    }
    assert valid_ids == {
        "CLM001",
        "CLM003",
        "CLM004",
        "CLM006",
        "CLM008",
    }

def test_status_constraints_condition(spark):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = project_root / "data" / "raw" / "hospital_a" / "claims_validation_status.csv"
    df = load_hospital_a_claims(spark, str(claims_path))
    condition = status_constraints_condition()
    invalid_claims = df.filter(condition)
    valid_claims = df.filter(~condition)
    assert df.count() == 8
    assert invalid_claims.count() == 4
    assert valid_claims.count() == 4
    invalid_ids = {
        row.claim_id
        for row in invalid_claims.select("claim_id").collect()
    }
    valid_ids = {
        row.claim_id
        for row in valid_claims.select("claim_id").collect()
    }
    assert invalid_ids == {
        "CLM001",
        "CLM002",
        "CLM005",
        "CLM007",
    }
    assert valid_ids == {
        "CLM003",
        "CLM004",
        "CLM006",
        "CLM008",
    }


def test_valid_sources_condition(spark):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = project_root / "data" / "raw" / "claims_validation_sources.csv"

    df = load_claims(spark, str(claims_path))
    condition = valid_sources_condition()
    invalid_claims = df.filter(condition)
    valid_claims = df.filter(~condition)
    assert df.count() == 8
    assert invalid_claims.count() == 4
    assert valid_claims.count() == 4
    invalid_ids = {
        row.claim_id
        for row in invalid_claims.select("claim_id").collect()
    }
    valid_ids = {
        row.claim_id
        for row in valid_claims.select("claim_id").collect()
    }
    assert invalid_ids == {
        "CLM004",
        "CLM005",
        "CLM006",
        "CLM007",
    }
    assert valid_ids == {
        "CLM001",
        "CLM002",
        "CLM003",
        "CLM008",
    }

def test_validate_claims(spark):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = (
        project_root / "data" / "raw"
        / "claims_validation_complete.csv"
    )

    df = load_claims(spark, str(claims_path))

    valid_claims, invalid_claims = validate_claims(df)
    valid_rows = valid_claims.select("claim_id").collect()
    invalid_rows = invalid_claims.select("claim_id", "rejection_reasons").collect()

    assert any(
        len(row.rejection_reasons) > 1
        for row in invalid_rows
    )

    assert df.count() == 39
    assert valid_claims.count() == 5
    assert invalid_claims.count() == 34

    valid_ids = {
        row.claim_id
        for row in valid_rows
    }

    assert valid_ids == {
        "V001",
        "V002",
        "V003",
        "V004",
        "V005",
    }

    invalid_ids = [
        row.claim_id
        for row in invalid_rows
    ]

    assert invalid_ids.count("DUP001") == 2
    assert invalid_ids.count("DUP002") == 2

    assert "DUP001" not in valid_ids
    assert "DUP002" not in valid_ids

    assert all(row.rejection_reasons for row in invalid_rows)

    all_reasons = {
        reason
        for row in invalid_rows
        for reason in row.rejection_reasons
    }

    assert all_reasons == {
        "missing_required_fields",
        "invalid_monetary_values",
        "invalid_status",
        "invalid_source",
        "duplicate_claim_id"
    }

    duplicate_rows = [
        row for row in invalid_rows
        if row.claim_id in {"DUP001", "DUP002"}
    ]

    assert len(duplicate_rows) == 4

    assert all(
        "duplicate_claim_id" in row.rejection_reasons
        for row in duplicate_rows
    )

    assert len(valid_rows) + len(invalid_rows) == df.count()


@pytest.mark.parametrize(
    "filename, expected_valid, expected_invalid",
    [
        ("claims.csv", 2, 0),
        ("claims_002.csv", 25, 0),
        ("claims_003.csv", 30, 0),
        ("claims_004.csv", 15, 10),
    ],
)
def test_validate_hospital_a_datasets(
        spark, filename, expected_valid, expected_invalid
):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = (
            project_root / "data" / "raw" / "hospital_a" / filename
    )

    df = load_hospital_a_claims(spark, str(claims_path))
    valid_claims, invalid_claims = validate_claims(df)

    assert valid_claims.count() == expected_valid
    assert invalid_claims.count() == expected_invalid

    assert valid_claims.count() + invalid_claims.count() == df.count()


    if filename == "claims_004.csv":
        rejection_reasons = Counter(
            reason
            for row in invalid_claims.select("rejection_reasons").collect()
            for reason in row.rejection_reasons
        )

        assert rejection_reasons == Counter({
            "missing_required_fields": 2,
            "invalid_monetary_values": 4,
            "invalid_status": 2,
            "duplicate_claim_id": 2,
        })

@st.composite
def valid_monetary_claims(draw):
    billed = draw(st.decimals(
        min_value=Decimal("0.00"),
        max_value=Decimal("10000.00"),
        places=2,
    ))

    approved = draw(
        st.one_of(
            st.none(),
            st.decimals(
                min_value=Decimal("0.00"),
                max_value=billed,
                places=2,
            ),
        )
    )

    return billed, approved


@st.composite
def monetary_claims(draw):
    billed = draw(st.decimals(
        min_value=Decimal("-1000.00"),
        max_value=Decimal("10000.00"),
        places=2,
    ))

    approved = draw(
        st.one_of(
            st.none(),
            st.decimals(
                min_value=Decimal("-1000.00"),
                max_value=Decimal("12000.00"),
                places=2,
            ),
        )
    )

    return billed, approved

@given(values=st.lists(monetary_claims(), min_size=1, max_size=100))
@settings(max_examples=20, deadline=None)
def test_monetary_constraints_property(spark, values):
    df = spark.createDataFrame(values, schema=MONETARY_SCHEMA)

    actual = [
        row.invalid
        for row in df.select(
            monetary_constraints_condition().alias("invalid")
        ).collect()
    ]

    expected = [
        billed < 0
        or (
            approved is not None
            and (approved < 0 or approved > billed)
        )
        for billed, approved in values
    ]

    assert actual == expected

@given(
    values=st.lists(
        st.tuples(
            st.sampled_from(["Pending", "Approved", "Denied", "Unknown"]),
            st.one_of(
                st.none(),
                st.decimals(
                    min_value=Decimal("-100.00"),
                    max_value=Decimal("10000.00"),
                    places=2,
                ),
            ),
        ),
        min_size=1,
        max_size=100,
    )
)
@settings(max_examples=20, deadline=None)
def test_status_constraints_property(spark, values):
    df = spark.createDataFrame(values, schema=STATUS_SCHEMA)

    actual = [
        row.invalid
        for row in df.select(
            status_constraints_condition().alias("invalid")
        ).collect()
    ]

    expected = [
        status not in ("Pending", "Approved", "Denied")
        or (status == "Denied" and approved != Decimal("0.00"))
        or (status == "Pending" and approved is not None)
        or (status == "Approved" and approved is None)
        for status, approved in values
    ]

    assert actual == expected

@given(
    sources=st.lists(
        st.sampled_from([
            "hospital_a",
            "hospital_b",
            "hospital_c",
            "hospital_d",
            "",
            "invalid",
        ]),
        min_size=1,
        max_size=100,
    )
)
@settings(max_examples=20, deadline=None)
def test_valid_sources_property(spark, sources):
    df = spark.createDataFrame(
        [(source,) for source in sources],
        ["source"],
    )

    actual = [
        row.invalid
        for row in df.select(
            valid_sources_condition().alias("invalid")
        ).collect()
    ]

    expected = [
        source not in ("hospital_a", "hospital_b", "hospital_c")
        for source in sources
    ]

    assert actual == expected

REQUIRED_FIELDS_SCHEMA = StructType([
    StructField("claim_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("provider_id", StringType(), True),
    StructField("service_date", DateType(), True),
    StructField("procedure_code", StringType(), True),
    StructField("billed_amount", DecimalType(12, 2), True),
    StructField("status", StringType(), True),
    StructField("source", StringType(), True),
])

REQUIRED_FIELD_TYPES = {
    "claim_id": StringType(),
    "patient_id": StringType(),
    "provider_id": StringType(),
    "service_date": DateType(),
    "procedure_code": StringType(),
    "billed_amount": DecimalType(12, 2),
    "status": StringType(),
    "source": StringType(),
}

@given(
    field=st.sampled_from(REQUIRED_FIELDS),
    blank=st.booleans(),
)
@settings(max_examples=20, deadline=None)
def test_missing_required_fields_property(spark, field, blank):
    values = {
        "claim_id": "CLM001",
        "patient_id": "PAT001",
        "provider_id": "PROV001",
        "service_date": date(2026, 1, 1),
        "procedure_code": "PROC001",
        "billed_amount": Decimal("100.00"),
        "status": "Approved",
        "source": "hospital_a",
    }

    if isinstance(REQUIRED_FIELD_TYPES[field], StringType) and blank:
        values[field] = "   "
    else:
        values[field] = None

    df = spark.createDataFrame([values], schema=REQUIRED_FIELDS_SCHEMA)

    assert df.filter(
        missing_required_fields_condition(df)
    ).count() == 1

VALIDATION_SCHEMA = StructType([
    StructField("test_id", StringType(), False),
    StructField("claim_id", StringType(), False),
    StructField("patient_id", StringType(), False),
    StructField("provider_id", StringType(), False),
    StructField("service_date", DateType(), False),
    StructField("procedure_code", StringType(), False),
    StructField("billed_amount", DecimalType(12, 2), False),
    StructField("approved_amount", DecimalType(12, 2), True),
    StructField("status", StringType(), False),
    StructField("source", StringType(), False),
])

@given(
    claims=st.lists(
        st.fixed_dictionaries({
            "claim_id": st.sampled_from(["CLM001", "CLM002", "CLM003"]),
            "billed_amount": st.decimals(
                min_value=Decimal("-100.00"),
                max_value=Decimal("1000.00"),
                places=2,
            ),
            "approved_amount": st.one_of(
                st.none(),
                st.decimals(
                    min_value=Decimal("-100.00"),
                    max_value=Decimal("1200.00"),
                    places=2,
                ),
            ),
            "status": st.sampled_from([
                "Pending", "Approved", "Denied", "Unknown"
            ]),
            "source": st.sampled_from([
                "hospital_a", "hospital_b", "hospital_c", "invalid"
            ]),
        }),
        min_size=1,
        max_size=30,
    )
)
@settings(max_examples=20, deadline=None)
def test_validate_claims_property(spark, claims):
    rows = []

    for index, claim in enumerate(claims):
        rows.append({
            **claim,
            "test_id": str(index),
            "patient_id": "PAT001",
            "provider_id": "PROV001",
            "service_date": date(2026, 1, 1),
            "procedure_code": "PROC001",
        })

    df = spark.createDataFrame(rows, schema=VALIDATION_SCHEMA)
    valid_claims, invalid_claims = validate_claims(df)

    duplicate_ids = {
        claim_id
        for claim_id, count in Counter(
            claim["claim_id"] for claim in claims
        ).items()
        if count > 1
    }

    expected_reasons = {}

    for index, claim in enumerate(claims):
        reasons = []

        billed = claim["billed_amount"]
        approved = claim["approved_amount"]
        status = claim["status"]

        if billed < 0 or (
            approved is not None
            and (approved < 0 or approved > billed)
        ):
            reasons.append("invalid_monetary_values")

        if (
            status not in ("Pending", "Approved", "Denied")
            or (status == "Denied" and approved != Decimal("0.00"))
            or (status == "Pending" and approved is not None)
            or (status == "Approved" and approved is None)
        ):
            reasons.append("invalid_status")

        if claim["source"] not in (
            "hospital_a", "hospital_b", "hospital_c"
        ):
            reasons.append("invalid_source")

        if claim["claim_id"] in duplicate_ids:
            reasons.append("duplicate_claim_id")

        expected_reasons[str(index)] = reasons

    actual_valid_ids = {
        row.test_id for row in valid_claims.select("test_id").collect()
    }

    actual_invalid_reasons = {
        row.test_id: set(row.rejection_reasons)
        for row in invalid_claims.select(
            "test_id", "rejection_reasons"
        ).collect()
    }

    expected_valid_ids = {
        test_id
        for test_id, reasons in expected_reasons.items()
        if not reasons
    }

    expected_invalid_reasons = {
        test_id: set(reasons)
        for test_id, reasons in expected_reasons.items()
        if reasons
    }

    assert actual_valid_ids == expected_valid_ids
    assert actual_invalid_reasons == expected_invalid_reasons