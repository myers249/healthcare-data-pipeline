import pytest
from pathlib import Path
import csv
import tempfile
from datetime import date
from decimal import Decimal
from pyspark.sql import SparkSession
from healthcare_pipeline.ingestion import load_hospital_a_claims, load_claims
from hypothesis import given, settings, strategies as st
from healthcare_pipeline.schemas import claims_schema


@pytest.mark.parametrize(
    "filename, expected_count",
    [
        ("claims.csv", 2),
        ("claims_002.csv", 25),
        ("claims_003.csv", 30),
        ("claims_004.csv", 25),
    ],
)
def test_load_hospital_a_claims(spark, filename, expected_count):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = (
        project_root / "data" / "raw" / "hospital_a" / filename
    )

    df = load_hospital_a_claims(spark, str(claims_path))

    assert df.count() == expected_count
    assert df.columns == claims_schema.fieldNames()

    sources = [
        row["source"]
        for row in df.select("source").distinct().collect()
    ]
    assert sources == ["hospital_a"]

    assert df.schema["service_date"].dataType.typeName() == "date"
    assert df.schema["billed_amount"].dataType.typeName() == "decimal"


def test_load_claims_empty_file(spark, tmp_path):
    path = tmp_path / "claims.csv"

    with open(path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(claims_schema.fieldNames())

    df = load_claims(spark, str(path))

    assert df.count() == 0
    assert df.columns == claims_schema.fieldNames()

    assert [
        field.dataType for field in df.schema.fields
    ] == [
        field.dataType for field in claims_schema.fields
    ]
@st.composite
def claims_data(draw):
    count = draw(st.integers(min_value=1, max_value=20))

    claims = []

    for i in range(count):
        claims.append({
            "claim_id": f"CLM{i}",
            "patient_id": f"PAT{i}",
            "provider_id": f"PROV{i}",
            "service_date": draw(st.dates(
                min_value=date(2020, 1, 1),
                max_value=date(2026, 12, 31),
            )),
            "procedure_code": f"PROC{i}",
            "diagnosis_code": f"DIAG{i}",
            "billed_amount": draw(st.decimals(
                min_value=Decimal("0.01"),
                max_value=Decimal("10000.00"),
                places=2,
            )),
            "approved_amount": draw(st.decimals(
                min_value=Decimal("0.00"),
                max_value=Decimal("10000.00"),
                places=2,
            )),
            "status": draw(st.sampled_from([
                "Pending", "Approved", "Denied"
            ])),
            "source": draw(st.sampled_from([
                "hospital_a", "hospital_b", "hospital_c", "unknown"
            ])),
        })

    return claims


def write_claims_csv(path, claims):
    with open(path, "w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=claims_schema.fieldNames())
        writer.writeheader()

        for claim in claims:
            writer.writerow({
                key: value.isoformat() if isinstance(value, date)
                else str(value)
                for key, value in claim.items()
            })

@given(claims=claims_data())
@settings(max_examples=10, deadline=None)
def test_load_claims_property(spark, claims):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "claims.csv"
        write_claims_csv(path, claims)

        df = load_claims(spark, str(path))

        actual = {
            row.claim_id: row.asDict()
            for row in df.collect()
        }

        expected = {
            claim["claim_id"]: claim
            for claim in claims
        }

        assert actual == expected

@given(claims=claims_data())
@settings(max_examples=10, deadline=None)
def test_load_hospital_a_claims_property(spark, claims):
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "claims.csv"
        write_claims_csv(path, claims)

        df = load_hospital_a_claims(spark, str(path))

        actual = {
            row.claim_id: row.asDict()
            for row in df.collect()
        }

        expected = {
            claim["claim_id"]: {
                **claim,
                "source": "hospital_a",
            }
            for claim in claims
        }

        assert actual == expected
