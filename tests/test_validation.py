from pathlib import Path

from healthcare_pipeline.ingestion import load_hospital_a_claims, load_claims
from healthcare_pipeline.validation import *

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