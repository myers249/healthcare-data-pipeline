from pathlib import Path

from healthcare_pipeline.pipeline import run_pipeline

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CLAIMS_PATH = PROJECT_ROOT / "data" / "raw" / "hospital_a" / "claims_complete.csv"
from pathlib import Path

import pytest

from healthcare_pipeline.pipeline import run_pipeline


PROJECT_ROOT = Path(__file__).resolve().parent.parent
HOSPITAL_A_DIR = PROJECT_ROOT / "data" / "raw" / "hospital_a"


@pytest.mark.parametrize(
    "filename, expected_valid, expected_rejected",
    [
        ("claims.csv", 2, 0),
        ("claims_002.csv", 25, 0),
        ("claims_003.csv", 30, 0),
        ("claims_004.csv", 15, 10),
    ],
)
def test_pipeline_outputs(
    spark, filename, expected_valid, expected_rejected
):
    claims_path = HOSPITAL_A_DIR / filename

    run_id = run_pipeline(spark, str(claims_path))

    staging_dir = (
        PROJECT_ROOT / "data" / "processed" / "staging" / run_id
    )
    silver_dir = staging_dir / "silver"
    gold_dir = staging_dir / "gold"

    valid_claims = spark.read.parquet(
        str(silver_dir / "valid_claims")
    )
    rejected_claims = spark.read.parquet(
        str(silver_dir / "rejected_claims")
    )

    assert valid_claims.count() == expected_valid
    assert rejected_claims.count() == expected_rejected
    assert valid_claims.count() + rejected_claims.count() == (
        expected_valid + expected_rejected
    )

    assert "claim_id" in valid_claims.columns
    assert "rejection_reasons" in rejected_claims.columns

    provider_df = spark.read.parquet(
        str(gold_dir / "provider_performance")
    )
    monthly_df = spark.read.parquet(
        str(gold_dir / "monthly_claims")
    )
    procedure_df = spark.read.parquet(
        str(gold_dir / "procedure_analytics")
    )

    assert provider_df.count() > 0
    assert monthly_df.count() > 0
    assert procedure_df.count() > 0

    assert "approval_rate" in provider_df.columns
    assert "approved_amount_ratio" in provider_df.columns
    assert "approval_rate" in monthly_df.columns
    assert "approved_amount_ratio" in monthly_df.columns
    assert "average_billed_amount" in procedure_df.columns
    assert "average_approved_amount" in procedure_df.columns

    assert (staging_dir / "_SUCCESS").exists()