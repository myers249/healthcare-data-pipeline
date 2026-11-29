from pathlib import Path

from pyspark.sql import SparkSession
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import DataFrame

from healthcare_pipeline.ingestion import load_hospital_a_claims
from healthcare_pipeline.validation import validate_claims
from healthcare_pipeline.transformations import generate_gold
PROJECT_ROOT = Path(__file__).resolve().parents[2]

def create_staging_directory(run_id: str) -> Path:
    staging_dir = (
        PROJECT_ROOT
        / "data"
        / "processed"
        / "staging"
        / run_id
    )

    staging_dir.mkdir(parents=True, exist_ok=False)

    return staging_dir

def write_silver(
        valid_claims: DataFrame,
        invalid_claims: DataFrame,
        staging_dir: Path,
) -> None:
    silver_dir = staging_dir / "silver"

    valid_claims.write.mode("errorifexists").parquet(
        str(silver_dir / "valid_claims")
    )

    invalid_claims.write.mode("errorifexists").parquet(
        str(silver_dir / "rejected_claims")
    )

def write_gold(gold_datasets: dict[str, DataFrame], staging_dir: Path):
    gold_dir = staging_dir / "gold"

    for name, df in gold_datasets.items():
        df.write.mode("errorifexists").parquet(str(gold_dir / name))

def generate_run_id() -> str:
    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )
    unique_id = uuid4().hex[:8]

    return f"{timestamp}_{unique_id}"

def run_pipeline(spark: SparkSession, claims_path: str) -> str:
    run_id = generate_run_id()
    staging_dir = create_staging_directory(run_id)

    try:
        claims = load_hospital_a_claims(spark, claims_path)

        valid_claims, invalid_claims = validate_claims(claims)

        write_silver(valid_claims, invalid_claims, staging_dir)

        gold_datasets = generate_gold(valid_claims)
        write_gold(gold_datasets, staging_dir)

        (staging_dir / "_SUCCESS").touch()

    except Exception as exc:
        (staging_dir / "_FAILED").write_text(
            f"{type(exc).__name__}: {exc}\n"
        )
        raise
    return run_id

spark = (
    SparkSession.builder
    .appName("HealthcareDataPiepline")
    .master("local[*]")
    .getOrCreate()
)

claims_path = PROJECT_ROOT / "data" / "raw" / "hospital_a" / "claims_complete.csv"
run_pipeline(spark, str(claims_path))