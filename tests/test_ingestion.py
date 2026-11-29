from pathlib import Path

from pyspark.sql import SparkSession
from healthcare_pipeline.ingestion import load_hospital_a_claims

def test_load_hospital_a_claims():
    project_root = Path(__file__).resolve().parent.parent
    claims_path = project_root / "data" / "raw" / "hospital_a" / "claims.csv"

    spark = (
        SparkSession.builder
        .appName("TestHospitalAIngestion")
        .master("local[1]")
        .getOrCreate()
    )

    try:
        df = load_hospital_a_claims(spark, str(claims_path))

        assert df.count() == 2
        assert df.columns[-1] == "source"

        sources = [row["source"] for row in df.select("source").distinct().collect()]
        assert sources == ["hospital_a"]

        assert df.schema["service_date"].dataType.typeName() == "date"
        assert df.schema["billed_amount"].dataType.typeName() == "decimal"

    finally:
        spark.stop()