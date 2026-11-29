from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit
from healthcare_pipeline.schemas import claims_schema

def load_claims(spark: SparkSession, path: str) -> DataFrame:
    df = (
        spark.read
        .option("header", True)
        .schema(claims_schema)
        .csv(path)
    )
    return df

def load_hospital_a_claims(spark: SparkSession, path: str) -> DataFrame:
    df = load_claims(spark, path)
    df = df.withColumn("source", lit("hospital_a"))

    return df