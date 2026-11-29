from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DecimalType,
)

claims_schema = StructType([
    StructField("claim_id", StringType(), nullable=False),
    StructField("patient_id", StringType(), nullable=False),
    StructField("provider_id", StringType(), nullable=False),
    StructField("service_date", DateType(), nullable=False),
    StructField("procedure_code", StringType(), nullable=False),
    StructField("diagnosis_code", StringType(), nullable=True),
    StructField("billed_amount", DecimalType(12, 2), nullable=False),
    StructField("approved_amount", DecimalType(12, 2), nullable=True),
    StructField("status", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
])

patients_schema = StructType([
    StructField("patient_id", StringType(), nullable=False),
    StructField("region", StringType(), nullable=False),
    StructField("insurance_plan", StringType(), nullable=False),
    StructField("date_of_birth", DateType(), nullable=False),
])

providers_schema = StructType([
    StructField("provider_id", StringType(), nullable=False),
    StructField("name", StringType(), nullable=False),
    StructField("region", StringType(), nullable=False),
    StructField("provider_type", StringType(), nullable=False),
])

