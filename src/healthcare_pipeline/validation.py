from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, array, filter, lit, when
from pyspark.sql.types import StringType

REQUIRED_FIELDS = [
    "claim_id",
    "patient_id",
    "provider_id",
    "service_date",
    "procedure_code",
    "billed_amount",
    "status",
    "source",
]


def missing_required_fields_condition(df: DataFrame):
    condition = None

    for field in REQUIRED_FIELDS:
        field_condition = col(field).isNull()

        if isinstance(df.schema[field].dataType, StringType):
            field_condition = field_condition | (trim(col(field)) == "")

        if condition is None:
            condition = field_condition
        else:
            condition = condition | field_condition
    return condition

def monetary_constraints_condition():
    condition = col("billed_amount") < 0

    approved_amount_present = col("approved_amount").isNotNull()

    approved_amount_invalid = (
        (col("approved_amount") < 0)
        | (col("approved_amount") > col("billed_amount"))
    )

    condition = condition | (
        approved_amount_present & approved_amount_invalid
    )

    return condition

def status_constraints_condition():
    status = col("status")
    condition = ~status.isin("Pending", "Approved", "Denied")

    condition = condition | (
        ((status ==  "Denied") & (col("approved_amount").isNull() | (col("approved_amount") != 0.00)))
        | ((status == "Pending") & col("approved_amount").isNotNull())
        | ((status == "Approved") & col("approved_amount").isNull())
    )

    return condition

def valid_sources_condition():
    return ~col("source").isin("hospital_a", "hospital_b", "hospital_c")

def find_duplicate_claim_ids(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("claim_id")
        .count()
        .filter(col("count") > 1)
        .select("claim_id")
    )

def validate_claims(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    duplicate_ids = find_duplicate_claim_ids(df).withColumn(
        "is_duplicate", lit(True)
    )

    df = df.join(duplicate_ids, on="claim_id", how="left")
    conditions = [
        (missing_required_fields_condition(df), "missing_required_fields"),
        (monetary_constraints_condition(), "invalid_monetary_values"),
        (status_constraints_condition(), "invalid_status"),
        (valid_sources_condition(), "invalid_source"),
        (col("is_duplicate").isNotNull(), "duplicate_claim_id")
    ]
    invalid_condition, reasons = combine_conditions(conditions)
    invalid_claims = (
        df.filter(invalid_condition)
        .withColumn("rejection_reasons", reasons)
        .drop("is_duplicate")
    )
    valid_claims = df.filter(~invalid_condition).drop("is_duplicate")

    return valid_claims, invalid_claims


def combine_conditions(conditions):
    invalid_condition = None
    reason_expressions = []

    for condition, reason in conditions:
        if invalid_condition is None:
            invalid_condition = condition
        else:
            invalid_condition = invalid_condition | condition

        reason_expressions.append(
            when(condition, lit(reason))
        )

    reasons = array(*reason_expressions)

    reasons = filter(
        reasons,
        lambda reason: reason.isNotNull()
    )

    return invalid_condition, reasons