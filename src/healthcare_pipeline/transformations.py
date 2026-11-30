from pyspark.sql import DataFrame, GroupedData
from pyspark.sql.functions import (
    avg,
    count,
    month,
    sum,
    year,
    col,
    when
)

def claim_metrics(grouped_claims: GroupedData, additional_metrics=()) -> DataFrame:
    return (
        grouped_claims
        .agg(
            count("*").alias("total_claims"),
            count(
                when(col("status") == "Approved", 1)
            ).alias("approved_claims"),
            count(
                when(col("status") == "Denied", 1)
            ).alias("denied_claims"),
            count(
                when(col("status").isin("Approved", "Denied"), 1)
            ).alias("resolved_claims"),
            sum("billed_amount").alias("total_billed"),
            sum(
                when(col("status").isin("Approved", "Denied"), col("billed_amount"))
            ).alias("total_resolved_billed"),
            sum(
                when(col("status").isin("Approved", "Denied"),
                     col("approved_amount"))
            ).alias("total_approved_amount"),
            *additional_metrics
        )
        .withColumn(
            "approval_rate",
            when(
                col("resolved_claims") > 0,
                col("approved_claims") / col("resolved_claims")
            )
        )
        .withColumn(
            "approved_amount_ratio",
            when(
                col("total_billed") > 0,
                col("total_approved_amount") / col("total_resolved_billed")
            )
        )
    )

def provider_performance(valid_claims: DataFrame) -> DataFrame:
    return claim_metrics(valid_claims.groupBy("provider_id"))

def monthly_claims(valid_claims: DataFrame) -> DataFrame:
    return claim_metrics(
        valid_claims
        .withColumn("year", year("service_date"))
        .withColumn("month", month("service_date"))
        .groupBy("year", "month")
    ).orderBy("year", "month")

def procedure_analytics(valid_claims: DataFrame) -> DataFrame:
    return (
        claim_metrics(
            valid_claims.groupBy("procedure_code"),
            additional_metrics=(
                avg("billed_amount").alias("average_billed_amount"),
                avg("approved_amount").alias("average_approved_amount")
            )
        )
    )

def regional_analytics(valid_claims: DataFrame, patients: DataFrame) -> DataFrame:
    return claim_metrics(
        valid_claims.join(
            patients.select("patient_id", "region"),
            on="patient_id",
            how="inner"
        )
        .groupBy("region"),
        additional_metrics=(
            avg("billed_amount").alias("average_billed_amount"),
        )
    )

def generate_gold(valid_claims: DataFrame) -> dict[str, DataFrame]:
    return {
        "provider_performance": provider_performance(valid_claims),
        "monthly_claims": monthly_claims(valid_claims),
        "procedure_analytics": procedure_analytics(valid_claims)
    }