from datetime import date
from pytest import approx

from healthcare_pipeline.transformations import *

def test_provider_performance(spark):
    claims = spark.createDataFrame(
        [
            ("P001", "Approved", 100.0, 80.0),
            ("P001", "Approved", 200.0, 150.0),
            ("P001", "Denied", 100.0, 0.0),
            ("P001", "Pending", 100.0, None),
            ("P002", "Denied", 200.0, 0.0),
            ("P002", "Pending", 100.0, None)
        ],
        ["provider_id", "status", "billed_amount", "approved_amount"]
    )
    result = provider_performance(claims)
    rows = {
        row.provider_id: row
        for row in result.collect()
    }

    assert rows["P001"].total_claims == 4
    assert rows["P001"].approved_claims == 2
    assert rows["P001"].denied_claims == 1
    assert rows["P001"].resolved_claims == 3
    assert rows["P001"].total_billed == 500.0
    assert rows["P001"].total_approved == 230.0
    assert rows["P001"].approval_rate == approx(2/3)
    assert rows["P001"].approved_amount_ratio == approx(0.46)

    assert rows["P002"].total_claims == 2
    assert rows["P002"].approved_claims == 0
    assert rows["P002"].denied_claims == 1
    assert rows["P002"].resolved_claims == 1
    assert rows["P002"].total_billed == 300.0
    assert rows["P002"].total_approved == 0.0
    assert rows["P002"].approval_rate == approx(0.0)
    assert rows["P002"].approved_amount_ratio == 0.0

def test_monthly_claims(spark):
    claims = spark.createDataFrame(
        [
            (date(2025, 1, 15), "Approved", 100.0, 80.0),
            (date(2025, 1, 20), "Denied", 200.0, 0.0),
            (date(2025, 1, 25), "Pending", 100.0, None),
            (date(2025, 2, 3), "Approved", 200.0, 150.0),
            (date(2026, 1, 10), "Approved", 300.0, 250.0)
        ],
        ["service_date", "status", "billed_amount", "approved_amount"]
    )

    result = monthly_claims(claims)
    rows = result.collect()
    rows_by_month = {(row.year, row.month): row
            for row in rows}

    jan_2025 = rows_by_month[(2025, 1)]
    feb_2025 = rows_by_month[(2025, 2)]
    jan_2026 = rows_by_month[(2026, 1)]

    assert jan_2025.total_claims == 3
    assert jan_2025.approved_claims == 1
    assert jan_2025.denied_claims == 1
    assert jan_2025.resolved_claims == 2
    assert jan_2025.total_billed == 400.0
    assert jan_2025.total_approved == 80.0
    assert jan_2025.approval_rate == 0.5
    assert jan_2025.approved_amount_ratio == 0.2

    assert feb_2025.total_claims == 1
    assert feb_2025.approved_claims == 1
    assert feb_2025.denied_claims == 0
    assert feb_2025.resolved_claims == 1
    assert feb_2025.total_billed == 200.0
    assert feb_2025.total_approved == 150.0
    assert feb_2025.approval_rate == 1.0
    assert feb_2025.approved_amount_ratio == 0.75

    assert jan_2026.total_claims == 1
    assert jan_2026.approved_claims == 1
    assert jan_2026.denied_claims == 0
    assert jan_2026.resolved_claims == 1
    assert jan_2026.total_billed == 300.0
    assert jan_2026.total_approved == 250.0
    assert jan_2026.approval_rate == 1.0
    assert jan_2026.approved_amount_ratio == approx(250 / 300)


def test_procedure_analytics(spark):
    claims = spark.createDataFrame(
        [
            ("PROC001", "Approved", 100.0, 80.0),
            ("PROC001", "Approved", 200.0, 150.0),
            ("PROC001", "Denied", 100.0, 0.0),
            ("PROC001", "Pending", 100.0, None),
            ("PROC002", "Denied", 200.0, 0.0),
            ("PROC002", "Pending", 100.0, None),
        ],
        ["procedure_code", "status", "billed_amount", "approved_amount"],
    )

    result = procedure_analytics(claims)
    rows = {row.procedure_code: row
            for row in result.collect()}

    proc001 = rows["PROC001"]

    assert proc001.total_claims == 4
    assert proc001.approved_claims == 2
    assert proc001.denied_claims == 1
    assert proc001.resolved_claims == 3
    assert proc001.total_billed == 500.0
    assert proc001.total_approved == 230.0
    assert proc001.approval_rate == approx(2 / 3)
    assert proc001.approved_amount_ratio == approx(0.46)
    assert proc001.average_billed_amount == approx(125.0)
    assert proc001.average_approved_amount == approx(230 / 3)

    proc002 = rows["PROC002"]

    assert proc002.total_claims == 2
    assert proc002.approved_claims == 0
    assert proc002.denied_claims == 1
    assert proc002.resolved_claims == 1
    assert proc002.total_billed == 300.0
    assert proc002.total_approved == 0.0
    assert proc002.approval_rate == 0.0
    assert proc002.approved_amount_ratio == 0.0
    assert proc002.average_billed_amount == approx(150.0)
    assert proc002.average_approved_amount == 0.0

def test_regional_analytics(spark):
    claims = spark.createDataFrame(
        [
            ("C001", "P001", "Approved", 100.0, 80.0),
            ("C002", "P001", "Denied", 200.0, 0.0),
            ("C003", "P002", "Approved", 300.0, 250.0),
            ("C004", "P003", "Pending", 100.0, None),
            ("C005", "P003", "Denied", 200.0, 0.0),
        ],
        ["claim_id", "patient_id", "status", "billed_amount", "approved_amount"],
    )

    patients = spark.createDataFrame(
        [
            ("P001", "North"),
            ("P002", "South"),
            ("P003", "North"),
        ],
        ["patient_id", "region"],
    )

    result = regional_analytics(claims, patients)
    rows = {row.region: row for row in result.collect()}

    north = rows["North"]

    assert north.total_claims == 4
    assert north.approved_claims == 1
    assert north.denied_claims == 2
    assert north.resolved_claims == 3
    assert north.total_billed == 600.0
    assert north.total_approved == 80.0
    assert north.approval_rate == approx(1 / 3)
    assert north.approved_amount_ratio == approx(80 / 600)
    assert north.average_billed_amount == approx(150.0)

    south = rows["South"]

    assert south.total_claims == 1
    assert south.approved_claims == 1
    assert south.denied_claims == 0
    assert south.resolved_claims == 1
    assert south.total_billed == 300.0
    assert south.total_approved == 250.0
    assert south.approval_rate == 1.0
    assert south.approved_amount_ratio == approx(250 / 300)
    assert south.average_billed_amount == 300.0