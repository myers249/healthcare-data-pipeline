import pytest
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import calendar

from pytest import approx
from hypothesis import settings, given, strategies as st
from healthcare_pipeline.ingestion import load_hospital_a_claims
from healthcare_pipeline.validation import validate_claims

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
    DateType
)

from healthcare_pipeline.transformations import (
    provider_performance,
    monthly_claims,
    procedure_analytics,
    regional_analytics,
    generate_gold
)


CLAIMS_SCHEMA = StructType([
    StructField("provider_id", StringType(), False),
    StructField("service_date", DateType(), False),
    StructField("status", StringType(), False),
    StructField("billed_amount", DecimalType(12, 2), False),
    StructField("approved_amount", DecimalType(12, 2), True),
])


def test_provider_performance(spark):
    claims = spark.createDataFrame(
        [
            ("P001", "Approved", 100.0, 80.0),
            ("P001", "Approved", 200.0, 150.0),
            ("P001", "Denied", 100.0, 0.0),
            ("P001", "Pending", 100.0, None),
            ("P002", "Denied", 200.0, 0.0),
            ("P002", "Pending", 100.0, None),
        ],
        ["provider_id", "status", "billed_amount", "approved_amount"],
    )

    result = provider_performance(claims)
    rows = {row.provider_id: row for row in result.collect()}

    assert rows["P001"].total_claims == 4
    assert rows["P001"].approved_claims == 2
    assert rows["P001"].denied_claims == 1
    assert rows["P001"].resolved_claims == 3
    assert rows["P001"].total_billed == 500.0
    assert rows["P001"].total_resolved_billed == 400.0
    assert rows["P001"].total_approved_amount == 230.0
    assert rows["P001"].approval_rate == approx(2 / 3)
    assert rows["P001"].approved_amount_ratio == approx(230 / 400)

    assert rows["P002"].total_claims == 2
    assert rows["P002"].approved_claims == 0
    assert rows["P002"].denied_claims == 1
    assert rows["P002"].resolved_claims == 1
    assert rows["P002"].total_billed == 300.0
    assert rows["P002"].total_resolved_billed == 200.0
    assert rows["P002"].total_approved_amount == 0.0
    assert rows["P002"].approval_rate == 0.0
    assert rows["P002"].approved_amount_ratio == 0.0


def test_provider_performance_all_pending(spark):
    claims = spark.createDataFrame(
        [
            ("P001", date(2025, 1, 10), "Pending", Decimal("100.00"), None),
            ("P001", date(2025, 1, 15), "Pending", Decimal("200.00"), None),
        ],
        schema=CLAIMS_SCHEMA,
    )

    result = provider_performance(claims).first()

    assert result.total_claims == 2
    assert result.resolved_claims == 0
    assert result.total_billed == Decimal("300.00")
    assert result.total_resolved_billed is None
    assert result.total_approved_amount is None
    assert result.approval_rate is None
    assert result.approved_amount_ratio is None


def test_monthly_claims(spark):
    claims = spark.createDataFrame(
        [
            (date(2025, 1, 15), "Approved", 100.0, 80.0),
            (date(2025, 1, 20), "Denied", 200.0, 0.0),
            (date(2025, 1, 25), "Pending", 100.0, None),
            (date(2025, 2, 3), "Approved", 200.0, 150.0),
            (date(2026, 1, 10), "Approved", 300.0, 250.0),
        ],
        ["service_date", "status", "billed_amount", "approved_amount"],
    )

    result = monthly_claims(claims)
    rows_by_month = {
        (row.year, row.month): row
        for row in result.collect()
    }

    jan_2025 = rows_by_month[(2025, 1)]
    feb_2025 = rows_by_month[(2025, 2)]
    jan_2026 = rows_by_month[(2026, 1)]

    assert jan_2025.total_claims == 3
    assert jan_2025.approved_claims == 1
    assert jan_2025.denied_claims == 1
    assert jan_2025.resolved_claims == 2
    assert jan_2025.total_billed == 400.0
    assert jan_2025.total_resolved_billed == 300.0
    assert jan_2025.total_approved_amount == 80.0
    assert jan_2025.approval_rate == 0.5
    assert jan_2025.approved_amount_ratio == approx(80 / 300)

    assert feb_2025.total_claims == 1
    assert feb_2025.approved_claims == 1
    assert feb_2025.denied_claims == 0
    assert feb_2025.resolved_claims == 1
    assert feb_2025.total_billed == 200.0
    assert feb_2025.total_resolved_billed == 200.0
    assert feb_2025.total_approved_amount == 150.0
    assert feb_2025.approval_rate == 1.0
    assert feb_2025.approved_amount_ratio == 0.75

    assert jan_2026.total_claims == 1
    assert jan_2026.approved_claims == 1
    assert jan_2026.denied_claims == 0
    assert jan_2026.resolved_claims == 1
    assert jan_2026.total_billed == 300.0
    assert jan_2026.total_resolved_billed == 300.0
    assert jan_2026.total_approved_amount == 250.0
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
    rows = {row.procedure_code: row for row in result.collect()}

    proc001 = rows["PROC001"]

    assert proc001.total_claims == 4
    assert proc001.approved_claims == 2
    assert proc001.denied_claims == 1
    assert proc001.resolved_claims == 3
    assert proc001.total_billed == 500.0
    assert proc001.total_resolved_billed == 400.0
    assert proc001.total_approved_amount == 230.0
    assert proc001.approval_rate == approx(2 / 3)
    assert proc001.approved_amount_ratio == approx(230 / 400)
    assert proc001.average_billed_amount == approx(125.0)
    assert proc001.average_approved_amount == approx(230 / 3)

    proc002 = rows["PROC002"]

    assert proc002.total_claims == 2
    assert proc002.approved_claims == 0
    assert proc002.denied_claims == 1
    assert proc002.resolved_claims == 1
    assert proc002.total_billed == 300.0
    assert proc002.total_resolved_billed == 200.0
    assert proc002.total_approved_amount == 0.0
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
        [
            "claim_id",
            "patient_id",
            "status",
            "billed_amount",
            "approved_amount",
        ],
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
    assert north.total_resolved_billed == 500.0
    assert north.total_approved_amount == 80.0
    assert north.approval_rate == approx(1 / 3)
    assert north.approved_amount_ratio == approx(80 / 500)
    assert north.average_billed_amount == approx(150.0)

    south = rows["South"]

    assert south.total_claims == 1
    assert south.approved_claims == 1
    assert south.denied_claims == 0
    assert south.resolved_claims == 1
    assert south.total_billed == 300.0
    assert south.total_resolved_billed == 300.0
    assert south.total_approved_amount == 250.0
    assert south.approval_rate == 1.0
    assert south.approved_amount_ratio == approx(250 / 300)
    assert south.average_billed_amount == 300.0

def test_regional_analytics_excludes_patients_without_claims(spark):
    claims_df = spark.createDataFrame(
        [
            ("PAT001", "Approved", Decimal("100.00"), Decimal("80.00")),
        ],
        schema=REGIONAL_CLAIMS_SCHEMA,
    )

    patients_df = spark.createDataFrame(
        [
            ("PAT001", "North"),
            ("PAT002", "South"),
            ("PAT003", "East"),
        ],
        schema=PATIENTS_SCHEMA,
    )

    rows = regional_analytics(claims_df, patients_df).collect()

    assert len(rows) == 1
    assert rows[0].region == "North"
    assert rows[0].total_claims == 1

def test_generate_gold(spark):
    claims = [
        {
            "provider_id": "PROV001",
            "procedure_code": "PROC001",
            "service_date": date(2026, 1, 15),
            "status": "Approved",
            "billed_amount": Decimal("100.00"),
            "approved_amount": Decimal("80.00"),
        },
        {
            "provider_id": "PROV001",
            "procedure_code": "PROC002",
            "service_date": date(2026, 1, 20),
            "status": "Denied",
            "billed_amount": Decimal("200.00"),
            "approved_amount": Decimal("0.00"),
        },
        {
            "provider_id": "PROV002",
            "procedure_code": "PROC001",
            "service_date": date(2026, 2, 10),
            "status": "Pending",
            "billed_amount": Decimal("150.00"),
            "approved_amount": None,
        },
    ]

    schema = StructType([
        StructField("provider_id", StringType(), False),
        StructField("procedure_code", StringType(), False),
        StructField("service_date", DateType(), False),
        StructField("status", StringType(), False),
        StructField("billed_amount", DecimalType(12, 2), False),
        StructField("approved_amount", DecimalType(12, 2), True),
    ])

    df = spark.createDataFrame(claims, schema=schema)

    gold = generate_gold(df)

    assert set(gold.keys()) == {
        "provider_performance",
        "monthly_claims",
        "procedure_analytics",
    }

    assert gold["provider_performance"].count() == 2
    assert gold["monthly_claims"].count() == 2
    assert gold["procedure_analytics"].count() == 2

    provider_rows = {
        row.provider_id: row
        for row in gold["provider_performance"].collect()
    }

    assert provider_rows["PROV001"].total_claims == 2
    assert provider_rows["PROV002"].total_claims == 1

    monthly_rows = {
        (row.year, row.month): row
        for row in gold["monthly_claims"].collect()
    }

    assert monthly_rows[(2026, 1)].total_claims == 2
    assert monthly_rows[(2026, 2)].total_claims == 1

    procedure_rows = {
        row.procedure_code: row
        for row in gold["procedure_analytics"].collect()
    }

    assert procedure_rows["PROC001"].total_claims == 2
    assert procedure_rows["PROC002"].total_claims == 1


@st.composite
def valid_claims(draw):
    provider_id = draw(st.sampled_from(["P001", "P002", "P003"]))
    status = draw(st.sampled_from(["Approved", "Denied", "Pending"]))

    billed_amount = draw(
        st.decimals(
            min_value=Decimal("1.00"),
            max_value=Decimal("1000.00"),
            places=2,
        )
    )

    if status == "Approved":
        approved_amount = draw(
            st.decimals(
                min_value=Decimal("0.00"),
                max_value=billed_amount,
                places=2,
            )
        )
    elif status == "Denied":
        approved_amount = Decimal("0.00")
    else:
        approved_amount = None

    service_date = draw(
        st.dates(
            min_value=date(2020, 1, 1),
            max_value=date(2026, 12, 31),
        )
    )

    return {
        "provider_id": provider_id,
        "service_date": service_date,
        "status": status,
        "billed_amount": billed_amount,
        "approved_amount": approved_amount,
    }

@st.composite
def monthly_claim_datasets(draw):
    year = draw(st.integers(min_value=2020, max_value=2026))
    month = draw(st.integers(min_value=1, max_value=12))

    last_day = calendar.monthrange(year, month)[1]

    claims = draw(
        st.lists(valid_claims(), min_size=2, max_size=100)
    )

    for claim in claims:
        claim["service_date"] = draw(
            st.dates(
                min_value=date(year, month, 1),
                max_value=date(year, month, last_day),
            )
        )

    return claims

@st.composite
def multi_month_claim_datasets(draw):
    months = draw(
        st.lists(
            st.tuples(
                st.integers(min_value=2020, max_value=2026),
                st.integers(min_value=1, max_value=12),
            ),
            min_size=2,
            max_size=6,
            unique=True,
        )
    )

    claims = []
    for year, month in months:
        last_day = calendar.monthrange(year, month)[1]
        month_claims = draw(
            st.lists(valid_claims(), min_size=1, max_size=20)
        )
        for claim in month_claims:
            claim["service_date"] = draw(
                st.dates(
                    min_value=date(year, month, 1),
                    max_value=date(year, month, last_day),
                )
            )
        claims.extend(month_claims)

    return claims

@st.composite
def procedure_claim_datasets(draw):
    claims = draw(st.lists(valid_claims(), min_size=1, max_size=100))

    for claim in claims:
        claim["procedure_code"] = draw(
            st.sampled_from(["PROC001", "PROC002", "PROC003"])
        )

    return claims

@st.composite
def regional_claim_datasets(draw):
    patients = {
        "PAT001": "North",
        "PAT002": "South",
        "PAT003": "East",
    }

    claims = draw(st.lists(valid_claims(), min_size=1, max_size=100))

    for claim in claims:
        claim["patient_id"] = draw(st.sampled_from(list(patients)))

    return claims, patients


claim_datasets = st.lists(
    valid_claims(),
    min_size=1,
    max_size=100,
)


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_preserves_claim_count(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    result = provider_performance(df)

    total_aggregated_claims = sum(
        row.total_claims
        for row in result.collect()
    )

    assert total_aggregated_claims == len(claims)


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_preserves_monetary_totals(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    expected_total_billed = sum(
        (claim["billed_amount"] for claim in claims),
        Decimal("0.00"),
    )

    expected_total_resolved_billed = sum(
        (
            claim["billed_amount"]
            for claim in claims
            if claim["status"] in ("Approved", "Denied")
        ),
        Decimal("0.00"),
    )

    expected_total_approved_amount = sum(
        (
            claim["approved_amount"]
            for claim in claims
            if claim["status"] in ("Approved", "Denied")
        ),
        Decimal("0.00"),
    )

    actual_total_billed = sum(
        (row.total_billed for row in rows),
        Decimal("0.00"),
    )

    actual_total_resolved_billed = sum(
        (
            row.total_resolved_billed
            for row in rows
            if row.total_resolved_billed is not None
        ),
        Decimal("0.00"),
    )

    actual_total_approved_amount = sum(
        (
            row.total_approved_amount
            for row in rows
            if row.total_approved_amount is not None
        ),
        Decimal("0.00"),
    )

    assert actual_total_billed == expected_total_billed
    assert actual_total_resolved_billed == expected_total_resolved_billed
    assert actual_total_approved_amount == expected_total_approved_amount


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_preserves_status_counts(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    expected_approved = sum(
        claim["status"] == "Approved" for claim in claims
    )
    expected_denied = sum(
        claim["status"] == "Denied" for claim in claims
    )
    expected_resolved = expected_approved + expected_denied

    actual_approved = sum(row.approved_claims for row in rows)
    actual_denied = sum(row.denied_claims for row in rows)
    actual_resolved = sum(row.resolved_claims for row in rows)

    assert actual_approved == expected_approved
    assert actual_denied == expected_denied
    assert actual_resolved == expected_resolved


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_calculates_approval_rate(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    for row in rows:
        if row.resolved_claims > 0:
            expected = row.approved_claims / row.resolved_claims
            assert row.approval_rate == approx(expected)
        else:
            assert row.approval_rate is None


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_calculates_approved_amount_ratio(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    for row in rows:
        if row.total_resolved_billed is not None and row.total_resolved_billed > 0:
            expected = row.total_approved_amount / row.total_resolved_billed
            assert row.approved_amount_ratio == approx(expected)
        else:
            assert row.approved_amount_ratio is None


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_groups_claims_correctly(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    expected = {}
    for claim in claims:
        provider_id = claim["provider_id"]

        if provider_id not in expected:
            expected[provider_id] = {
                "count": 0,
                "billed": Decimal("0.00"),
            }

        expected[provider_id]["count"] += 1
        expected[provider_id]["billed"] += claim["billed_amount"]

    actual = {row.provider_id: row for row in rows}

    assert set(actual) == set(expected)

    for provider_id, values in expected.items():
        assert actual[provider_id].total_claims == values["count"]
        assert actual[provider_id].total_billed == values["billed"]


@given(claims=claim_datasets)
@settings(max_examples=20, deadline=None)
def test_provider_performance_groups_resolved_amounts_correctly(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = provider_performance(df).collect()

    expected = {}
    for claim in claims:
        provider_id = claim["provider_id"]
        status = claim["status"]

        if provider_id not in expected:
            expected[provider_id] = {
                "resolved_billed": [],
                "approved_amount": [],
            }

        if status in ("Approved", "Denied"):
            expected[provider_id]["resolved_billed"].append(
                claim["billed_amount"]
            )
            expected[provider_id]["approved_amount"].append(
                claim["approved_amount"]
            )

    actual = {row.provider_id: row for row in rows}

    for provider_id, values in expected.items():
        resolved_billed = values["resolved_billed"]
        approved_amount = values["approved_amount"]

        expected_resolved_billed = (
            sum(resolved_billed, Decimal("0.00")) if resolved_billed else None
        )
        expected_approved_amount = (
            sum(approved_amount, Decimal("0.00")) if approved_amount else None
        )

        assert actual[provider_id].total_resolved_billed == expected_resolved_billed
        assert actual[provider_id].total_approved_amount == expected_approved_amount

@given(claims=monthly_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_monthly_claims_groups_same_month(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = monthly_claims(df).collect()

    expected_total_billed = sum(
        (claim["billed_amount"] for claim in claims),
        Decimal("0.00"),
    )

    assert len(rows) == 1
    assert rows[0].total_claims == len(claims)
    assert rows[0].total_billed == expected_total_billed

@given(claims=multi_month_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_monthly_claims_separates_months(spark, claims):
    df = spark.createDataFrame(claims, schema=CLAIMS_SCHEMA)
    rows = monthly_claims(df).collect()

    expected = {}
    for claim in claims:
        key = (claim["service_date"].year, claim["service_date"].month)
        if key not in expected:
            expected[key] = {
                "count": 0,
                "billed": Decimal("0.00"),
            }

        expected[key]["count"] += 1
        expected[key]["billed"] += claim["billed_amount"]

    actual = {
        (row.year, row.month): {
            "count": row.total_claims,
            "billed": row.total_billed,
        }
        for row in rows
    }

    assert actual == expected

PROCEDURE_CLAIMS_SCHEMA = StructType([
    StructField("procedure_code", StringType(), False),
    StructField("status", StringType(), False),
    StructField("billed_amount", DecimalType(12, 2), False),
    StructField("approved_amount", DecimalType(12, 2), True),
])


@given(claims=procedure_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_procedure_analytics_groups_claims_correctly(spark, claims):
    df = spark.createDataFrame(
        [
            {
                "procedure_code": claim["procedure_code"],
                "status": claim["status"],
                "billed_amount": claim["billed_amount"],
                "approved_amount": claim["approved_amount"],
            }
            for claim in claims
        ],
        schema=PROCEDURE_CLAIMS_SCHEMA,
    )

    rows = procedure_analytics(df).collect()

    expected = {}
    for claim in claims:
        code = claim["procedure_code"]
        if code not in expected:
            expected[code] = {
                "count": 0,
                "billed": Decimal("0.00"),
            }

        expected[code]["count"] += 1
        expected[code]["billed"] += claim["billed_amount"]

    actual = {
        row.procedure_code: {
            "count": row.total_claims,
            "billed": row.total_billed,
        }
        for row in rows
    }

    assert actual == expected

@given(claims=procedure_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_procedure_analytics_calculates_averages(spark, claims):
    df = spark.createDataFrame(
        [
            {
                "procedure_code": claim["procedure_code"],
                "status": claim["status"],
                "billed_amount": claim["billed_amount"],
                "approved_amount": claim["approved_amount"],
            }
            for claim in claims
        ],
        schema=PROCEDURE_CLAIMS_SCHEMA,
    )

    rows = procedure_analytics(df).collect()

    expected = {}
    for claim in claims:
        code = claim["procedure_code"]
        if code not in expected:
            expected[code] = {
                "billed": [],
                "approved": [],
            }

        expected[code]["billed"].append(claim["billed_amount"])

        if claim["approved_amount"] is not None:
            expected[code]["approved"].append(claim["approved_amount"])

    for row in rows:
        values = expected[row.procedure_code]

        expected_billed_avg = (sum(values["billed"]) / len(values["billed"])).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
        expected_approved_avg = (
            (sum(values["approved"]) / len(values["approved"])).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
            if values["approved"]
            else None
        )

        assert row.average_billed_amount == expected_billed_avg
        assert row.average_approved_amount == expected_approved_avg

REGIONAL_CLAIMS_SCHEMA = StructType([
    StructField("patient_id", StringType(), False),
    StructField("status", StringType(), False),
    StructField("billed_amount", DecimalType(12, 2), False),
    StructField("approved_amount", DecimalType(12, 2), True),
])

PATIENTS_SCHEMA = StructType([
    StructField("patient_id", StringType(), False),
    StructField("region", StringType(), False),
])

@given(dataset=regional_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_regional_analytics_groups_claims_correctly(spark, dataset):
    claims, patients = dataset

    claims_df = spark.createDataFrame(
        [
            {
                "patient_id": claim["patient_id"],
                "status": claim["status"],
                "billed_amount": claim["billed_amount"],
                "approved_amount": claim["approved_amount"],
            }
            for claim in claims
        ],
        schema=REGIONAL_CLAIMS_SCHEMA,
    )

    patients_df = spark.createDataFrame(
        [
            {"patient_id": patient_id, "region": region}
            for patient_id, region in patients.items()
        ],
        schema=PATIENTS_SCHEMA,
    )

    rows = regional_analytics(claims_df, patients_df).collect()

    expected = {}
    for claim in claims:
        region = patients[claim["patient_id"]]

        if region not in expected:
            expected[region] = {
                "count": 0,
                "billed": Decimal("0.00"),
            }

        expected[region]["count"] += 1
        expected[region]["billed"] += claim["billed_amount"]

    actual = {
        row.region: {
            "count": row.total_claims,
            "billed": row.total_billed,
        }
        for row in rows
    }

    assert actual == expected

@given(dataset=regional_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_regional_analytics_calculates_averages(spark, dataset):
    claims, patients = dataset

    claims_df = spark.createDataFrame(
        [
            {
                "patient_id": claim["patient_id"],
                "status": claim["status"],
                "billed_amount": claim["billed_amount"],
                "approved_amount": claim["approved_amount"],
            }
            for claim in claims
        ],
        schema=REGIONAL_CLAIMS_SCHEMA,
    )

    patients_df = spark.createDataFrame(
        [
            {"patient_id": patient_id, "region": region}
            for patient_id, region in patients.items()
        ],
        schema=PATIENTS_SCHEMA,
    )

    rows = regional_analytics(claims_df, patients_df).collect()

    expected = {}
    for claim in claims:
        region = patients[claim["patient_id"]]

        if region not in expected:
            expected[region] = {
                "billed": [],
            }

        expected[region]["billed"].append(claim["billed_amount"])

    for row in rows:
        billed = expected[row.region]["billed"]
        expected_avg = (
            (sum(billed) / len(billed))
            .quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
        )

        assert row.average_billed_amount == expected_avg

@given(dataset=regional_claim_datasets())
@settings(max_examples=20, deadline=None)
def test_regional_analytics_calculates_status_metrics(spark, dataset):
    claims, patients = dataset

    claims_df = spark.createDataFrame(
        [
            {
                "patient_id": claim["patient_id"],
                "status": claim["status"],
                "billed_amount": claim["billed_amount"],
                "approved_amount": claim["approved_amount"],
            }
            for claim in claims
        ],
        schema=REGIONAL_CLAIMS_SCHEMA,
    )

    patients_df = spark.createDataFrame(
        [
            {"patient_id": patient_id, "region": region}
            for patient_id, region in patients.items()
        ],
        schema=PATIENTS_SCHEMA,
    )

    rows = regional_analytics(claims_df, patients_df).collect()

    expected = {}
    for claim in claims:
        region = patients[claim["patient_id"]]

        if region not in expected:
            expected[region] = {
                "approved": 0,
                "denied": 0,
                "resolved": 0,
                "approved_amounts": [],
            }

        if claim["status"] == "Approved":
            expected[region]["approved"] += 1
        elif claim["status"] == "Denied":
            expected[region]["denied"] += 1

        if claim["status"] in ("Approved", "Denied"):
            expected[region]["resolved"] += 1
            expected[region]["approved_amounts"].append(
                claim["approved_amount"]
            )

    for row in rows:
        values = expected[row.region]

        expected_approved_amount = (
            sum(values["approved_amounts"])
            if values["resolved"] > 0
            else None
        )

        assert row.approved_claims == values["approved"]
        assert row.denied_claims == values["denied"]
        assert row.resolved_claims == values["resolved"]
        assert row.total_approved_amount == expected_approved_amount

@pytest.mark.parametrize(
    "filename",
    [
        "claims.csv",
        "claims_002.csv",
        "claims_003.csv",
        "claims_004.csv",
    ],
)
def test_generate_gold_from_hospital_a_datasets(spark, filename):
    project_root = Path(__file__).resolve().parent.parent
    claims_path = (
        project_root / "data" / "raw" / "hospital_a" / filename
    )

    claims = load_hospital_a_claims(spark, str(claims_path))
    valid_claims, invalid_claims = validate_claims(claims)

    gold = generate_gold(valid_claims)

    valid_rows = valid_claims.collect()

    expected_count = len(valid_rows)
    expected_billed = sum(
        (row.billed_amount for row in valid_rows),
        Decimal("0.00"),
    )
    expected_resolved_billed = sum(
        (
            row.billed_amount
            for row in valid_rows
            if row.status in ("Approved", "Denied")
        ),
        Decimal("0.00"),
    )
    expected_approved_amount = sum(
        (
            row.approved_amount
            for row in valid_rows
            if row.status in ("Approved", "Denied")
        ),
        Decimal("0.00"),
    )

    for dataset in gold.values():
        assert sum(row.total_claims for row in dataset.collect()) == expected_count

        rows = dataset.collect()

        assert sum(
            (row.total_billed for row in rows),
            Decimal("0.00"),
        ) == expected_billed

        assert sum(
            (
                row.total_resolved_billed
                for row in rows
                if row.total_resolved_billed is not None
            ),
            Decimal("0.00"),
        ) == expected_resolved_billed

        assert sum(
            (
                row.total_approved_amount
                for row in rows
                if row.total_approved_amount is not None
            ),
            Decimal("0.00"),
        ) == expected_approved_amount