import csv
import random
from datetime import date, timedelta
from pathlib import Path


def generate_claims_002():
    rng = random.Random(42)

    procedures = [
        ("99213", "J06.9"),
        ("80053", "Z00.00"),
        ("85025", "D64.9"),
        ("71046", "R05.9"),
        ("93000", "R07.9"),
        ("36415", "Z01.89"),
    ]

    providers = ["PRV001", "PRV002", "PRV003", "PRV004"]
    statuses = ["Approved", "Denied", "Pending"]

    start_date = date(2026, 1, 20)

    records = []

    for i in range(25):
        claim_number = 101 + i
        status = statuses[i % len(statuses)]

        billed_cents = rng.randint(5000, 50000)
        billed_amount = f"{billed_cents / 100:.2f}"

        if status == "Approved":
            approved_cents = rng.randint(1, billed_cents)
            approved_amount = f"{approved_cents / 100:.2f}"
        elif status == "Denied":
            approved_amount = "0.00"
        else:
            approved_amount = ""

        procedure_code, diagnosis_code = rng.choice(procedures)

        service_date = start_date + timedelta(
            days=rng.randint(0, 89)
        )

        records.append({
            "claim_id": f"CLM{claim_number:06d}",
            "patient_id": f"PAT{rng.randint(1, 20):04d}",
            "provider_id": rng.choice(providers),
            "service_date": service_date.isoformat(),
            "procedure_code": procedure_code,
            "diagnosis_code": diagnosis_code,
            "billed_amount": billed_amount,
            "approved_amount": approved_amount,
            "status": status,
        })

    return records
def generate_claims_003():
    rng = random.Random(43)

    procedures = [
        ("99213", "J06.9"),
        ("80053", "Z00.00"),
        ("85025", "D64.9"),
        ("71046", "R05.9"),
        ("93000", "R07.9"),
        ("36415", "Z01.89"),
    ]

    providers = ["PRV001", "PRV002", "PRV003", "PRV004"]
    statuses = ["Approved", "Denied", "Pending"]

    records = []

    for i in range(30):
        billed_cents = rng.randint(5000, 100000)
        status = statuses[i % 3]

        if status == "Approved":
            approved_amount = f"{rng.randint(1, billed_cents) / 100:.2f}"
        elif status == "Denied":
            approved_amount = "0.00"
        else:
            approved_amount = ""

        procedure_code, diagnosis_code = procedures[i % len(procedures)]

        month = 1 + i // 5
        service_date = date(
            2026,
            month,
            rng.randint(1, 25)
        )

        records.append({
            "claim_id": f"CLM{201 + i:06d}",
            "patient_id": f"PAT{rng.randint(1, 30):04d}",
            "provider_id": providers[i % len(providers)],
            "service_date": service_date.isoformat(),
            "procedure_code": procedure_code,
            "diagnosis_code": diagnosis_code,
            "billed_amount": f"{billed_cents / 100:.2f}",
            "approved_amount": approved_amount,
            "status": status,
        })

    return records

def generate_claims_004():
    rng = random.Random(44)

    procedures = [
        ("99213", "J06.9"),
        ("80053", "Z00.00"),
        ("85025", "D64.9"),
        ("71046", "R05.9"),
        ("93000", "R07.9"),
    ]

    providers = ["PRV001", "PRV002", "PRV003"]
    records = []

    for i in range(15):
        billed_cents = rng.randint(5000, 50000)
        status = ["Approved", "Denied", "Pending"][i % 3]

        if status == "Approved":
            approved_amount = f"{rng.randint(1, billed_cents) / 100:.2f}"
        elif status == "Denied":
            approved_amount = "0.00"
        else:
            approved_amount = ""

        procedure, diagnosis = rng.choice(procedures)

        records.append({
            "claim_id": f"CLM{301 + i:06d}",
            "patient_id": f"PAT{rng.randint(1, 20):04d}",
            "provider_id": rng.choice(providers),
            "service_date": date(2026, 7, rng.randint(1, 28)).isoformat(),
            "procedure_code": procedure,
            "diagnosis_code": diagnosis,
            "billed_amount": f"{billed_cents / 100:.2f}",
            "approved_amount": approved_amount,
            "status": status,
        })

    records.append({
        "claim_id": "CLM000316",
        "patient_id": "",
        "provider_id": "PRV001",
        "service_date": "2026-07-10",
        "procedure_code": "99213",
        "diagnosis_code": "J06.9",
        "billed_amount": "100.00",
        "approved_amount": "80.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000317",
        "patient_id": "PAT0002",
        "provider_id": "PRV001",
        "service_date": "",
        "procedure_code": "80053",
        "diagnosis_code": "Z00.00",
        "billed_amount": "100.00",
        "approved_amount": "80.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000318",
        "patient_id": "PAT0003",
        "provider_id": "PRV001",
        "service_date": "2026-07-11",
        "procedure_code": "99213",
        "diagnosis_code": "J06.9",
        "billed_amount": "-100.00",
        "approved_amount": "80.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000319",
        "patient_id": "PAT0004",
        "provider_id": "PRV002",
        "service_date": "2026-07-12",
        "procedure_code": "80053",
        "diagnosis_code": "Z00.00",
        "billed_amount": "100.00",
        "approved_amount": "-10.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000320",
        "patient_id": "PAT0005",
        "provider_id": "PRV002",
        "service_date": "2026-07-13",
        "procedure_code": "85025",
        "diagnosis_code": "D64.9",
        "billed_amount": "100.00",
        "approved_amount": "150.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000321",
        "patient_id": "PAT0006",
        "provider_id": "PRV003",
        "service_date": "2026-07-14",
        "procedure_code": "71046",
        "diagnosis_code": "R05.9",
        "billed_amount": "200.00",
        "approved_amount": "250.00",
        "status": "Approved",
    })

    records.append({
        "claim_id": "CLM000322",
        "patient_id": "PAT0007",
        "provider_id": "PRV001",
        "service_date": "2026-07-15",
        "procedure_code": "93000",
        "diagnosis_code": "R07.9",
        "billed_amount": "100.00",
        "approved_amount": "50.00",
        "status": "Processing",
    })

    records.append({
        "claim_id": "CLM000323",
        "patient_id": "PAT0008",
        "provider_id": "PRV002",
        "service_date": "2026-07-16",
        "procedure_code": "99213",
        "diagnosis_code": "J06.9",
        "billed_amount": "100.00",
        "approved_amount": "0.00",
        "status": "Cancelled",
    })

    # Duplicate claim IDs.
    duplicate = {
        "claim_id": "CLM000324",
        "patient_id": "PAT0009",
        "provider_id": "PRV003",
        "service_date": "2026-07-17",
        "procedure_code": "80053",
        "diagnosis_code": "Z00.00",
        "billed_amount": "100.00",
        "approved_amount": "80.00",
        "status": "Approved",
    }

    records.extend([duplicate, duplicate.copy()])

    return records

def main():
    datasets = {
        "claims_002.csv": generate_claims_002(),
        "claims_003.csv": generate_claims_003(),
        "claims_004.csv": generate_claims_004(),
    }

    output_dir = Path("data/raw/hospital_a")
    output_dir.mkdir(parents=True, exist_ok=True)

    for filename, records in datasets.items():
        output_path = output_dir / filename

        with output_path.open("w", newline="") as file:
            writer = csv.DictWriter(
                file,
                fieldnames=records[0].keys()
            )
            writer.writeheader()
            writer.writerows(records)

        print(f"Generated {len(records)} claims at {output_path}")

if __name__ == "__main__":
    main()