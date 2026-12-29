"""Verify exact input bytes, row counts, key relationships and financial arithmetic."""
import argparse
import csv
import hashlib
import io
import json
from decimal import Decimal
from pathlib import Path
try:
    from .generate_carebridge import SCHEMAS
    from .carebridge_contract import bounded_read, strict_json, validate_cdc
except ImportError:
    from generate_carebridge import SCHEMAS
    from carebridge_contract import bounded_read, strict_json, validate_cdc

def require(condition, message):
    if not condition: raise ValueError(message)
def verify(root):
    root=Path(root).resolve()
    landing=(root/"data"/"landing").resolve()
    require(landing.is_relative_to(root), "Landing path escapes repository")
    manifest_path=(root/"metadata"/"jyosthna_source_manifest.json").resolve()
    require(manifest_path.is_relative_to(root), "Manifest path escapes repository")
    manifest=strict_json(bounded_read(manifest_path))
    expected_names={f"{name}.csv" for name in SCHEMAS} | {"cdc_changes.json"}
    require(isinstance(manifest.get("datasets"),dict) and set(manifest["datasets"])==expected_names,
            "Manifest must contain exactly the seven expected dataset basenames")
    tables={}
    for name, spec in manifest["datasets"].items():
        file=(landing/name).resolve()
        require(file.is_relative_to(landing), "Dataset path escapes landing")
        content=bounded_read(file)
        require(hashlib.sha256(content).hexdigest()==spec["sha256"],f"Checksum mismatch: {name}")
        if name.endswith(".csv"):
            reader=csv.DictReader(io.StringIO(content.decode("utf-8"),newline=""),strict=True)
            require(reader.fieldnames==SCHEMAS[Path(name).stem],f"Schema mismatch: {name}")
            rows=list(reader)
            require(all(len(r)==len(SCHEMAS[Path(name).stem]) and None not in r and all(v not in ("",None) for v in r.values()) for r in rows),f"Missing or extra field: {name}")
            key=SCHEMAS[Path(name).stem][0]
            require(len({r[key] for r in rows})==len(rows),f"Duplicate business key: {name}")
            tables[Path(name).stem]=rows
        else:
            rows=validate_cdc(strict_json(content))
        require(type(spec["rows"]) is int and len(rows)==spec["rows"],f"Row count mismatch: {name}")
        print(f"PASS {name}: {len(rows):,} records, SHA-256 verified")
    p={r["patient_id"] for r in tables["patients"]}; c={r["clinic_id"] for r in tables["clinics"]}
    a={r["appointment_id"]:r for r in tables["appointments"]}; v={r["visit_id"]:r for r in tables["visits"]}
    b={r["bill_id"]:r for r in tables["billing"]}
    require(all(r["patient_id"] in p and r["clinic_id"] in c for r in a.values()),"Appointment FK")
    require(all(r["appointment_id"] in a and r["patient_id"]==a[r["appointment_id"]]["patient_id"] and r["clinic_id"]==a[r["appointment_id"]]["clinic_id"] and a[r["appointment_id"]]["appointment_status"]=="COMPLETED" for r in v.values()),"Visit FK or status mismatch")
    require(all(r["visit_id"] in v and Decimal(r["gross_amount"])-Decimal(r["discount_amount"])==Decimal(r["net_amount"])>=0 and Decimal(r["discount_amount"])>=0 for r in b.values()),"Billing FK or arithmetic")
    require(all(r["bill_id"] in b and Decimal(r["payment_amount"])>=0 for r in tables["payments"]),"Payment FK or amount")
    require(all(r["full_name"].startswith("Synthetic Patient ") for r in tables["patients"]),"Non-synthetic name")
    for field,total in manifest["baseline_finances"].items():
        require(sum(Decimal(r[field]) for r in b.values())==Decimal(total),f"Financial control {field}")
    print("PASS all baseline primary keys, foreign keys, synthetic identifiers and billing arithmetic")
    print("PASS finance control totals:",manifest["baseline_finances"])
    print("PASS all dataset integrity checks")
if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    verify(parser.parse_args().root)
