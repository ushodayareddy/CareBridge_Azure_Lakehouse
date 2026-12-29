"""Local policy-gate simulation. Not OS access control or healthcare certification."""
import argparse
import csv
import io
import json
import os
from datetime import datetime,timezone
from pathlib import Path
import tempfile

def policy(root):
    return json.loads((root/"security/jyothsna_governance_policy.json").read_text(encoding="utf-8"))

def audit(root,role,zone,status):
    p=root/"logs/jyothsna/access_audit.jsonl"
    p.parent.mkdir(parents=True,exist_ok=True)
    event={"timestamp":datetime.now(timezone.utc).isoformat(),"role":role,"zone":zone,"status":status}
    # Audit only role, zone and outcome, never patient fields or file contents.
    with p.open("a",encoding="utf-8",newline="\n") as f:
        f.write(json.dumps(event)+"\n");f.flush();os.fsync(f.fileno())

def authorize(root,role,zone,relative):
    root=Path(root).resolve();p=policy(root)
    if zone not in p["roles"].get(role,[]):
        audit(root,role,zone,"DENIED")
        raise PermissionError(f"DENIED: {role} cannot access {zone}")
    base=(root/p["zones"][zone]).resolve()
    target=(base/relative).resolve()
    if not target.is_relative_to(base) or not base.is_relative_to(root):
        audit(root,role,zone,"DENIED")
        raise PermissionError("DENIED: path escapes authorized zone")
    audit(root,role,zone,"ALLOWED")
    return target

def read_zone(root,role,zone,relative):
    return authorize(root,role,zone,relative).read_bytes()

# Immutable minimum privacy floor: policy edits cannot expose these fields.
RESTRICTED = {"full_name", "date_of_birth"}
REPORTING_COLUMNS = {"patient_id","city","registration_date","source_system","updated_at"}

def spreadsheet_safe(value):
    # Spreadsheet quoting alone is not sufficient; guard even after whitespace.
    if isinstance(value, str) and (value.lstrip().startswith(("=", "+", "-", "@")) or value.startswith(("\t", "\r", "\n"))):
        return "'" + value
    return value

def export_reporting(root):
    root=Path(root).resolve();p=policy(root)
    # Restricted baseline demonstration projection, not a Silver/Gold table;
    # final current-state/reporting dimension is produced by Mission C/D.
    data=read_zone(root,"ingestion","landing","patients.csv")
    reader=csv.DictReader(io.StringIO(data.decode("utf-8-sig"),newline=""))
    cols=p["patient_reporting_allowlist"]
    restricted=RESTRICTED | set(p["restricted_patient_columns"])
    if not isinstance(cols,list) or not cols or any(not isinstance(c,str) for c in cols):
        raise ValueError("Invalid reporting allowlist")
    if len(set(cols))!=len(cols) or set(cols)&restricted or not set(cols)<=REPORTING_COLUMNS:
        raise ValueError("Reporting allowlist contains a forbidden or duplicate column")
    if reader.fieldnames is None or len(set(reader.fieldnames))!=len(reader.fieldnames) or not set(cols)<=set(reader.fieldnames):
        raise ValueError("Invalid source header or missing reporting column")
    target=root/"outputs/jyothsna/reporting/patients_public.csv"
    target.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=target.parent,prefix=".reporting-")
    try:
        with os.fdopen(fd,"w",encoding="utf-8",newline="") as f:
            w=csv.DictWriter(f,fieldnames=cols,extrasaction="ignore",lineterminator="\n")
            w.writeheader();count=0
            for row in reader:
                if None in row or any(row.get(col) is None for col in cols):
                    raise ValueError("Malformed reporting source row")
                w.writerow({c:spreadsheet_safe(row[c]) for c in cols})
                count+=1
            f.flush();os.fsync(f.fileno())
        os.replace(tmp,target)
    finally:Path(tmp).unlink(missing_ok=True)
    return count

def demo(root):
    root=Path(root).resolve();count=export_reporting(root)
    print(f"PASS analytics-safe baseline projection: {count:,} rows; full_name and date_of_birth excluded")
    for zone,filename in [("landing","patients.csv"),("bronze","patients.csv")]:
        try:read_zone(root,"analytics",zone,filename)
        except PermissionError as exc:print("PASS",exc)
        else:raise AssertionError("Analytics accessed restricted zone")
    content=read_zone(root,"analytics","reporting","patients_public.csv").decode()
    cols=next(csv.reader(io.StringIO(content)))
    if set(cols)&set(policy(root)["restricted_patient_columns"]):raise AssertionError("Sensitive column leaked")
    print("PASS analytics allowed reporting view with columns:",", ".join(cols))
    print("PASS simulated governance checks; OS/real Azure permissions are not configured")
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    demo(p.parse_args().root)
if __name__=="__main__":main()
