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

def export_reporting(root):
    root=Path(root).resolve();p=policy(root)
    # Restricted baseline demonstration projection, not a Silver/Gold table;
    # final current-state/reporting dimension is produced by Mission C/D.
    data=read_zone(root,"ingestion","landing","patients.csv")
    reader=csv.DictReader(io.StringIO(data.decode("utf-8-sig"),newline=""))
    cols=p["patient_reporting_allowlist"]
    if not set(cols).issubset(reader.fieldnames or []):raise ValueError("Missing reporting column")
    target=root/"outputs/jyothsna/reporting/patients_public.csv"
    target.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=target.parent,prefix=".reporting-")
    try:
        with os.fdopen(fd,"w",encoding="utf-8",newline="") as f:
            w=csv.DictWriter(f,fieldnames=cols,extrasaction="ignore",lineterminator="\n")
            w.writeheader();count=0
            for row in reader:w.writerow(row);count+=1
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
