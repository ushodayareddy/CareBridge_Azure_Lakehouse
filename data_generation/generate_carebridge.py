"""Deterministic synthetic CareBridge source extracts. No real patient data."""
import argparse
import csv
import hashlib
import json
import random
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

SEED = 20261229
SCHEMAS = {
    "patients": "patient_id full_name date_of_birth city registration_date source_system updated_at".split(),
    "appointments": "appointment_id patient_id clinic_id appointment_datetime appointment_status booking_channel updated_at".split(),
    "visits": "visit_id appointment_id patient_id clinic_id visit_datetime visit_type visit_status".split(),
    "billing": "bill_id visit_id bill_date gross_amount discount_amount net_amount bill_status updated_at".split(),
    "payments": "payment_id bill_id payment_datetime payment_amount payment_status payment_reference".split(),
    "clinics": "clinic_id clinic_name city region active_flag".split(),
}
CITIES = [("Hyderabad","South"),("Bengaluru","South"),("Chennai","South"),
          ("Pune","West"),("Mumbai","West"),("Delhi","North")]
START = datetime(2026,10,1,8,tzinfo=timezone.utc)
def ts(t): return t.isoformat(timespec="seconds").replace("+00:00","Z")
def money(cents): return f"{Decimal(cents)/100:.2f}"
def write_csv(path, name, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=SCHEMAS[name], lineterminator="\n")
        w.writeheader(); w.writerows(rows)
def generate(root):
    root = Path(root); target = root/"data"/"landing"; target.mkdir(parents=True, exist_ok=True)
    meta = root/"metadata"; meta.mkdir(parents=True, exist_ok=True)
    rng = random.Random(SEED)
    clinics = []
    for i in range(1,21):
        city,region = CITIES[(i-1)%len(CITIES)]
        clinics.append(dict(clinic_id=f"C{i:03}",clinic_name=f"CareBridge Synthetic Clinic {i:02}",city=city,region=region,active_flag=1))
    patients = []
    for i in range(1,5001):
        dob = date(1950,1,1)+timedelta(days=rng.randrange(365*55))
        reg = date(2024,1,1)+timedelta(days=rng.randrange(365*2))
        patients.append(dict(patient_id=f"P{i:05}",full_name=f"Synthetic Patient {i:05}",date_of_birth=dob.isoformat(),city=rng.choice(CITIES)[0],registration_date=reg.isoformat(),source_system=rng.choice(["CLINIC_SQL","PARTNER_EXPORT","DAILY_CSV"]),updated_at=ts(START+timedelta(days=rng.randrange(75),minutes=rng.randrange(600)))))
    appointments=[]; visits=[]
    for i in range(1,16001):
        patient = rng.choice(patients); clinic = rng.choice(clinics)
        t=START+timedelta(days=rng.randrange(79),minutes=rng.randrange(600))
        status="COMPLETED" if i<=12000 else ("CANCELLED" if i<=13800 else "NO_SHOW" if i<=15000 else "SCHEDULED")
        if status=="SCHEDULED":
            t=datetime(2026,12,29,11,tzinfo=timezone.utc)+timedelta(minutes=(i-15001)%600)
        appt=dict(appointment_id=f"A{i:06}",patient_id=patient["patient_id"],clinic_id=clinic["clinic_id"],
                  appointment_datetime=ts(t),appointment_status=status,booking_channel=rng.choice(["ONLINE","PHONE","WALK_IN","PARTNER"]),
                  updated_at=ts(t+timedelta(minutes=15) if status=="COMPLETED" else (datetime(2026,12,28,10,tzinfo=timezone.utc) if status=="SCHEDULED" else t-timedelta(hours=1))))
        appointments.append(appt)
        if status=="COMPLETED":
            visits.append(dict(visit_id=f"V{i:06}",appointment_id=appt["appointment_id"],patient_id=appt["patient_id"],clinic_id=appt["clinic_id"],
                               visit_datetime=ts(t+timedelta(minutes=20)),visit_type=rng.choice(["CONSULTATION","FOLLOW_UP","DIAGNOSTICS"]),visit_status="COMPLETED"))
    billing=[]; payments=[]
    for i,visit in enumerate(visits[:10000],1):
        t=datetime.fromisoformat(visit["visit_datetime"].replace("Z","+00:00"))+timedelta(minutes=30)
        gross=rng.randrange(50000,1500001,100); disc=(gross*rng.choice([0,5,10,15]))//100
        net=gross-disc
        bill=dict(bill_id=f"B{i:06}",visit_id=visit["visit_id"],bill_date=t.date().isoformat(),
                  gross_amount=money(gross),discount_amount=money(disc),net_amount=money(net),bill_status="ISSUED",updated_at=ts(t))
        billing.append(bill)
        if i<=9500:
            ps="SUCCESS" if i<=9000 else "FAILED" if i<=9300 else "PENDING"
            amount=net if i<=8500 else net//2 if i<=8800 else net+10000 if i<=9000 else net
            payments.append(dict(payment_id=f"PAY{i:06}",bill_id=bill["bill_id"],payment_datetime=ts(t+timedelta(minutes=40)),
                                 payment_amount=money(amount),payment_status=ps,payment_reference=f"SYNTH-REF-{i:06}"))
    tables={"patients":patients,"appointments":appointments,"visits":visits,"billing":billing,"payments":payments,"clinics":clinics}
    for name,rows in tables.items(): write_csv(target/f"{name}.csv",name,rows)
    # Events are intentionally delivered in list order; sequences are authoritative per key.
    events=[]
    def event(entity,key,operation,seq,minute,payload):
        d=dict(entity=entity,business_key=key,operation=operation,source_sequence=seq,
               event_timestamp=ts(datetime(2026,12,28,12,tzinfo=timezone.utc)+timedelta(minutes=minute)),payload=payload)
        events.append(d);return d
    p=dict(patients[0],city="Mumbai",updated_at="2026-12-28T12:01:00Z")
    first=event("patients",p["patient_id"],"UPDATE",1001,1,p)
    events.append(first.copy())
    stale=dict(patients[0],city="Chennai",updated_at="2026-12-28T12:00:00Z")
    event("patients",p["patient_id"],"UPDATE",1000,0,stale)
    event("patients",p["patient_id"],"UPDATE",1002,2,dict(p,city="Pune",updated_at="2026-12-28T12:02:00Z"))
    new=dict(patient_id="P05001",full_name="Synthetic Patient 05001",date_of_birth="1990-01-01",city="Hyderabad",
             registration_date="2026-12-28",source_system="CLINIC_SQL",updated_at="2026-12-28T12:03:00Z")
    event("patients","P05001","INSERT",1003,3,new)
    event("patients","P05001","UPDATE",1004,4,dict(new,city="Delhi",updated_at="2026-12-28T12:04:00Z"))
    event("patients","P05001","DELETE",1005,5,{"patient_id":"P05001"})
    event("patients","P05002","INSERT",1006,6,dict(new,patient_id="P05002",full_name="Synthetic Patient 05002",updated_at="2026-12-28T12:06:00Z"))
    event("clinics","C001","UPDATE",1007,7,dict(clinics[0],clinic_name="CareBridge Synthetic Clinic 01 Revised"))
    bill=billing[0]; old_net=Decimal(bill["net_amount"]); new_net=old_net-Decimal("150.00")
    correction=dict(bill,discount_amount=f"{Decimal(bill['discount_amount'])+Decimal('150.00'):.2f}",net_amount=f"{new_net:.2f}",updated_at="2026-12-28T12:08:00Z")
    corrected=event("billing",bill["bill_id"],"UPDATE",1008,8,correction)
    events.append(corrected.copy())
    (target/"cdc_changes.json").write_bytes((json.dumps(events,indent=2,ensure_ascii=False)+"\n").encode("utf-8"))
    manifest={"synthetic_only":True,"seed":SEED,"format":"UTF-8; LF; comma-delimited CSV; UTC ISO 8601; JSON array CDC",
              "datasets":{},"baseline_finances":{k:f"{sum(Decimal(b[k]) for b in billing):.2f}" for k in ["gross_amount","discount_amount","net_amount"]},
              "payment_success_total":f"{sum(Decimal(p['payment_amount']) for p in payments if p['payment_status']=='SUCCESS'):.2f}",
              "late_billing_correction":{"bill_id":bill["bill_id"],"original_net":str(old_net),"corrected_net":str(new_net),"net_revenue_delta":"-150.00"},
              "payment_status_counts":dict(Counter(p["payment_status"] for p in payments))}
    for name,rows in [*tables.items(),("cdc_changes",events)]:
        file=target/(name+(".json" if name=="cdc_changes" else ".csv"))
        manifest["datasets"][file.name]={"rows":len(rows),"sha256":hashlib.sha256(file.read_bytes()).hexdigest(),"bytes":file.stat().st_size}
    (meta/"jyosthna_source_manifest.json").write_bytes((json.dumps(manifest,indent=2)+"\n").encode("utf-8"))
    for name,item in manifest["datasets"].items():print(f"{name:24} {item['rows']:>7,} rows | SHA256 {item['sha256'][:12]}...")
    print("Baseline CSV rows:",sum(len(rows) for rows in tables.values()))
    print("Synthetic source generation complete.")
if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    generate(parser.parse_args().root)
