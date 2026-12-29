"""Isolated recovery/schema drills. Never mutate the team's landing sources."""
from __future__ import annotations
import argparse
import csv
import json
import shutil
import sqlite3
from contextlib import closing
import tempfile
from pathlib import Path
try:
    from .carebridge_ingestion import run,verify,load_config
except ImportError:
    from carebridge_ingestion import run,verify,load_config

def fixture_root(project,tmp):
    tmp=Path(tmp)
    for path in ["config/jyothsna_ingestion.json","metadata/jyosthna_source_manifest.json","data/landing/patients.csv"]:
        destination=tmp/path;destination.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(project/path,destination)
    return tmp

def state(root):
    path=root/"checkpoints/jyothsna_ingestion.sqlite3"
    with closing(sqlite3.connect(path)) as con:
        row=con.execute("SELECT watermark,batch_id FROM source_state WHERE source='patients'").fetchone()
        total=con.execute("SELECT coalesce(sum(rows_written),0) FROM batches WHERE source='patients'").fetchone()[0]
    return row,total

def make_incremental(root):
    with (root/"data/landing/patients.csv").open(encoding="utf-8",newline="") as f:
        reader=csv.DictReader(f);cols=reader.fieldnames;rows=list(reader)
    prior=max(r["updated_at"] for r in rows)
    extras=[dict(rows[0],patient_id="P09001",full_name="Synthetic Patient 09001",updated_at="2026-12-28T18:00:00Z"),
            dict(rows[1],patient_id="P09002",full_name="Synthetic Patient 09002",updated_at=prior),
            dict(rows[2],patient_id="P09003",full_name="Synthetic Patient 09003",updated_at="2026-10-02T10:00:00Z")]
    # One existing customer correction and 3 new records; 2 tied/late.
    rows[0]=dict(rows[0],city="Delhi",updated_at="2026-12-28T18:01:00Z")
    rows+=extras
    path=root/"fixture_incremental";path.mkdir()
    with (path/"patients.csv").open("w",encoding="utf-8",newline="") as f:
        w=csv.DictWriter(f,fieldnames=cols,lineterminator="\n");w.writeheader();w.writerows(rows)
    return path

def drill(project):
    project=Path(project).resolve()
    # All mutations occur in a temporary fixture repository.
    with tempfile.TemporaryDirectory(prefix="carebridge-drill-") as temp:
        root=fixture_root(project,temp)
        assert run(root,"full",["patients"])[0]["rows_written"]==5000
        old,total=state(root);assert total==5000
        print("BASELINE committed watermark:",old[0],"Bronze rows:",total)
        changed=make_incremental(root)
        # Simulate premature advancement of an externally visible checkpoint
        # followed by a failure after files were written but before ledger commit.
        p=root/"outputs/jyothsna/watermarks.json"
        view=json.loads(p.read_text());view["patients"]["watermark"]="2099-01-01T00:00:00+00:00";p.write_text(json.dumps(view))
        failed=run(root,"incremental",["patients"],changed,fail_source="patients")[0]
        assert failed["status"]=="FAIL"
        assert state(root)==(old,5000)
        assert json.loads(p.read_text())["patients"]["watermark"]==old[0]
        print("PASS WATERMARK_FAILURE: injected future watermark discarded; failed batch committed 0 rows")
        recovered=run(root,"incremental",["patients"],changed)[0]
        assert recovered["rows_written"]==4 and recovered["late_or_tied_rows"]==2
        assert state(root)[1]==5004
        print("PASS WATERMARK_RECOVERY: 4 changed/new rows recovered (2 tied/late), no records skipped")
        again=run(root,"incremental",["patients"],changed)[0]
        assert again["rows_written"]==0 and state(root)[1]==5004
        print("PASS INCREMENTAL_REPLAY: 0 additional rows")
        # Header rename: same data, unauthorized schema change.
        drift=root/"fixture_drift";drift.mkdir()
        data=(changed/"patients.csv").read_text(encoding="utf-8")
        (drift/"patients.csv").write_text(data.replace("full_name","patient_name",1),encoding="utf-8")
        before=state(root)
        invalid=run(root,"incremental",["patients"],drift)[0]
        assert invalid["status"]=="FAIL" and "SCHEMA_DRIFT" in invalid["error"]
        assert state(root)==before
        quarantined=list((root/"data/quarantine/jyothsna_ingestion").rglob("patients.csv"))
        assert len(quarantined)==1 and quarantined[0].read_bytes()==(drift/"patients.csv").read_bytes()
        print("PASS SCHEMA_DRIFT: unauthorized header rename quarantined; committed outputs and watermark unchanged")
        corrected=run(root,"incremental",["patients"],changed)[0]
        assert corrected["status"]=="SKIPPED_UNCHANGED" and corrected["rows_written"]==0
        verify(root)
        print("PASS SCHEMA_RECOVERY: corrected rerun has 0 duplicates")
    print("ALL ISOLATED RECOVERY DRILLS PASSED; TEAM BASELINE UNCHANGED")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    drill(p.parse_args().root)
