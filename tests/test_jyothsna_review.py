"""Regression coverage for PR #1 review; only disposable fixture roots are modified."""
import csv
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

PROJECT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(PROJECT))
from ingestion import carebridge_ingestion as ingest
from ingestion import jyothsna_gitignore
from security import carebridge_governance as governance
from data_generation import verify_carebridge as verifier

class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        for rel in ("config/jyothsna_ingestion.json","metadata/jyosthna_source_manifest.json","security/jyothsna_governance_policy.json"):
            dst=self.root/rel;dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(PROJECT/rel,dst)
        self.config=self.root/"config/jyothsna_ingestion.json"
        self.landing=self.root/"data/landing";self.landing.mkdir(parents=True)
        self.source=self.landing/"patients.csv"
        with (PROJECT/"data/landing/patients.csv").open(newline="",encoding="utf-8") as f:
            reader=csv.DictReader(f);self.cols=reader.fieldnames;self.rows=[next(reader),next(reader)]
        self.write_rows(self.rows)
        self.cdc=self.landing/"cdc_changes.json"
        shutil.copyfile(PROJECT/"data/landing/cdc_changes.json",self.cdc)
        self.dbfile=self.root/"checkpoints/jyothsna_ingestion.sqlite3"

    def write_rows(self,rows):
        with self.source.open("w",encoding="utf-8",newline="") as f:
            w=csv.DictWriter(f,fieldnames=self.cols,lineterminator="\n");w.writeheader();w.writerows(rows)

    def run_source(self,mode="full",name="patients",**kwargs):
        return ingest.run(self.root,mode,[name],input_root=self.landing,**kwargs)[0]

    def sql(self,sql,args=()):
        with closing(sqlite3.connect(self.dbfile)) as con:
            r=con.execute(sql,args).fetchall();con.commit();return r

    def edit_config(self,**changes):
        cfg=json.loads(self.config.read_text());cfg.update(changes);self.config.write_text(json.dumps(cfg))

    def test_restricted_allowlist_before_publication(self):
        governance.export_reporting(self.root)
        target=self.root/"outputs/jyothsna/reporting/patients_public.csv"
        before=target.read_bytes()
        policy=self.root/"security/jyothsna_governance_policy.json"
        p=json.loads(policy.read_text());p["patient_reporting_allowlist"].append("full_name");p["restricted_patient_columns"]=[];policy.write_text(json.dumps(p))
        with self.assertRaises(ValueError):governance.export_reporting(self.root)
        self.assertEqual(target.read_bytes(),before)

    def test_spreadsheet_prefixes(self):
        values=["=1+1","+1","-1","@A","  =1","\t=1","\r=1"]
        self.write_rows([dict(self.rows[0],city=v) for v in values])
        governance.export_reporting(self.root)
        with (self.root/"outputs/jyothsna/reporting/patients_public.csv").open(newline="",encoding="utf-8") as f:
            self.assertEqual([r["city"] for r in csv.DictReader(f)],["'"+v for v in values])

    def test_verifier_bad_manifest_path(self):
        path=self.root/"metadata/jyosthna_source_manifest.json"
        manifest=json.loads(path.read_text());manifest["datasets"]["../secret.csv"]=manifest["datasets"].pop("patients.csv")
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError,"expected dataset basenames"):verifier.verify(self.root)

    def test_verifier_rejects_malformed_cdc_even_with_matching_hash(self):
        for path in (PROJECT/"data/landing").glob("*.csv"):shutil.copyfile(path,self.landing/path.name)
        events=json.loads(self.cdc.read_text());events[0]["payload"]["patient_id"]="wrong"
        data=json.dumps(events).encode();self.cdc.write_bytes(data)
        path=self.root/"metadata/jyosthna_source_manifest.json";manifest=json.loads(path.read_text())
        manifest["datasets"]["cdc_changes.json"]["sha256"]=hashlib.sha256(data).hexdigest();path.write_text(json.dumps(manifest))
        with self.assertRaises(ValueError):verifier.verify(self.root)

    def test_malformed_cdc_quarantined(self):
        self.assertEqual(self.run_source(name="cdc_changes")["rows_written"],11)
        events=json.loads(self.cdc.read_text())
        bad=[dict(events[0],operation=[]),dict(events[0],source_sequence=float("nan")),dict(events[0],payload={}),dict(events[0],business_key="wrong")]
        for event in bad:
            with self.subTest(event=event):
                self.cdc.write_text(json.dumps(events+[event]))
                r=self.run_source("incremental","cdc_changes")
                self.assertEqual(r["status"],"FAIL");self.assertIn("SCHEMA_DRIFT",r["error"])
                self.assertEqual(self.sql("select sum(rows_written) from batches"),[(11,)])
        quarantines=list((self.root/"data/quarantine").rglob("cdc_changes.json"));self.assertEqual(len(quarantines),4)

    def test_blank_and_duplicate_keys_quarantined(self):
        self.run_source()
        for bad in ([dict(self.rows[0],patient_id=" ")], [self.rows[0],self.rows[0]]):
            self.write_rows(bad);r=self.run_source("incremental")
            self.assertEqual(r["status"],"FAIL");self.assertIn("SCHEMA_DRIFT",r["error"])
            self.assertEqual(self.sql("select sum(rows_written) from batches"),[(2,)])
        self.assertEqual(len(list((self.root/"data/quarantine").rglob("patients.csv"))),2)

    def test_reverting_snapshot_and_legacy_index_upgrade(self):
        self.run_source()
        changed=[dict(self.rows[0],city="Changed"),self.rows[1]]
        self.write_rows(changed);self.assertEqual(self.run_source("incremental")["rows_written"],1)
        # Simulate the older cumulative index: historical A and current B.
        self.sql("delete from snapshot_index_v2")
        self.sql("insert or ignore into seen values(?,?,1)",("patients",ingest.fingerprint(self.rows[0])))
        self.write_rows(self.rows);self.assertEqual(self.run_source("incremental")["rows_written"],1)
        self.assertEqual(self.run_source("incremental")["rows_written"],0)
        self.assertEqual(self.sql("select sum(rows_written) from batches"),[(4,)])

    def test_retry_delay_validation(self):
        for invalid in (-1,"x",True,float("inf"),float("nan")):
            self.edit_config(retry_delay_seconds=invalid)
            with self.assertRaises(ingest.ValidationError):ingest.load_config(self.root)

    def test_config_aware_cli_verify(self):
        custom=self.root/"alternate.json";cfg=json.loads(self.config.read_text());cfg["state_file"]="checkpoints/alternate.sqlite3";custom.write_text(json.dumps(cfg))
        self.assertEqual(self.run_source(config_path=custom)["rows_written"],2)
        proc=subprocess.run([sys.executable,str(PROJECT/"ingestion/carebridge_ingestion.py"),"verify","--root",str(self.root),"--config",str(custom)],capture_output=True,text=True)
        self.assertEqual(proc.returncode,0,proc.stderr);self.assertIn("aggregate Bronze rows: 2",proc.stdout)
        self.assertFalse(self.dbfile.exists())

    def test_history_audit_separate_from_routine(self):
        self.run_source()
        first=self.root/self.sql("select raw_path from batches")[0][0]
        self.write_rows([dict(self.rows[0],city="Changed"),self.rows[1]])
        self.run_source("incremental")
        first.write_bytes(b"bad")
        self.assertEqual(self.run_source("incremental")["status"],"SKIPPED_UNCHANGED")
        with self.assertRaises(ingest.ValidationError):ingest.verify(self.root)

    def test_free_space_guard_and_retention(self):
        self.edit_config(min_free_bytes=10**30)
        self.assertEqual(self.run_source()["status"],"FAIL")
        self.assertEqual(self.sql("select count(*) from batches"),[(0,)])
        self.edit_config(min_free_bytes=0)
        self.run_source();self.write_rows([dict(self.rows[0],city="Changed"),self.rows[1]]);self.run_source("incremental")
        paths=self.sql("select raw_path,bronze_path from batches order by rowid")
        self.assertEqual(ingest.prune_raw(self.root,1),1)
        self.assertFalse((self.root/paths[0][0]).exists())
        self.assertTrue((self.root/paths[1][0]).exists())
        self.assertTrue(all((self.root/r[1]).exists() for r in paths))
        self.assertEqual(ingest.prune_raw(self.root,1),0)
        ingest.verify(self.root)
        self.assertEqual(self.run_source("incremental")["rows_written"],0)

    def test_streamed_large_csv_without_read_bytes(self):
        self.write_rows([dict(self.rows[0],patient_id=f"P{i:08}") for i in range(25000)])
        with patch.object(Path,"read_bytes",side_effect=AssertionError("Whole-file reads forbidden")):
            self.assertEqual(self.run_source()["rows_written"],25000)
            ingest.verify(self.root)
        self.assertEqual(self.run_source("incremental")["rows_written"],0)

    def test_gitignore_preserves_team_rules(self):
        target=self.root/".gitignore"
        target.write_bytes(b"# existing team rule\r\n/team-local/\r\n")
        self.assertTrue(jyothsna_gitignore.update(self.root))
        once=target.read_bytes()
        self.assertTrue(once.startswith(b"# existing team rule\r\n/team-local/\r\n"))
        self.assertFalse(jyothsna_gitignore.update(self.root))
        self.assertEqual(target.read_bytes(),once)
        self.assertNotIn("/outputs/",jyothsna_gitignore.RULES)
        self.assertNotIn("/data/landing/",jyothsna_gitignore.RULES)

    @unittest.skipIf(sys.platform=="win32","POSIX directory fsync only; Windows uses write-through rename")
    def test_directory_sync_after_rename(self):
        path=self.root/"new"/"artifact"
        real=ingest.sync_directory;calls=[]
        def record(directory):
            calls.append((directory,path.exists()));real(directory)
        with patch.object(ingest,"sync_directory",side_effect=record):
            ingest.atomic_write(path,b"durable")
        self.assertIn((path.parent,True),calls)

if __name__=="__main__":unittest.main(verbosity=2)
