"""Regression tests for Mission A/B/G on isolated synthetic project copies."""
import csv
import json
import shutil
import sqlite3
from contextlib import closing
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

PROJECT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(PROJECT))
from ingestion import carebridge_ingestion as ingest
from ingestion import carebridge_drills as drills
from security import carebridge_governance as governance

class IngestionTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix="carebridge-test-")
        self.root=Path(self.tmp.name)
        for rel in ["config/jyothsna_ingestion.json","metadata/jyosthna_source_manifest.json",
                    "data/landing/patients.csv","data/landing/cdc_changes.json",
                    "security/jyothsna_governance_policy.json"]:
            target=self.root/rel;target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(PROJECT/rel,target)
        cfg=self.root/"config/jyothsna_ingestion.json";c=json.loads(cfg.read_text());c["retry_delay_seconds"]=0;cfg.write_text(json.dumps(c))
    def tearDown(self):self.tmp.cleanup()
    def run_source(self,source="patients",mode="full",**kw):
        return ingest.run(self.root,mode,[source],**kw)[0]
    def db(self,sql):
        with closing(sqlite3.connect(self.root/"checkpoints/jyothsna_ingestion.sqlite3")) as con:return con.execute(sql).fetchall()
    def test_full_replay_and_hashes(self):
        self.assertEqual(self.run_source()["rows_written"],5000)
        self.assertEqual(self.run_source()["status"],"SKIPPED_UNCHANGED")
        ingest.verify(self.root)
        self.assertEqual(self.db("select count(*) from batches"),[(1,)])
    def test_recovery_tied_late_and_schema_drift(self):
        drills.drill(PROJECT)
    def test_exact_raw_archive_bytes(self):
        self.run_source()
        raw=self.db("select raw_path from batches")[0][0]
        self.assertEqual((self.root/raw).read_bytes(),(self.root/"data/landing/patients.csv").read_bytes())
    def test_cdc_append_and_prefix_rewrite(self):
        self.assertEqual(self.run_source("cdc_changes")["rows_written"],11)
        src=self.root/"data/landing/cdc_changes.json"
        rows=json.loads(src.read_text());alt=self.root/"new";alt.mkdir()
        # Deliver a lower-sequence duplicate after the high-water sequence. Ingestion
        # preserves it; downstream CDC ordering/dedup belongs to Mission D.
        (alt/src.name).write_text(json.dumps(rows+[rows[0]]))
        self.assertEqual(self.run_source("cdc_changes","incremental",input_root=alt)["rows_written"],1)
        self.assertEqual(self.run_source("cdc_changes","incremental",input_root=alt)["rows_written"],0)
        rows[0]["payload"]["city"]="Corrupted old prefix"
        (alt/src.name).write_text(json.dumps(rows+[rows[0]]))
        self.assertEqual(self.run_source("cdc_changes","incremental",input_root=alt)["status"],"FAIL")
        self.assertEqual(self.db("select sum(rows_written) from batches"),[(12,)])
    def test_concurrent_runs_are_serialized(self):
        script=PROJECT/"ingestion/carebridge_ingestion.py"
        command=[sys.executable,str(script),"full","--root",str(self.root),"--sources","patients"]
        one=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        two=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        a,err_a=one.communicate(timeout=60);b,err_b=two.communicate(timeout=60)
        self.assertEqual((one.returncode,two.returncode),(0,0),a+b+err_a+err_b)
        self.assertEqual(self.db("select sum(rows_written),count(*) from batches"),[(5000,1)])
    def test_transient_retry_bounded(self):
        original=ingest.atomic_write;counter=0
        def flaky(path,data):
            nonlocal counter
            if "batch_id=" in str(path) and counter<2:counter+=1;raise OSError("test transient write")
            return original(path,data)
        with patch.object(ingest,"atomic_write",side_effect=flaky):
            self.assertEqual(self.run_source()["rows_written"],5000)
        self.assertEqual(self.db("select status from attempts order by id"),[("FAIL",),("FAIL",),("PASS",)])
        self.assertEqual(self.db("select count(*) from batches"),[(1,)])
    def test_fails_closed_on_corrupted_committed_batch(self):
        self.run_source()
        bronze=self.root/self.db("select bronze_path from batches")[0][0]
        bronze.write_bytes(b"corruption")
        self.assertEqual(self.run_source()["status"],"FAIL")
        with self.assertRaises(ingest.ValidationError):ingest.verify(self.root)
    def test_manifest_mismatch_does_not_commit(self):
        with (self.root/"data/landing/patients.csv").open("ab") as f:f.write(b"\n")
        self.assertEqual(self.run_source()["status"],"FAIL")
        self.assertEqual(self.db("select count(*) from batches"),[(0,)])
    def test_full_to_incremental_explicit_and_config_onboarding(self):
        self.assertEqual(self.run_source(mode="incremental")["status"],"FAIL")
        p=self.root/"data/landing/new_source.csv";p.write_text("id,value\n1,synthetic\n")
        config=self.root/"config/jyothsna_ingestion.json"
        cfg=json.loads(config.read_text());cfg["datasets"].append({"name":"new_source","path":"data/landing/new_source.csv","format":"csv","load_type":"snapshot_diff","watermark_column":None,"columns":["id","value"],"business_key":"id"});config.write_text(json.dumps(cfg))
        self.assertEqual(self.run_source("new_source")["rows_written"],1)
        self.assertEqual(self.run_source("new_source","incremental")["rows_written"],0)
        p.write_text("id,value\n1,changed\n")
        self.assertEqual(self.run_source("new_source","incremental")["rows_written"],1)
        p.write_text("id,value\n1,synthetic\n")
        self.assertEqual(self.run_source("new_source","incremental")["rows_written"],1)
    def test_governance_projection_and_denied_roles(self):
        self.assertEqual(governance.export_reporting(self.root),5000)
        content=governance.read_zone(self.root,"analytics","reporting","patients_public.csv").decode()
        self.assertNotIn("full_name",content.splitlines()[0])
        self.assertNotIn("date_of_birth",content.splitlines()[0])
        for zone in ["landing","bronze","quarantine"]:
            with self.assertRaises(PermissionError):governance.read_zone(self.root,"analytics",zone,"patients.csv")
        with self.assertRaises(PermissionError):governance.read_zone(self.root,"analytics","reporting","../../../data/landing/patients.csv")
        with self.assertRaises(PermissionError):governance.read_zone(self.root,"unknown","reporting","patients_public.csv")
if __name__=="__main__":unittest.main(verbosity=2)
