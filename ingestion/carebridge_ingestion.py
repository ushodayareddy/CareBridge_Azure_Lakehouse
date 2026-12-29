"""Metadata-driven local ADF equivalent. Python 3.10+, standard library only.

SQLite holds authoritative committed watermarks, row fingerprints and batch
metadata. A batch is visible to downstream consumers only through the ledger.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

class ValidationError(ValueError):
    """Permanent source or configuration error; no retry with identical bytes."""

class InjectedFailure(RuntimeError):
    """Test-only failure before the transaction commits."""

def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z")

def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")

def sha(data):
    return hashlib.sha256(data).hexdigest()

def atomic_write(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,name=tempfile.mkstemp(prefix=".tmp-",dir=path.parent)
    tmp=Path(name)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(data); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        tmp.unlink(missing_ok=True)

def safe_path(root, relative):
    root=root.resolve(); path=(root/relative).resolve()
    if not path.is_relative_to(root):
        raise ValidationError("Configured path escapes repository root")
    return path

def parse_timestamp(value):
    if not isinstance(value,str): raise ValidationError("SCHEMA_DRIFT: watermark must be a string timestamp")
    try: dt=datetime.fromisoformat(value.replace("Z","+00:00"))
    except ValueError as exc: raise ValidationError("SCHEMA_DRIFT: invalid watermark timestamp") from exc
    if dt.tzinfo is None: raise ValidationError("SCHEMA_DRIFT: watermark timestamp must include UTC offset")
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")

def parse_rows(content,spec):
    cols=spec["columns"]
    try:
        if spec["format"]=="csv":
            reader=csv.DictReader(io.StringIO(content.decode("utf-8-sig"),newline=""),strict=True)
            if reader.fieldnames!=cols:
                raise ValidationError("SCHEMA_DRIFT: CSV header differs from configured ordered schema")
            rows=list(reader)
            if any(None in row or any(v is None for v in row.values()) for row in rows):
                raise ValidationError("SCHEMA_DRIFT: ragged CSV row")
        elif spec["format"]=="json_array":
            rows=json.loads(content.decode("utf-8"),parse_constant=lambda _: (_ for _ in ()).throw(ValidationError("Non-finite JSON number")))
            if not isinstance(rows,list): raise ValidationError("SCHEMA_DRIFT: JSON must be an array")
            for row in rows:
                if not isinstance(row,dict) or set(row)!=set(cols):
                    raise ValidationError("SCHEMA_DRIFT: CDC envelope columns")
                if type(row["source_sequence"]) is not int or row["source_sequence"]<0:
                    raise ValidationError("SCHEMA_DRIFT: source_sequence must be a nonnegative integer")
                if not isinstance(row["payload"],dict) or row["operation"] not in {"INSERT","UPDATE","DELETE"}:
                    raise ValidationError("SCHEMA_DRIFT: malformed CDC payload or operation")
                if not all(isinstance(row[k],str) and row[k] for k in ["entity","business_key"]):
                    raise ValidationError("SCHEMA_DRIFT: CDC entity or key type")
                parse_timestamp(row["event_timestamp"])
        else: raise ValidationError("Unknown source format")
    except (csv.Error,UnicodeError,json.JSONDecodeError) as exc:
        raise ValidationError("SCHEMA_DRIFT: malformed source encoding or record") from exc
    if spec["format"]=="csv" and spec["watermark_column"]:
        for row in rows: parse_timestamp(row[spec["watermark_column"]])
    return rows

def encode_rows(rows,spec):
    if spec["format"]=="json_array":
        return (json.dumps(rows,ensure_ascii=False,indent=2,allow_nan=False)+"\n").encode("utf-8")
    stream=io.StringIO(newline="")
    w=csv.DictWriter(stream,fieldnames=spec["columns"],lineterminator="\n")
    w.writeheader();w.writerows(rows)
    return stream.getvalue().encode("utf-8")

def prefix_hash(rows):
    """Canonical envelope hash, independent of JSON whitespace."""
    h=hashlib.sha256()
    for row in rows: h.update(canonical(row)+b"\n")
    return h.hexdigest()

DDL="""
CREATE TABLE IF NOT EXISTS source_state(
 source TEXT PRIMARY KEY, last_hash TEXT NOT NULL, watermark TEXT,
 row_count INTEGER NOT NULL, prefix_hash TEXT, batch_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS seen(
 source TEXT NOT NULL, fingerprint TEXT NOT NULL, occurrences INTEGER NOT NULL,
 PRIMARY KEY(source,fingerprint));
CREATE TABLE IF NOT EXISTS batches(
 batch_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, source TEXT NOT NULL,
 start_time TEXT NOT NULL, end_time TEXT NOT NULL, source_path TEXT NOT NULL,
 content_sha256 TEXT NOT NULL, raw_path TEXT NOT NULL, bronze_path TEXT,
 bronze_sha256 TEXT, rows_read INTEGER NOT NULL, rows_written INTEGER NOT NULL,
 late_or_tied_rows INTEGER NOT NULL, watermark_before TEXT, watermark_after TEXT,
 mode TEXT NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS attempts(
 id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, source TEXT NOT NULL,
 attempt INTEGER NOT NULL, start_time TEXT NOT NULL, end_time TEXT NOT NULL,
 status TEXT NOT NULL, rows_read INTEGER NOT NULL, rows_written INTEGER NOT NULL,
 error TEXT);
"""
def connect(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    con=sqlite3.connect(path,timeout=30,isolation_level=None)
    con.row_factory=sqlite3.Row
    con.execute("PRAGMA synchronous=FULL")
    con.executescript(DDL)
    return con

def record_attempt(con,run_id,name,attempt,start,status,read=0,written=0,error=None):
    con.execute("INSERT INTO attempts(run_id,source,attempt,start_time,end_time,status,rows_read,rows_written,error) VALUES(?,?,?,?,?,?,?,?,?)",
                (run_id,name,attempt,start,now(),status,read,written,error))

def verify_artifact(root,rel,expected):
    try: actual=sha(safe_path(root,rel).read_bytes())
    except OSError as exc: raise ValidationError("Committed artifact missing; restore from verified source/archive") from exc
    if actual!=expected: raise ValidationError("Committed artifact checksum mismatch; restore before proceeding")

def committed(con,source=None):
    if source:
        return [dict(row) for row in con.execute("SELECT * FROM batches WHERE source=? ORDER BY rowid",(source,))]
    return [dict(row) for row in con.execute("SELECT * FROM batches ORDER BY rowid")]

def check_history(root,con,source=None):
    for row in committed(con,source):
        verify_artifact(root,row["raw_path"],row["content_sha256"])
        if row["bronze_path"]:verify_artifact(root,row["bronze_path"],row["bronze_sha256"])

def extract(con,spec,rows,state):
    name=spec["name"]; old=state["watermark"] if state else None
    if spec["load_type"]=="append_only":
        n=state["row_count"] if state else 0
        if len(rows)<n or (state and prefix_hash(rows[:n])!=state["prefix_hash"]):
            raise ValidationError("CDC_PREFIX_CHANGED: original event prefix must not be rewritten")
        selected=rows[n:]
        max_seq=max([int(old)] if old is not None else [-1])
        for row in selected: max_seq=max(max_seq,row["source_sequence"])
        return selected,str(max_seq) if max_seq>=0 else None,0,prefix_hash(rows),{}
    fingerprints=Counter()
    selected=[];late=0;new=old
    previous={r["fingerprint"]:r["occurrences"] for r in con.execute("SELECT fingerprint,occurrences FROM seen WHERE source=?",(name,))}
    wm=spec["watermark_column"]
    for row in rows:
        hash_=sha(canonical(row)); fingerprints[hash_]+=1
        ts=parse_timestamp(row[wm]) if wm else None
        if ts is not None and (new is None or ts>new):new=ts
        # Full snapshot scan in this local adapter: fingerprints catch tied/late
        # unseen rows, even when their timestamp precedes a committed watermark.
        if fingerprints[hash_]>previous.get(hash_,0):
            selected.append(row)
            if old is not None and ts is not None and ts<=old:late+=1
    return selected,new,late,None,fingerprints

def source_path(root,spec,input_root):
    if input_root is None:return safe_path(root,spec["path"])
    return safe_path(input_root,Path(spec["path"]).name)

def process_source(root,cfg,spec,con,run_id,attempt,mode,input_root,fail_source):
    name=spec["name"]; begin=now(); created=[]; read=0; content=None
    # One OS-backed SQLite write transaction serializes all cooperative writers.
    con.execute("BEGIN IMMEDIATE")
    try:
        path=source_path(root,spec,input_root)
        content=path.read_bytes()
        content_hash=sha(content)
        state=con.execute("SELECT * FROM source_state WHERE source=?",(name,)).fetchone()
        check_history(root,con,name)
        if state and state["last_hash"]==content_hash:
            record_attempt(con,run_id,name,attempt,begin,"SKIPPED_UNCHANGED",state["row_count"],0)
            con.commit()
            return {"source":name,"status":"SKIPPED_UNCHANGED","rows_read":state["row_count"],"rows_written":0,"watermark":state["watermark"]}
        if mode=="full" and state:
            raise ValidationError("FULL_ALREADY_COMMITTED: use incremental for changed sources")
        if mode=="incremental" and not state:
            raise ValidationError("INITIAL_FULL_REQUIRED: run full before incremental")
        if not state and input_root is None:
            manifest=json.loads(safe_path(root,cfg["initial_manifest"]).read_text(encoding="utf-8"))
            expected=manifest["datasets"].get(path.name)
            # Newly configured sources need no prior manifest entry.
            if expected and expected["sha256"]!=content_hash:
                raise ValidationError("INITIAL_CHECKSUM_MISMATCH: source differs from the agreed baseline")
        rows=parse_rows(content,spec); read=len(rows)
        selected,watermark,late,prefix,fingerprints=extract(con,spec,rows,state)
        bid="jyothsna-"+uuid.uuid4().hex
        partition=Path(f"source={name}")/f"ingest_date={begin[:10]}"/f"batch_id={bid}"
        raw_dir=safe_path(root,Path(cfg["archive_root"])/partition)
        bronze_dir=safe_path(root,Path(cfg["bronze_root"])/partition)
        # Paths are unique per attempt and never overwrite prior committed batches.
        raw_dir.mkdir(parents=True,exist_ok=False);created.append(raw_dir)
        raw=raw_dir/path.name; atomic_write(raw,content)
        bronze=None; bronze_hash=None
        if selected:
            bronze_dir.mkdir(parents=True,exist_ok=False);created.append(bronze_dir)
            bronze=bronze_dir/path.name; out=encode_rows(selected,spec);atomic_write(bronze,out);bronze_hash=sha(out)
        # Injection point: persisted files exist but state has NOT committed.
        if name==fail_source: raise InjectedFailure("INJECTED_BEFORE_WATERMARK_COMMIT")
        old=state["watermark"] if state else None
        raw_rel=raw.relative_to(root).as_posix()
        bronze_rel=bronze.relative_to(root).as_posix() if bronze else None
        con.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (bid,run_id,name,begin,now(),spec["path"],content_hash,raw_rel,bronze_rel,
                     bronze_hash,read,len(selected),late,old,watermark,mode,"COMMITTED"))
        if spec["load_type"]=="snapshot_diff":
            # Non-timestamped snapshots compare with the immediately prior
            # snapshot (A -> B -> A must emit the returning A).
            con.execute("DELETE FROM seen WHERE source=?",(name,))
        if fingerprints:
            con.executemany("INSERT INTO seen VALUES(?,?,?) ON CONFLICT(source,fingerprint) DO UPDATE SET occurrences=max(occurrences,excluded.occurrences)",
                            [(name,k,v) for k,v in fingerprints.items()])
        con.execute("INSERT INTO source_state VALUES(?,?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET last_hash=excluded.last_hash,watermark=excluded.watermark,row_count=excluded.row_count,prefix_hash=excluded.prefix_hash,batch_id=excluded.batch_id",
                    (name,content_hash,watermark,read,prefix,bid))
        record_attempt(con,run_id,name,attempt,begin,"PASS",read,len(selected))
        con.commit()
        return {"source":name,"status":"PASS","batch_id":bid,"rows_read":read,"rows_written":len(selected),"late_or_tied_rows":late,"watermark_before":old,"watermark":watermark}
    except BaseException as exc:
        # A commit that returned an exception may be ambiguous. Never remove files
        # if the transaction is no longer active; report, then verify ledger.
        if con.in_transaction:
            con.rollback()
            for directory in reversed(created):shutil.rmtree(directory,ignore_errors=True)
        error=str(exc) if isinstance(exc,(ValidationError,InjectedFailure)) else type(exc).__name__
        if isinstance(exc,ValidationError) and "SCHEMA_DRIFT" in error and content is not None:
            # Preserve the malformed ORIGINAL bytes in a restricted quarantine,
            # not as a committed Bronze batch. No source field values enter logs.
            try:
                q=safe_path(root,Path(cfg["quarantine_root"])/f"source={name}"/f"run_id={run_id}"/f"attempt={attempt}")
                atomic_write(q/Path(spec["path"]).name,content)
                atomic_write(q/"reason.json",canonical({"source":name,"run_id":run_id,"reason":error,"sha256":sha(content)}))
                error+="; quarantined at "+q.relative_to(root).as_posix()
            except OSError:
                error+="; quarantine write failed (original extract unchanged)"
        record_attempt(con,run_id,name,attempt,begin,"FAIL",read,0,error)
        raise

def export_state(root,cfg,con):
    """Projection only. A corrupt/exported watermark NEVER controls extraction."""
    out=safe_path(root,cfg["runtime_dir"])
    con.execute("BEGIN IMMEDIATE")
    try:
        state={r["source"]:dict(r) for r in con.execute("SELECT * FROM source_state ORDER BY source")}
        batches=committed(con)
        attempts=[dict(r) for r in con.execute("SELECT * FROM attempts ORDER BY id")]
        atomic_write(out/"watermarks.json",(json.dumps(state,indent=2)+"\n").encode())
        atomic_write(out/"committed_batches.json",(json.dumps(batches,indent=2)+"\n").encode())
        atomic_write(safe_path(root,cfg["run_log"]),b"".join(canonical(r)+b"\n" for r in attempts))
        con.commit()
    except BaseException:
        if con.in_transaction:con.rollback()
        raise

def load_config(root,path=None):
    cfg=json.loads((path or root/"config/jyothsna_ingestion.json").read_text(encoding="utf-8"))
    if not isinstance(cfg["max_attempts"],int) or not 1<=cfg["max_attempts"]<=5:raise ValidationError("Invalid retry bound")
    names=set()
    for spec in cfg["datasets"]:
        name=spec["name"]
        if not re.fullmatch(r"[a-z][a-z0-9_]*",name) or name in names:raise ValidationError("Invalid or duplicate source name")
        names.add(name)
        safe_path(root,spec["path"])
    return cfg

def run(root,mode="full",sources=None,input_root=None,fail_source=None,config_path=None):
    root=Path(root).resolve();cfg=load_config(root,config_path)
    if input_root is not None:input_root=Path(input_root).resolve()
    run_id=uuid.uuid4().hex;results=[]
    chosen=[s for s in cfg["datasets"] if not sources or s["name"] in sources]
    if sources and set(sources)!={s["name"] for s in chosen}:raise ValidationError("Unknown requested source")
    if fail_source and fail_source not in {s["name"] for s in chosen}:raise ValidationError("Failure source not selected")
    con=connect(safe_path(root,cfg["state_file"]))
    try:
        for spec in chosen:
            for attempt in range(1,cfg["max_attempts"]+1):
                try:
                    result=process_source(root,cfg,spec,con,run_id,attempt,mode,input_root,fail_source)
                    break
                except Exception as exc:
                    # Only transient OS/SQLite operational errors merit bounded retry.
                    retry=isinstance(exc,(OSError,sqlite3.OperationalError)) and not isinstance(exc,FileNotFoundError)
                    if retry and attempt<cfg["max_attempts"]:
                        time.sleep(cfg["retry_delay_seconds"]*(2**(attempt-1)));continue
                    result={"source":spec["name"],"status":"FAIL","rows_written":0,
                            "error":str(exc) if isinstance(exc,(ValidationError,InjectedFailure)) else type(exc).__name__}
                    break
            results.append(result);print(json.dumps(result),flush=True)
        export_state(root,cfg,con)
        print("RUN",run_id,"rows_written",sum(r["rows_written"] for r in results),"status","FAIL" if any(r["status"]=="FAIL" for r in results) else "PASS",flush=True)
        return results
    finally:con.close()

def verify(root):
    root=Path(root).resolve(); cfg=load_config(root);con=connect(safe_path(root,cfg["state_file"]))
    try:
        con.execute("BEGIN IMMEDIATE")
        check_history(root,con)
        rows=committed(con);state=list(con.execute("SELECT * FROM source_state"))
        if not rows:raise ValidationError("No committed batches")
        for s in state:
            latest=con.execute("SELECT * FROM batches WHERE batch_id=?",(s["batch_id"],)).fetchone()
            if not latest or latest["watermark_after"]!=s["watermark"] or latest["content_sha256"]!=s["last_hash"]:
                raise ValidationError("Inconsistent authoritative watermark")
        con.commit()
        export_state(root,cfg,con)
        print(f"PASS verified {len(rows)} committed batches across {len(state)} sources; raw/Bronze hashes and watermark ledger consistent")
        print("PASS aggregate Bronze rows:",sum(r["rows_written"] for r in rows))
    finally:con.close()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["full","incremental","verify"])
    p.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    p.add_argument("--sources",nargs="+")
    p.add_argument("--input-root",type=Path)
    p.add_argument("--config",type=Path)
    p.add_argument("--fail-source",help="Test-only injected failure before watermark commit")
    a=p.parse_args()
    if a.mode=="verify":verify(a.root);return 0
    results=run(a.root,a.mode,a.sources,a.input_root,a.fail_source,a.config)
    return int(any(r["status"]=="FAIL" for r in results))
if __name__=="__main__":raise SystemExit(main())
