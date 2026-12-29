"""Metadata-driven local ADF equivalent. Python 3.10+, standard library only.

SQLite holds authoritative committed watermarks, row fingerprints and batch
metadata. A batch is visible to downstream consumers only through the ledger.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import io
import math
import sys
import json
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Direct script execution and package imports both use the same CDC contract.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from data_generation.carebridge_contract import ContractError, MAX_SOURCE_BYTES, strict_decoder, timestamp, validate_cdc
from ingestion.jyothsna_run_lock import repository_lock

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

def sync_directory(path):
    if os.name != "nt":
        fd=os.open(path,os.O_RDONLY | getattr(os,"O_DIRECTORY",0))
        try: os.fsync(fd)
        finally: os.close(fd)

def durable_replace(tmp,path):
    if os.name=="nt":
        # Windows does not expose POSIX directory fsync. Request a write-through
        # rename instead of claiming identical power-loss semantics.
        import ctypes
        move=ctypes.WinDLL("kernel32",use_last_error=True).MoveFileExW
        move.argtypes=[ctypes.c_wchar_p,ctypes.c_wchar_p,ctypes.c_uint]
        move.restype=ctypes.c_int
        if not move(str(tmp),str(path),0x1 | 0x8):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.replace(tmp,path)
        sync_directory(path.parent)

def durable_mkdir(path):
    missing=[]
    ancestor=path
    while not ancestor.exists():
        missing.append(ancestor)
        ancestor=ancestor.parent
    for directory in reversed(missing):
        directory.mkdir(exist_ok=True)
        sync_directory(directory.parent)

def atomic_write(path, data):
    durable_mkdir(path.parent)
    fd,name=tempfile.mkstemp(prefix=".tmp-",dir=path.parent)
    tmp=Path(name)
    try:
        with os.fdopen(fd,"wb") as f:
            if callable(data): data(f)
            else: f.write(data)
            f.flush(); os.fsync(f.fileno())
        durable_replace(tmp,path)
    finally:
        tmp.unlink(missing_ok=True)

def file_chunks(path, limit=None):
    info=path.stat()
    if not stat.S_ISREG(info.st_mode) or (limit is not None and info.st_size>limit):
        raise ValidationError("Input must be a bounded regular file")
    total=0
    with path.open("rb") as handle:
        for chunk in iter(lambda:handle.read(256*1024),b""):
            total+=len(chunk)
            if limit is not None and total>limit:
                raise ValidationError("Source exceeds size limit")
            yield chunk

def file_hash(path,limit=None):
    h=hashlib.sha256()
    for chunk in file_chunks(path,limit): h.update(chunk)
    return h.hexdigest()

def copy_file(path,output,limit=None):
    for chunk in file_chunks(path,limit): output.write(chunk)

def safe_path(root, relative):
    root=root.resolve(); path=(root/relative).resolve()
    if not path.is_relative_to(root):
        raise ValidationError("Configured path escapes repository root")
    return path

def parse_timestamp(value):
    try:
        return timestamp(value)
    except ContractError as exc:
        raise ValidationError("SCHEMA_DRIFT: invalid watermark timestamp") from exc

def iter_json_array(stream):
    """Incremental decoder: keep at most one bounded CDC event plus a chunk."""
    decoder=strict_decoder()
    buffer=""; eof=False
    max_event=2*1024*1024
    def refill():
        nonlocal buffer,eof
        chunk=stream.read(65536)
        if chunk: buffer+=chunk
        else: eof=True
    def trim():
        nonlocal buffer
        while True:
            buffer=buffer.lstrip()
            if buffer or eof: return
            refill()
    def consume(ch):
        nonlocal buffer
        trim()
        if not buffer.startswith(ch): raise ContractError("Malformed CDC array")
        buffer=buffer[1:]
    consume("[")
    trim()
    if buffer.startswith("]"):
        consume("]")
    else:
        while True:
            trim()
            if not buffer.startswith("{"): raise ContractError("CDC event must be an object")
            while True:
                try: row,end=decoder.raw_decode(buffer); break
                except json.JSONDecodeError as exc:
                    if eof or len(buffer)>max_event: raise ContractError("Malformed or oversized CDC event") from exc
                    refill()
            if end>max_event: raise ContractError("Oversized CDC event")
            buffer=buffer[end:]
            yield validate_cdc([row])[0]
            trim()
            if buffer.startswith("]"):
                consume("]"); break
            consume(",")
    trim()
    if buffer or not eof: raise ContractError("Trailing CDC content")

def parse_rows(path,spec):
    """Yield validated rows; no whole-file decoding or materialized row list."""
    cols=spec["columns"]
    try:
        with path.open("r",encoding="utf-8-sig",newline="") as stream:
            if spec["format"]=="csv":
                reader=csv.DictReader(stream,strict=True)
                if reader.fieldnames!=cols:
                    raise ValidationError("SCHEMA_DRIFT: CSV header differs from configured ordered schema")
                for row in reader:
                    if None in row or any(v is None for v in row.values()):
                        raise ValidationError("SCHEMA_DRIFT: ragged CSV row")
                    if not row[spec["business_key"]].strip():
                        raise ValidationError("SCHEMA_DRIFT: blank business key")
                    if spec["watermark_column"]: parse_timestamp(row[spec["watermark_column"]])
                    yield row
            elif spec["format"]=="json_array":
                yield from iter_json_array(stream)
            else: raise ValidationError("Unknown source format")
    except (ContractError,csv.Error,UnicodeError,RecursionError,ValueError) as exc:
        if isinstance(exc,ValidationError): raise
        raise ValidationError("SCHEMA_DRIFT: invalid source encoding, structure or contract") from exc

def fingerprint(row):
    return sha(canonical(row))

def stage_snapshot(con,spec,rows):
    """Disk-backed keys/fingerprints; duplicate CSV keys fail before publication."""
    con.execute("CREATE TEMP TABLE IF NOT EXISTS next_snapshot (business_key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL UNIQUE)")
    con.execute("DELETE FROM next_snapshot")
    for row in rows:
        try:
            con.execute("INSERT INTO next_snapshot VALUES(?,?)",(row[spec["business_key"]],fingerprint(row)))
        except sqlite3.IntegrityError as exc:
            raise ValidationError("SCHEMA_DRIFT: duplicate business key") from exc
        yield row

def ensure_snapshot_index(root,con,spec,state):
    # Upgrade legacy cumulative fingerprint state using the most recent raw
    # snapshot. Never infer current state from every historical fingerprint.
    name=spec["name"]
    if not state or con.execute("SELECT 1 FROM snapshot_index_v2 WHERE source=?",(name,)).fetchone():return
    prior=con.execute("SELECT raw_path FROM batches WHERE batch_id=?",(state["batch_id"],)).fetchone()
    if prior is None: raise ValidationError("Current snapshot archive missing")
    con.execute("DELETE FROM seen WHERE source=?",(name,))
    for row in stage_snapshot(con,spec,parse_rows(safe_path(root,prior["raw_path"]),spec)):
        con.execute("INSERT INTO seen VALUES(?,?,1)",(name,fingerprint(row)))
    con.execute("INSERT INTO snapshot_index_v2 VALUES(?)",(name,))

def write_extract(con,spec,raw,output,state,stats):
    name=spec["name"];old=state["watermark"] if state else None
    stats.update(read=0,written=0,late=0,watermark=old,prefix=None)
    if spec["load_type"]=="append_only":
        n=state["row_count"] if state else 0
        h=hashlib.sha256()
        max_seq=int(old) if old is not None else -1
        if n==0 and state and h.hexdigest()!=state["prefix_hash"]:
            raise ValidationError("CDC_PREFIX_CHANGED: invalid prior prefix")
        output.write(b"[")
        for row in parse_rows(raw,spec):
            stats["read"]+=1
            h.update(canonical(row)+b"\n")
            if stats["read"]==n and state and h.hexdigest()!=state["prefix_hash"]:
                raise ValidationError("CDC_PREFIX_CHANGED: original event prefix must not be rewritten")
            if stats["read"]>n:
                output.write((b",\n" if stats["written"] else b"\n")+canonical(row))
                stats["written"]+=1
                max_seq=max(max_seq,row["source_sequence"])
        if stats["read"]<n: raise ValidationError("CDC_PREFIX_CHANGED: original event prefix must not be truncated")
        output.write(b"\n]\n")
        stats["watermark"]=str(max_seq) if max_seq>=0 else None
        stats["prefix"]=h.hexdigest()
        return
    wm=spec["watermark_column"]
    text=io.TextIOWrapper(output,encoding="utf-8",newline="")
    try:
        writer=csv.DictWriter(text,fieldnames=spec["columns"],lineterminator="\n")
        writer.writeheader()
        for row in stage_snapshot(con,spec,parse_rows(raw,spec)):
            stats["read"]+=1
            ts=parse_timestamp(row[wm]) if wm else None
            if ts is not None and (stats["watermark"] is None or ts>stats["watermark"]):stats["watermark"]=ts
            if not con.execute("SELECT 1 FROM seen WHERE source=? AND fingerprint=?",(name,fingerprint(row))).fetchone():
                writer.writerow(row);stats["written"]+=1
                if old is not None and ts is not None and ts<=old:stats["late"]+=1
        text.flush()
    finally:
        text.detach()

DDL="""
CREATE TABLE IF NOT EXISTS source_state(
 source TEXT PRIMARY KEY, last_hash TEXT NOT NULL, watermark TEXT,
 row_count INTEGER NOT NULL, prefix_hash TEXT, batch_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS seen(
 source TEXT NOT NULL, fingerprint TEXT NOT NULL, occurrences INTEGER NOT NULL,
 PRIMARY KEY(source,fingerprint));
CREATE TABLE IF NOT EXISTS snapshot_index_v2(source TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS raw_pruned(batch_id TEXT PRIMARY KEY, pruned_at TEXT NOT NULL);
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
    con.execute("PRAGMA temp_store=FILE")
    con.execute("PRAGMA cache_size=-8192")
    con.executescript(DDL)
    return con

def record_attempt(con,run_id,name,attempt,start,status,read=0,written=0,error=None):
    con.execute("INSERT INTO attempts(run_id,source,attempt,start_time,end_time,status,rows_read,rows_written,error) VALUES(?,?,?,?,?,?,?,?,?)",
                (run_id,name,attempt,start,now(),status,read,written,error))

def verify_artifact(root,rel,expected):
    try: actual=file_hash(safe_path(root,rel))
    except OSError as exc: raise ValidationError("Committed artifact missing; restore from verified source/archive") from exc
    if actual!=expected: raise ValidationError("Committed artifact checksum mismatch; restore before proceeding")

def committed(con,source=None):
    if source:
        return [dict(row) for row in con.execute("SELECT * FROM batches WHERE source=? ORDER BY rowid",(source,))]
    return [dict(row) for row in con.execute("SELECT * FROM batches ORDER BY rowid")]

def check_history(root,con,source=None):
    pruned=0
    for row in committed(con,source):
        raw=safe_path(root,row["raw_path"])
        retired=con.execute("SELECT 1 FROM raw_pruned WHERE batch_id=?",(row["batch_id"],)).fetchone()
        if retired and not raw.exists(): pruned+=1
        else: verify_artifact(root,row["raw_path"],row["content_sha256"])
        if row["bronze_path"]:verify_artifact(root,row["bronze_path"],row["bronze_sha256"])
    return pruned

def storage_check(root,cfg,path):
    size=path.stat().st_size
    minimum=cfg.get("min_free_bytes",64*1024*1024)
    # Conservative budget for raw, Bronze and transactional index. Check each
    # storage volume; a change in free space later can still cause a safe failure.
    for loc in (root, safe_path(root,cfg["archive_root"]),safe_path(root,cfg["bronze_root"]),safe_path(root,cfg["state_file"]).parent):
        while not loc.exists():loc=loc.parent
        if shutil.disk_usage(loc).free < minimum+size*4:
            raise ValidationError("Insufficient free storage; archive old raw snapshots before retry")

def source_path(root,spec,input_root):
    if input_root is None:return safe_path(root,spec["path"])
    return safe_path(input_root,Path(spec["path"]).name)

def process_source(root,cfg,spec,con,run_id,attempt,mode,input_root,fail_source):
    name=spec["name"]; begin=now(); created=[]; raw=None; commit_started=False
    stats={"read":0,"written":0}
    try:
        path=source_path(root,spec,input_root)
        content_hash=file_hash(path,MAX_SOURCE_BYTES)
        con.execute("BEGIN IMMEDIATE")
        state=con.execute("SELECT * FROM source_state WHERE source=?",(name,)).fetchone()
        if state:
            latest=con.execute("SELECT * FROM batches WHERE batch_id=? AND source=?",(state["batch_id"],name)).fetchone()
            if not latest: raise ValidationError("Missing current committed batch")
            verify_artifact(root,latest["raw_path"],latest["content_sha256"])
            if latest["bronze_path"]: verify_artifact(root,latest["bronze_path"],latest["bronze_sha256"])
        if state and state["last_hash"]==content_hash:
            record_attempt(con,run_id,name,attempt,begin,"SKIPPED_UNCHANGED",state["row_count"],0)
            con.commit()
            return {"source":name,"status":"SKIPPED_UNCHANGED","rows_read":state["row_count"],"rows_written":0,"watermark":state["watermark"]}
        if mode=="full" and state: raise ValidationError("FULL_ALREADY_COMMITTED: use incremental for changed sources")
        if mode=="incremental" and not state: raise ValidationError("INITIAL_FULL_REQUIRED: run full before incremental")
        if not state and input_root is None:
            manifest=json.loads(safe_path(root,cfg["initial_manifest"]).read_text(encoding="utf-8"))
            expected=manifest["datasets"].get(path.name)
            if expected and expected["sha256"]!=content_hash:
                raise ValidationError("INITIAL_CHECKSUM_MISMATCH: source differs from the agreed baseline")
        storage_check(root,cfg,path)
        bid="jyothsna-"+uuid.uuid4().hex
        partition=Path(f"source={name}")/f"ingest_date={begin[:10]}"/f"batch_id={bid}"
        raw_dir=safe_path(root,Path(cfg["archive_root"])/partition)
        bronze_dir=safe_path(root,Path(cfg["bronze_root"])/partition)
        durable_mkdir(raw_dir);created.append(raw_dir)
        raw=raw_dir/path.name
        atomic_write(raw,lambda output:copy_file(path,output,MAX_SOURCE_BYTES))
        if file_hash(raw,MAX_SOURCE_BYTES)!=content_hash:
            raise ValidationError("SOURCE_CHANGED_DURING_READ: retry with a stable snapshot")
        if spec["format"]=="csv":ensure_snapshot_index(root,con,spec,state)
        durable_mkdir(bronze_dir);created.append(bronze_dir)
        bronze=bronze_dir/path.name
        atomic_write(bronze,lambda output:write_extract(con,spec,raw,output,state,stats))
        if not stats["written"]:
            bronze.unlink();sync_directory(bronze_dir)
            bronze=None
        bronze_hash=file_hash(bronze) if bronze else None
        verify_artifact(root,raw.relative_to(root).as_posix(),content_hash)
        if bronze:verify_artifact(root,bronze.relative_to(root).as_posix(),bronze_hash)
        if name==fail_source: raise InjectedFailure("INJECTED_BEFORE_WATERMARK_COMMIT")
        old=state["watermark"] if state else None
        con.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (bid,run_id,name,begin,now(),spec["path"],content_hash,raw.relative_to(root).as_posix(),
                     bronze.relative_to(root).as_posix() if bronze else None,bronze_hash,stats["read"],stats["written"],stats["late"],old,stats["watermark"],mode,"COMMITTED"))
        if spec["format"]=="csv":
            con.execute("DELETE FROM seen WHERE source=?",(name,))
            con.execute("INSERT INTO seen SELECT ?,fingerprint,1 FROM next_snapshot",(name,))
            con.execute("INSERT OR IGNORE INTO snapshot_index_v2 VALUES(?)",(name,))
        con.execute("INSERT INTO source_state VALUES(?,?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET last_hash=excluded.last_hash,watermark=excluded.watermark,row_count=excluded.row_count,prefix_hash=excluded.prefix_hash,batch_id=excluded.batch_id",
                    (name,content_hash,stats["watermark"],stats["read"],stats["prefix"],bid))
        record_attempt(con,run_id,name,attempt,begin,"PASS",stats["read"],stats["written"])
        commit_started=True
        con.commit()
        return {"source":name,"status":"PASS","batch_id":bid,"rows_read":stats["read"],"rows_written":stats["written"],"late_or_tied_rows":stats["late"],"watermark_before":old,"watermark":stats["watermark"]}
    except BaseException as exc:
        error=str(exc) if isinstance(exc,(ValidationError,InjectedFailure)) else type(exc).__name__
        if isinstance(exc,ValidationError) and "SCHEMA_DRIFT" in error and raw is not None and raw.is_file():
            try:
                q=safe_path(root,Path(cfg["quarantine_root"])/f"source={name}"/f"run_id={run_id}"/f"attempt={attempt}")
                atomic_write(q/Path(spec["path"]).name,lambda output:copy_file(raw,output,MAX_SOURCE_BYTES))
                atomic_write(q/"reason.json",canonical({"source":name,"run_id":run_id,"reason":error,"sha256":file_hash(raw)}))
                error+="; quarantined at "+q.relative_to(root).as_posix()
            except OSError:
                error+="; quarantine write failed (original extract unchanged)"
        # Do not delete files after an ambiguous commit.
        active=con.in_transaction
        if active:con.rollback()
        if active or not commit_started:
            for directory in reversed(created):shutil.rmtree(directory,ignore_errors=True)
        record_attempt(con,run_id,name,attempt,begin,"FAIL",stats["read"],0,error)
        raise

def export_state(root,cfg,con):
    """Projection only. A corrupt/exported watermark NEVER controls extraction."""
    out=safe_path(root,cfg["runtime_dir"])
    con.execute("BEGIN IMMEDIATE")
    try:
        state={r["source"]:dict(r) for r in con.execute("SELECT * FROM source_state ORDER BY source")}
        batches=committed(con)
        attempts=[dict(r) for r in con.execute("SELECT * FROM attempts ORDER BY id")]
        retired=[dict(r) for r in con.execute("SELECT * FROM raw_pruned ORDER BY pruned_at")]
        atomic_write(out/"raw_retention.json",(json.dumps(retired,indent=2)+"\n").encode())
        atomic_write(out/"watermarks.json",(json.dumps(state,indent=2)+"\n").encode())
        atomic_write(out/"committed_batches.json",(json.dumps(batches,indent=2)+"\n").encode())
        atomic_write(safe_path(root,cfg["run_log"]),b"".join(canonical(r)+b"\n" for r in attempts))
        con.commit()
    except BaseException:
        if con.in_transaction:con.rollback()
        raise

def load_config(root,path=None):
    cfg=json.loads((path or root/"config/jyothsna_ingestion.json").read_text(encoding="utf-8"))
    if type(cfg["max_attempts"]) is not int or not 1<=cfg["max_attempts"]<=5:raise ValidationError("Invalid retry bound")
    delay=cfg.get("retry_delay_seconds")
    if type(delay) not in (int,float) or not 0<=delay<=3600 or not math.isfinite(delay):
        raise ValidationError("Invalid retry delay (must be a finite nonnegative number up to 3600 seconds)")
    if type(cfg.get("min_free_bytes",64*1024*1024)) is not int or cfg.get("min_free_bytes",64*1024*1024)<0:raise ValidationError("Invalid minimum free storage")
    names=set()
    for spec in cfg["datasets"]:
        name=spec["name"]
        if not re.fullmatch(r"[a-z][a-z0-9_]*",name) or name in names:raise ValidationError("Invalid or duplicate source name")
        names.add(name)
        safe_path(root,spec["path"])
        cols=spec["columns"]
        if not isinstance(cols,list) or not cols or any(not isinstance(c,str) or not c for c in cols) or len(set(cols))!=len(cols):raise ValidationError("Invalid configured columns")
        if spec["format"]=="csv":
            if spec["business_key"] not in cols or (spec["watermark_column"] is not None and spec["watermark_column"] not in cols) or spec["load_type"] not in ("incremental_snapshot","snapshot_diff"):
                raise ValidationError("Invalid CSV key, watermark or load type")
        elif spec["format"]!="json_array" or spec["load_type"]!="append_only":
            raise ValidationError("Invalid source format or load type")
    return cfg

def run(root,mode="full",sources=None,input_root=None,fail_source=None,config_path=None):
    root=Path(root).resolve()
    with repository_lock(root):
        return _run_locked(root,mode,sources,input_root,fail_source,config_path)

def _run_locked(root,mode,sources,input_root,fail_source,config_path):
    cfg=load_config(root,config_path)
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

def verify(root,config_path=None):
    root=Path(root).resolve()
    with repository_lock(root):
        return _verify_locked(root,config_path)

def _verify_locked(root,config_path=None):
    cfg=load_config(root,config_path);con=connect(safe_path(root,cfg["state_file"]))
    try:
        con.execute("BEGIN IMMEDIATE")
        pruned=check_history(root,con)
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
        if pruned: print(f"NOTICE {pruned} retired historical raw snapshots; their hashes remain recorded but bytes are no longer locally verifiable")
    finally:con.close()

def prune_raw(root,keep,config_path=None):
    """Explicit retention maintenance, never runs automatically during ingestion."""
    if type(keep) is not int or keep<1:raise ValidationError("Keep at least one current raw snapshot per source")
    root=Path(root).resolve()
    with repository_lock(root):
        cfg=load_config(root,config_path)
        archive=safe_path(root,cfg["archive_root"])
        con=connect(safe_path(root,cfg["state_file"]))
        try:
            check_history(root,con)
            candidates=[]
            for source in con.execute("SELECT source,batch_id FROM source_state"):
                batches=committed(con,source["source"])
                for row in batches[:-keep]:
                    if row["batch_id"]==source["batch_id"]:continue
                    raw=safe_path(root,row["raw_path"])
                    if not raw.is_relative_to(archive) or raw.parent.name!=f"batch_id={row['batch_id']}":
                        raise ValidationError("Unexpected raw archive path; retention refused")
                    candidates.append((row["batch_id"],raw))
            con.execute("BEGIN IMMEDIATE")
            for bid,raw in candidates:
                con.execute("INSERT OR IGNORE INTO raw_pruned VALUES(?,?)",(bid,now()))
            con.commit()
            count=0
            # Mark first: if interrupted, a later retention run safely finishes.
            for _,raw in candidates:
                if raw.exists():
                    raw.unlink();sync_directory(raw.parent);count+=1
            export_state(root,cfg,con)
            print(f"PASS retention removed {count} old raw snapshots; kept latest {keep} per source and all Bronze")
            return count
        finally:con.close()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["full","incremental","verify","prune-raw"])
    p.add_argument("--root",type=Path,default=Path(__file__).resolve().parents[1])
    p.add_argument("--sources",nargs="+")
    p.add_argument("--input-root",type=Path)
    p.add_argument("--config",type=Path)
    p.add_argument("--fail-source",help="Test-only injected failure before watermark commit")
    p.add_argument("--keep-raw",type=int,default=10)
    p.add_argument("--confirm-prune",action="store_true",help="Confirm historical local raw deletion after external backup")
    a=p.parse_args()
    if a.mode=="verify":verify(a.root,a.config);return 0
    if a.mode=="prune-raw":
        if not a.confirm_prune:p.error("Retention deletes old local raw copies; back them up and pass --confirm-prune")
        prune_raw(a.root,a.keep_raw,a.config);return 0
    results=run(a.root,a.mode,a.sources,a.input_root,a.fail_source,a.config)
    return int(any(r["status"]=="FAIL" for r in results))
if __name__=="__main__":raise SystemExit(main())
