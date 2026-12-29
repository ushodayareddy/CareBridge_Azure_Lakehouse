# CareBridge — Jyothsna Sree | Day 08, Missions A, B & G

## Run from team repository root (Windows CMD or Linux)
Requires Python 3.10+ standard library; no Azure account, PySpark, database server or new package needed for these missions. Team Mission C/D uses PySpark/Delta separately.

```cmd
python data_generation/verify_carebridge.py
python ingestion/carebridge_ingestion.py full
python ingestion/carebridge_ingestion.py verify
python ingestion/carebridge_ingestion.py incremental
python ingestion/carebridge_drills.py
python security/carebridge_governance.py
python -m unittest discover -s tests -p "test_jyothsna*.py" -v
```

Fresh repository first full run expected: 7 committed Bronze batches, 52,531 records (52,520 baseline plus 11 CDC envelopes). Repeated full or unchanged incremental: 0 rows. A prior full run is not rerun destructively. Drill creates a temporary fixture repository, not the team's data. The drill checks a deliberately failed write, corrupt non-authoritative watermark projection, safe recovery of 4 changed/new rows including 2 tied/late rows, 0-row replay, schema drift quarantine and corrected rerun. Expect intentional FAIL lines in the drill followed by PASS assertions and final ALL ISOLATED RECOVERY DRILLS PASSED. Security demo produces a 5,000-row restricted-field-free baseline export (not the actual Gold dataset). Tests verify independent copies.

## Mission A — ADLS Gen2 lakehouse foundation

| Logical layer | Local path | Azure design |
|---|---|---|
| Source landing | data/landing/*.csv, cdc_changes.json | ADLS Gen2 landing container |
| Immutable original archive | data/landing/_archive/source=NAME/ingest_date=UTC_DATE/batch_id=ID/FILE | restricted raw container; checksum, ingestion identity, immutable batch |
| Bronze | data/bronze/source=NAME/ingest_date=UTC_DATE/batch_id=ID/FILE | ADLS Gen2 Bronze container, source-format extracts; Databricks creates Delta tables downstream |
| Silver | data/silver | validated Delta tables, Mission C/D |
| Gold | data/gold | curated Delta tables, Mission C/E |
| Schema drift quarantine | data/quarantine/jyothsna_ingestion/source=NAME/run_id=ID/attempt=N | restricted quarantine container |
| Operational metadata | checkpoints/jyothsna_ingestion.sqlite3; outputs/jyothsna/committed_batches.json | durable transactional metadata store in production |
| Logs | logs/jyothsna/ingestion_runs.jsonl; access_audit.jsonl | Azure Monitor / ADF Monitor + Log Analytics |

Each dataset batch uses source and UTC ingestion date. Batch ID identifies one publication; small clinics are not partitioned by city or patient ID. Production Silver/Gold should use workload-selected low-cardinality/date partitions, compact small batches and avoid patient-ID partitions. Baseline source snapshots are byte-preserved, SHA-256 verified before first ingestion against the source manifest. Archive is restricted; no overwrite of prior batches. Historical raw deletion is available only by explicitly confirmed maintenance after backup; latest snapshots and all Bronze are retained. Each committed ledger entry includes source identity, path, content checksum, original and Bronze paths, UTC start/end, run and batch IDs, counts, previous/new watermark and committed status.

## Mission B — ADF mapping and extraction protocol

`config/jyothsna_ingestion.json` defines linked service, dataset path, format, load type, schema, key, watermark column, retry bound, state/storage paths. The same adapter iterates all seven sources, and new CSV sources can be onboarded by configuration only. `--sources patients billing` selects a subset; `--input-root PATH` substitutes an isolated snapshot directory; `--config PATH` selects a configuration. Example ADF conceptual mapping (not a deployed/exported ARM template):

- Linked service: ADLS managed identity; metadata linked service: transactional SQL database using managed identity.
- Dataset: parameterized directory, file, format. Pipeline parameters: mode, sources, run ID, input location, config path. Variables: selected source, old watermark, upper bound, attempt, selected rows.
- Lookup source metadata -> ForEach source -> Lookup committed watermark -> get source snapshot / captured upper bound -> validation -> Copy original bytes -> copy selected extract -> transactional commit of metadata and watermark -> success log. Failure dependency captures error, status and counts; bounded retry (3 attempts, exponential delay for transient I/O/SQLite errors); permanent schema/checksum failures fail closed. Other datasets may complete, but any failed source gives the overall CLI exit code 1. Downstream must gate integration on successful required sources and verified ledger, not a green status for one source.
- Full: initial immutable snapshot and all rows. Identical checksum replay emits 0. Later changed sources use incremental. Snapshot scans compute an upper bound max watermark; new fingerprints in (previous, captured upper] are normal incrementals. Changed fingerprints at/before previous watermark are retained as late/tied. Both timestamped and non-timestamped snapshots compare with the immediately preceding snapshot, so A→B→A is emitted. Blank or duplicate CSV business keys are quarantined. CSV records stream into a disk-backed SQLite snapshot index rather than a whole-file row list. CDC events are incrementally decoded with bounded event size. Deleted CSV rows are not inferred as deletes; CDC DELETE is the explicit delete route. In this local file-based implementation extraction **reads the full changed snapshot**; only new/changed rows are written, not a claim of source SQL predicate pushdown. Production ADF should use bounded stable source query + durable change key/CDC/overlap and reconcile late records.
- Clinics: diff against the immediately preceding snapshot, no timestamp; a returning earlier attribute is emitted again. CDC: original JSON array delivery order is preserved, including duplicate and older events. Incremental CDC requires unchanged canonical prefix; only new tail envelopes are emitted, regardless of source_sequence. Sequence high-water is informational; Mission D handles per-key ordering and dedup. Prefix rewrites/truncation fail closed. No SQL credentials.
- A portable advisory repository lock serializes cooperative ingestion and verify processes before they enter SQLite. Raw and Bronze files are streamed to unique batch paths via same-directory fsynced temp files followed by durable rename (POSIX directory fsync; Windows write-through rename); persistent watermarks, fingerprints, success attempt and committed batch metadata update in ONE SQLite transaction. Failed writes roll back state, clean owned attempt directories where possible. A hard crash before commit may leave unreferenced paths; **never consume files by unrestricted glob**; use the authoritative committed ledger. Quarantine preserves malformed source bytes and a reason/checksum, no watermark advancement. JSON watermark export is a projection, not authority. Routine ingestion checks the latest batch and verifies new material before commit; explicit verify audits all retained historical artifacts and recreates projections. Restore corrupt artifacts from verified copies. Historical raw retention is opt-in; see PR review response. No runtime deletion during ordinary runs. This is a local process-crash recovery model, not a cross-host cloud ACID guarantee; production needs durable storage and transactional metadata/coordination. Do not manually delete SQLite state while preserving Bronze output.
- Logs are exported from committed attempts, including attempt number, run ID, source, start/end, success/failure/skip, rows read/written, error category. Initial unchanged file skip reuses previously verified record count. No raw patient values in logs. Full schema enforcement for downstream business types and financial values is Mission C/E; ingestion validates exact headers, CSV structure, unique nonblank business keys, timestamp cursor types, and CDC envelope, entity/operation payload and key contracts.

## Integration contract (Usha and Shreya)
The original seven files in data/landing remain unchanged, using the existing handoff contract. Use `outputs/jyothsna/committed_batches.json` after `verify` to locate exact committed files (field `bronze_path`; null = no new rows). Each selected extract keeps source column names (CSV headers / JSON array). Do not recursively read raw or quarantine alongside Bronze. For first full run, six Bronze CSVs exactly match source records and CDC has 11 envelopes including intentional duplicates. Read CSV with header=true and declared types; CDC JSON multiline=true. Preserve batch/source lineage from the ledger as metadata columns. Apply CDC after loading baseline. Silver/Gold and analytics data belong to downstream teammates; no changes to their code.

## Mission G — governance and simulation
See Jyothsna-specific governance design file and architecture diagram. Local role checks are policy simulation, not genuine OS security. Baseline projection rejects a restricted or invalid allowlist before writing and neutralizes spreadsheet formula prefixes; intentionally excludes full_name and date_of_birth; patient_id remains synthetic. Real production analytics should be granted only Gold safe views, never local unrestricted folders. No real patient data or keys included.

## Evidence
Capture screenshots on your actual laptop; package includes reference test results from Linux, not fabricated Windows screenshots. Runtime directories (archive/raw copies, generated Bronze, data/quarantine, SQLite, logs, reporting exports) stay local; commit source code/config/docs/tests and actual evidence only. Never commit real sensitive data or credentials.

See [PR #1 review corrections](Jyothsna_PR1_Review_Response.md) for limits, retention and the review/test mapping.
