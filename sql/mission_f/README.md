# Mission F local MySQL serving

This is a local MySQL 8.0.16+ equivalent for the hackathon serving layer. All `baseline_` tables represent the supplied source snapshot. CDC changes have not been applied, and these tables are not Gold. The patient projection excludes `full_name` and `date_of_birth`.

## Run locally

Install the connector in your Python environment if needed with `python -m pip install -r sql/mission_f/requirements.txt`. Run the following from the repository root. Enter the local MySQL password at the prompt. The default host is `127.0.0.1`, port `3306` and user `root`. Set `CAREBRIDGE_MYSQL_HOST`, `CAREBRIDGE_MYSQL_PORT` and `CAREBRIDGE_MYSQL_USER` if your local account differs. A password may also be supplied through `CAREBRIDGE_MYSQL_PASSWORD` in the local process environment. Never commit it.

```powershell
$archive = "$env:USERPROFILE\Downloads\Day08_CareBridge_Synthetic_Datasets.zip"
python sql/mission_f/load_baseline.py --archive $archive --batch JYOSTHNA_SOURCE_BASELINE --prompt-password
python sql/mission_f/run_queries.py --prompt-password
python sql/mission_f/verify_mysql.py --archive $archive --report ../new_mysql_verification.json --prompt-password
```

The loader creates `CareBridge_Analytics_DB` and its baseline tables after authentication, validates source rows, inserts in reference order and verifies counts and billing totals. It does not delete or replace existing data. A repeat with the same batch and source fingerprint verifies counts and totals without reinserting. A different or untracked baseline is refused. DDL in MySQL commits independently of the data transaction. After reviewing a failed schema creation, `--resume-empty-schema` can continue when only recognized, empty baseline tables exist.

`run_queries.py --query 4 --prompt-password` runs one query. Queries 1–6 operate on baseline data. Query 7 is a commented template pending the team’s SCD Type 2 output and agreed effective-date boundaries. No historical rows have been invented. Revenue uses one bill per ID, and collections include only `SUCCESS` payments. The source does not specify a currency.

## Verification state

The local MySQL database was created and loaded from the source baseline. All six queries executed successfully. `docs/Testing_Report/mission_f_mysql_query_results.txt` records their results. `mission_f_mysql_verification.json` records count and billing checks, the patient projection and an isolated correction probe. A repeat load returned `EXISTING_VERIFIED` without reinserting. The probe uses a session-local temporary table and leaves baseline data unchanged.

The six SELECTs were also executed against an in-memory SQLite portability harness using integer minor units. Its results are in `docs/Testing_Report/mission_f_portable_query_results.json`.

```powershell
python sql/mission_f/verify_portable_queries.py --archive $archive --report ../mission_f_portable_check.json
```

Use a new report filename for each run. Once Gold is available, agree the current bill grain, CDC correction policy and historical interval semantics before replacing the baseline sources. Reconcile imported counts and totals against the actual Gold export. The baseline loader does not apply `cdc_changes.json`.
