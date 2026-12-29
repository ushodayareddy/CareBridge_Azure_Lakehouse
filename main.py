import sys
import json
import time
import subprocess
import uuid

from pathlib import Path
from datetime import datetime, timezone


ROOT = Path(__file__).resolve().parent

RUN_ID = datetime.now().strftime(
    "%Y%m%d_%H%M%S"
) + "_" + uuid.uuid4().hex[:6]

EVIDENCE = ROOT / "Evidence" / "Ushodaya"

OUTPUT = ROOT / "outputs" / "pipeline_runs"

EVIDENCE.mkdir(parents=True, exist_ok=True)
OUTPUT.mkdir(parents=True, exist_ok=True)

RUN_FOLDER = OUTPUT / RUN_ID
RUN_FOLDER.mkdir()

PYTHON = sys.executable

RESULTS = []


def now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def run_stage(number, name, command):

    print("\n" + "=" * 75)
    print(f"STAGE {number:02d} - {name}")
    print("=" * 75, flush=True)

    start = time.perf_counter()

    started_at = now()

    log_path = RUN_FOLDER / f"stage_{number:02d}.log"

    print("Executing:", " ".join(command), flush=True)

    with log_path.open("w", encoding="utf-8") as log:

        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace"
        )

        for line in process.stdout:

            log.write(line)

            clean = line.strip()

            if any(word in clean.upper() for word in [
                "SUCCESS",
                "COMPLETED",
                "FAILED",
                "BLOCKED",
                "ERROR",
                "TRACEBACK",
                "RECONCILIATION",
                "TOTAL RECORDS",
                "TOTAL DATASETS",
                "QUALITY GATE",
                "GOLD TABLES CREATED"
            ]):
                print(clean, flush=True)

        return_code = process.wait()

    elapsed = round(time.perf_counter() - start, 2)

    status = "PASS" if return_code == 0 else "FAIL"

    RESULTS.append({
        "stage": number,
        "name": name,
        "status": status,
        "started_at": started_at,
        "ended_at": now(),
        "duration_seconds": elapsed,
        "return_code": return_code,
        "log": str(log_path.relative_to(ROOT))
    })

    print(f"\nStage status : {status}")
    print(f"Duration     : {elapsed} seconds")
    print(f"Evidence     : {log_path.relative_to(ROOT)}")

    if return_code != 0:

        print("\nLAST ERROR DETAILS")

        lines = log_path.read_text(
            encoding="utf-8"
        ).splitlines()

        print("\n".join(lines[-25:]))

        raise RuntimeError(
            f"Stage {number} failed: {name}"
        )


def verify_inputs():

    files = [
        "data_generation/verify_carebridge.py",
        "ingestion/carebridge_ingestion.py",
        "processing/bronze_layer.py",
        "processing/silver_layer.py",
        "processing/actual_cdc_integration.py",
        "processing/export_post_cdc.py",
        "quality/post_cdc_validation.py",
        "processing/gold_layer.py"
    ]

    missing = [
        file for file in files
        if not (ROOT / file).is_file()
    ]

    if missing:
        raise FileNotFoundError(
            "Missing modules: " + ", ".join(missing)
        )

    print("Required pipeline modules: AVAILABLE")


def verify_final_outputs():

    report_path = ROOT / "outputs/gold_validation.json"

    report = json.loads(
        report_path.read_text(encoding="utf-8")
    )

    if report.get("quality_gate") != "PASS":
        raise RuntimeError("Gold quality gate failed")

    if report.get("publication_status") != "PUBLISHED":
        raise RuntimeError("Gold publication incomplete")

    checks = report.get("checks", {})

    if len(checks) != 18 or not all(checks.values()):
        raise RuntimeError("Gold validation failed")

    if len(report.get("tables", {})) != 7:
        raise RuntimeError("Missing Gold tables")

    for name in report["tables"]:

        csv_file = (
            ROOT / report["csv_path"] / f"{name}.csv"
        )

        delta_log = (
            ROOT / report["delta_path"]
            / name / "_delta_log"
        )

        if not csv_file.is_file():
            raise FileNotFoundError(csv_file)

        if not delta_log.is_dir():
            raise FileNotFoundError(delta_log)

    return report


def main():

    start = time.perf_counter()

    status = "FAILED"
    error = None
    gold = {}

    print("=" * 75)
    print("CAREBRIDGE HEALTHCARE AZURE LAKEHOUSE")
    print("INTEGRATED END-TO-END PIPELINE")
    print("=" * 75)

    print("Pipeline Run ID :", RUN_ID)
    print("Execution mode  : Local Azure Equivalent")
    print("Start time      :", now())

    quality_report = RUN_FOLDER / "quality_validation.json"

    try:

        verify_inputs()

        run_stage(
            1,
            "SOURCE DATASET VERIFICATION",
            [
                PYTHON,
                "data_generation/verify_carebridge.py"
            ]
        )

        run_stage(
            2,
            "METADATA DRIVEN FULL INGESTION",
            [
                PYTHON,
                "ingestion/carebridge_ingestion.py",
                "full"
            ]
        )

        run_stage(
            3,
            "INGESTION INTEGRITY VERIFICATION",
            [
                PYTHON,
                "ingestion/carebridge_ingestion.py",
                "verify"
            ]
        )

        run_stage(
            4,
            "INCREMENTAL INGESTION",
            [
                PYTHON,
                "ingestion/carebridge_ingestion.py",
                "incremental"
            ]
        )

        run_stage(
            5,
            "BRONZE DELTA PROCESSING",
            [
                PYTHON,
                "-m",
                "processing.bronze_layer"
            ]
        )

        run_stage(
            6,
            "SILVER TRANSFORMATION",
            [
                PYTHON,
                "-m",
                "processing.silver_layer"
            ]
        )

        run_stage(
            7,
            "CDC AND SCD TYPE 2 INTEGRATION",
            [
                PYTHON,
                "-m",
                "processing.actual_cdc_integration"
            ]
        )

        run_stage(
            8,
            "POST CDC SILVER EXPORT",
            [
                PYTHON,
                "-m",
                "processing.export_post_cdc"
            ]
        )

        run_stage(
            9,
            "INDEPENDENT QUALITY VALIDATION",
            [
                PYTHON,
                "-m",
                "quality.post_cdc_validation",
                "--folder",
                "outputs/post_cdc_silver",
                "--cdc-report",
                "outputs/actual_cdc_validation.json",
                "--report",
                str(quality_report)
            ]
        )

        quality = json.loads(
            quality_report.read_text(encoding="utf-8")
        )

        if quality.get("status") != "PASS":
            RESULTS[-1]["status"] = "FAIL"
            raise RuntimeError(
                "Quality gate blocked Gold publication"
            )

        run_stage(
            10,
            "GOLD ANALYTICS PUBLICATION",
            [
                PYTHON,
                "-m",
                "processing.gold_layer"
            ]
        )

        gold = verify_final_outputs()

        status = "SUCCESS"

    except Exception as exc:

        error = str(exc)

        print("\nPIPELINE EXECUTION FAILED")
        print("Reason:", error)

    finally:

        duration = round(
            time.perf_counter() - start, 2
        )

        print("\n" + "=" * 75)
        print("CAREBRIDGE FINAL PIPELINE EXECUTION SUMMARY")
        print("=" * 75)

        for result in RESULTS:

            print(
                f"{result['stage']:02d} "
                f"{result['name']:<42}"
                f"{result['status']:<8}"
                f"{result['duration_seconds']:>8.2f}s"
            )

        passed = sum(
            r["status"] == "PASS"
            for r in RESULTS
        )

        print("=" * 75)
        print("Total planned stages :", 10)
        print("Executed stages      :", len(RESULTS))
        print("Passed stages        :", passed)
        print("Failed stages        :", len(RESULTS) - passed)
        print("Overall status       :", status)
        print("Total duration       :", duration, "seconds")

        if status == "SUCCESS":

            print("\nFINAL BUSINESS METRICS")
            print("Gold tables    :", len(gold["tables"]))
            print("Net revenue    :", gold["net_revenue"])
            print("Collections    :", gold["collections"])
            print("Net balance    :", gold["net_balance"])
            print("Gold run ID    :", gold["run_id"])
            print("Gold CSV path  :", gold["csv_path"])

        report = {
            "pipeline_run_id": RUN_ID,
            "status": status,
            "execution_mode": "LOCAL_AZURE_EQUIVALENT",
            "duration_seconds": duration,
            "stages": RESULTS,
            "gold": gold,
            "error": error,
            "finished_at": now()
        }

        report_file = RUN_FOLDER / "pipeline_report.json"

        report_file.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        latest = ROOT / "outputs/latest_pipeline_report.json"

        latest.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        print("\nReport:", report_file.relative_to(ROOT))

        if status == "SUCCESS":
            print("ALL 10 PIPELINE STAGES COMPLETED SUCCESSFULLY")
        else:
            print("PIPELINE STOPPED - REVIEW FAILED STAGE")

        print("=" * 75)

    return 0 if status == "SUCCESS" else 1


if __name__ == "__main__":

    sys.exit(main())
