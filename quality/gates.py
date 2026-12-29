"""Publication decision and reporting structures for a validated batch."""

from datetime import datetime, timezone
from dataclasses import dataclass

from .contracts import SPECS


@dataclass
class GateDecision:
    batch_id: str
    validation_id: str
    status: str
    publish_allowed: bool
    reasons: list[str]
    decision_timestamp: str


def evaluate_gate(validation, reconciliation):
    reasons = []
    if set(validation.datasets) != set(SPECS):
        reasons.append("Validation coverage is incomplete")
    for name in SPECS:
        result = validation.datasets.get(name)
        if result is not None and any(issue.severity == "CRITICAL" for issue in result.issues):
            reasons.append(f"{name}: critical validation errors")
        report = reconciliation.get(name)
        if report is None or report.batch_id != validation.batch_id or report.validation_id != validation.validation_id or report.status != "PASS":
            reasons.append(f"{name}: missing, mismatched or failed reconciliation")
    return GateDecision(validation.batch_id, validation.validation_id, "BLOCKED" if reasons else "PASS", not reasons,
                        reasons or ["All mandatory validation and reconciliation checks passed"],
                        datetime.now(timezone.utc).isoformat())


def scorecards(validation, reconciliation, gate):
    """Return dataset rows and a weighted batch row. Late/duplicate counts are subsets."""
    if gate.batch_id != validation.batch_id or gate.validation_id != validation.validation_id:
        raise ValueError("Gate does not match validation")
    rows = []
    for name, result in validation.datasets.items():
        total, accepted, rejected = len(result.source_rows), len(result.accepted_rows), len(result.rejections)
        report = reconciliation.get(name)
        rows.append({"batch_id": validation.batch_id, "dataset": name, "total_records": total,
            "accepted_records": accepted, "rejected_records": rejected, "duplicate_records": result.duplicate_count,
            "late_records": result.late_count, "acceptance_pct": round(100 * accepted / total, 2) if total else None,
            "rejection_pct": round(100 * rejected / total, 2) if total else None,
            "reconciliation_status": report.status if report and report.batch_id == validation.batch_id and report.validation_id == validation.validation_id else "MISSING",
            "gate_status": gate.status})
    totals = {key: sum(row[key] for row in rows) for key in
              ("total_records", "accepted_records", "rejected_records", "duplicate_records", "late_records")}
    total = totals["total_records"]
    batch = {"batch_id": validation.batch_id, "dataset": "ALL", **totals,
             "acceptance_pct": round(100 * totals["accepted_records"] / total, 2) if total else None,
             "rejection_pct": round(100 * totals["rejected_records"] / total, 2) if total else None,
             "reconciliation_status": "PASS" if all(r["reconciliation_status"] == "PASS" for r in rows) else "FAIL",
             "gate_status": gate.status}
    return {"datasets": rows, "batch": batch}
