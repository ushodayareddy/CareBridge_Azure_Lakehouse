"""Validate a full batch in dependency order without modifying source records."""

from dataclasses import dataclass, field, asdict
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import re
from typing import Mapping, Iterable
from uuid import uuid4

from .contracts import SPECS, FINANCIAL_FIELDS

UTC = timezone.utc
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
TIME_RE = re.compile(r"\d{4}-\d{2}-\d{2}([T ])\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})?\Z")


def clean(value):
    return "" if value is None else str(value).strip()


def parse_time(value):
    """Parse the supported ISO timestamp form. Naive timestamps are treated as UTC."""
    value = clean(value)
    if not TIME_RE.fullmatch(value):
        raise ValueError("Expected ISO timestamp with seconds")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC))


def parse_date(value):
    if not DATE_RE.fullmatch(clean(value)):
        raise ValueError("Expected YYYY-MM-DD")
    return date.fromisoformat(clean(value))


def money(value):
    try:
        amount = Decimal(clean(value))
        if not amount.is_finite():
            raise ValueError("Non-finite amount")
        return amount
    except InvalidOperation as exc:
        raise ValueError("Invalid amount") from exc


@dataclass
class Issue:
    dataset: str
    batch_id: str
    record_key: str | None
    rule: str
    severity: str
    description: str
    validation_timestamp: str
    record_status: str
    row_number: int | None = None


@dataclass
class Rejection:
    dataset: str
    record_key: str | None
    batch_id: str
    source_file: str
    row_number: int
    reason: str
    severity: str
    rejection_timestamp: str


@dataclass
class DatasetResult:
    source_rows: list = field(default_factory=list, repr=False)
    accepted_rows: list = field(default_factory=list, repr=False)
    issues: list[Issue] = field(default_factory=list)
    rejections: list[Rejection] = field(default_factory=list)
    duplicate_count: int = 0
    late_count: int = 0


@dataclass
class ValidationResult:
    batch_id: str
    datasets: dict[str, DatasetResult]
    validation_id: str = field(default_factory=lambda: str(uuid4()))

    def issues(self):
        return [issue for result in self.datasets.values() for issue in result.issues]

    def rejected_records(self):
        return [asdict(record) for result in self.datasets.values() for record in result.rejections]


def validate_batch(datasets: Mapping[str, Iterable[Mapping]], batch_id: str, *,
                   source_files=None, status_values=None, as_of=None, watermark=None,
                   financial_tolerance="0.00", reference_datasets=None) -> ValidationResult:
    if not clean(batch_id):
        raise ValueError("batch_id is required")
    unknown = set(datasets) - set(SPECS)
    if unknown:
        raise ValueError(f"Unknown datasets: {sorted(unknown)}")
    now = as_of or datetime.now(UTC)
    if now.tzinfo is None or (watermark is not None and watermark.tzinfo is None):
        raise ValueError("as_of and watermark must be timezone-aware")
    now = now.astimezone(UTC)
    stamp = now.isoformat()
    tolerance = money(financial_tolerance)
    if tolerance < 0:
        raise ValueError("financial_tolerance must be nonnegative")
    source_files = source_files or {}
    status_values = status_values or {}
    results = {}
    references = reference_datasets or {}
    if set(references) - set(SPECS):
        raise ValueError("Unknown reference dataset")
    accepted_by_key = {name: {} for name in SPECS}
    for name, rows in references.items():
        for original in rows:
            row = dict(original)
            key = clean(row.get(SPECS[name].key))
            if not key or key in accepted_by_key[name]:
                raise ValueError(f"Missing or duplicate reference key in {name}")
            if name == "appointments" and any(not clean(row.get(c)) for c in ("patient_id", "clinic_id")):
                raise ValueError("Appointment reference requires patient_id and clinic_id")
            accepted_by_key[name][key] = row

    for name, spec in SPECS.items():
        result = DatasetResult()
        results[name] = result

        def issue(key, rule, severity, description, row=None, state="REJECTED"):
            result.issues.append(Issue(name, batch_id, key, rule, severity, description, stamp, state, row))

        if name not in datasets:
            issue(None, "dataset_missing", "CRITICAL", "Required dataset was not supplied", state="BLOCKED")
            continue
        allowed = status_values.get(name) if spec.status else None
        if spec.status and (not isinstance(allowed, (list, tuple, set, frozenset)) or not allowed):
            issue(None, "status_contract_missing", "CRITICAL", "Team-approved allowed statuses were not supplied", state="BLOCKED")
            allowed = None
        allowed = {clean(s) for s in allowed} if allowed else None
        seen = set()
        formats = {}
        for number, original in enumerate(datasets[name], start=1):
            row = dict(original)
            result.source_rows.append(row)
            key = clean(row.get(spec.key)) or None
            problems = []

            def add(rule, severity, description):
                problems.append((rule, severity, description))

            for column in spec.required:
                if not clean(row.get(column)):
                    add("required_" + column, "CRITICAL", f"Required field {column} is missing")
            if "batch_id" in row and clean(row["batch_id"]) != clean(batch_id):
                add("batch_mismatch", "CRITICAL", "Record batch ID differs from the requested batch")
            if key:
                if key in seen:
                    result.duplicate_count += 1
                    add("duplicate_key", "CRITICAL", "Duplicate business key within this batch")
                seen.add(key)

            parsed = {}
            for column in spec.dates + spec.timestamps:
                value = clean(row.get(column))
                if not value:
                    continue
                try:
                    parsed[column] = parse_date(value) if column in spec.dates else parse_time(value)
                    if column in spec.timestamps:
                        match = TIME_RE.fullmatch(value)
                        zone_format = "offset" if match[3] and match[3] != "Z" else (match[3] or "naive")
                        signature = (match[1], bool(match[2]), zone_format)
                        first = formats.setdefault(column, signature)
                        if signature != first:
                            add("timestamp_format_" + column, "WARNING", f"Inconsistent timestamp format in {column}")
                    limit = now.date() if column in spec.dates else now
                    if column in spec.past_fields and parsed[column] > limit:
                        add("future_" + column, "CRITICAL", f"{column} cannot be in the future")
                except (ValueError, OverflowError):
                    add("invalid_" + column, "CRITICAL", f"Invalid date or timestamp in {column}")
            if name == "patients" and all(c in parsed for c in ("date_of_birth", "registration_date")):
                if parsed["date_of_birth"] > parsed["registration_date"]:
                    add("birth_after_registration", "CRITICAL", "Birth date follows registration date")

            if spec.status and allowed and clean(row.get(spec.status)) and clean(row[spec.status]) not in allowed:
                add("invalid_status", "CRITICAL", f"Unrecognized {spec.status}")

            for column, parent in spec.references.items():
                ref = clean(row.get(column))
                if ref and ref not in accepted_by_key[parent]:
                    add("missing_reference_" + column, "CRITICAL", f"{column} does not reference an accepted {parent} record")
            if name == "visits":
                appointment = accepted_by_key["appointments"].get(clean(row.get("appointment_id")))
                if appointment:
                    for column in ("patient_id", "clinic_id"):
                        if clean(row.get(column)) and clean(row[column]) != clean(appointment.get(column)):
                            add("appointment_mismatch_" + column, "CRITICAL", f"Visit {column} differs from its appointment")

            if name in ("billing", "payments"):
                fields = FINANCIAL_FIELDS if name == "billing" else ("payment_amount",)
                amounts = {}
                for column in fields:
                    if not clean(row.get(column)):
                        continue
                    try:
                        amounts[column] = money(row[column])
                        if amounts[column] < 0:
                            add("negative_" + column, "CRITICAL", f"{column} cannot be negative")
                    except ValueError:
                        add("invalid_" + column, "CRITICAL", f"Invalid numeric amount in {column}")
                if name == "billing" and len(amounts) == 3:
                    gross, discount, net = (amounts[c] for c in FINANCIAL_FIELDS)
                    if discount > gross:
                        add("discount_exceeds_gross", "CRITICAL", "Discount exceeds gross amount")
                    if abs(net - (gross - discount)) > tolerance:
                        add("net_mismatch", "CRITICAL", "Net amount differs from gross minus discount")

            if watermark is not None:
                event = next((parsed[c] for c in ("updated_at", "visit_datetime", "payment_datetime", "bill_date") if c in parsed), None)
                if event is not None:
                    event_time = datetime.combine(event, datetime.min.time(), UTC) if type(event) is date else event
                    if event_time < watermark:
                        result.late_count += 1
                        add("late_arrival", "WARNING", "Event time precedes the supplied watermark")

            rejected = any(severity == "CRITICAL" for _, severity, _ in problems)
            state = "REJECTED" if rejected else "ACCEPTED"
            for rule, severity, description in problems:
                issue(key, rule, severity, description, number, state)
            if rejected:
                reasons = "; ".join(desc for _, severity, desc in problems if severity == "CRITICAL")
                result.rejections.append(Rejection(name, key, batch_id, source_files.get(name, "unspecified"), number, reasons, "CRITICAL", stamp))
            else:
                result.accepted_rows.append(row)
                if key:
                    accepted_by_key[name][key] = row
    return ValidationResult(batch_id, results)
