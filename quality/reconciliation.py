"""Reconcile actual target rows against accepted source rows for one batch."""

from collections import Counter
from dataclasses import dataclass
from decimal import Decimal

from .contracts import SPECS, FINANCIAL_FIELDS
from .validation import clean, money


@dataclass
class Reconciliation:
    dataset: str
    batch_id: str
    validation_id: str
    source_count: int
    target_count: int | None
    accepted_count: int
    rejected_count: int
    duplicate_count: int
    late_count: int
    filtered_count: int
    count_difference: int | None
    unexplained_count_difference: int | None
    source_financial_totals: dict | None
    target_financial_totals: dict | None
    financial_difference: dict | None
    unexplained_financial_difference: dict | None
    status: str
    explanation: str


def _totals(rows):
    try:
        return {column: sum((money(row.get(column)) for row in rows), Decimal(0)) for column in FINANCIAL_FIELDS}
    except ValueError:
        return None


def _difference(left, right):
    if left is None or right is None:
        return None
    return {column: left[column] - right[column] for column in FINANCIAL_FIELDS}


def _signature(rows, key, billing=False):
    if not billing:
        return Counter(clean(row.get(key)) for row in rows)
    return Counter((clean(row.get(key)), *(money(row.get(c)) for c in FINANCIAL_FIELDS)) for row in rows)


def reconcile_batch(validation, targets, *, documented_filters=None, financial_tolerance="0.00"):
    """Targets must already be scoped to the same batch. Filters map dataset/key to a reason.

    Rejected rows include duplicates, so they are subtracted only once. Target key and
    billing-row signatures are checked as well as aggregate totals.
    """
    unknown = set(targets) - set(SPECS)
    filters = documented_filters or {}
    if unknown or set(filters) - set(SPECS):
        raise ValueError("Unknown target or filter dataset")
    tolerance = money(financial_tolerance)
    if tolerance < 0:
        raise ValueError("financial_tolerance must be nonnegative")
    reports = {}
    for name, spec in SPECS.items():
        result = validation.datasets[name]
        source = result.source_rows
        accepted = result.accepted_rows
        reasons = filters.get(name, {})
        accepted_keys = {clean(row.get(spec.key)) for row in accepted}
        if not isinstance(reasons, dict) or any(not clean(k) or not clean(v) for k, v in reasons.items()) or set(reasons) - accepted_keys:
            raise ValueError(f"Invalid documented filters for {name}")
        expected = [row for row in accepted if clean(row.get(spec.key)) not in reasons]
        target = list(targets[name]) if name in targets else None
        notes = []
        if target is None:
            notes.append("Target dataset not supplied")
        elif any("batch_id" in row and clean(row["batch_id"]) != clean(validation.batch_id) for row in target):
            notes.append("Target contains records from a different or missing batch")
        if any(i.rule == "dataset_missing" for i in result.issues):
            notes.append("Source dataset not supplied")
        target_count = None if target is None else len(target)
        diff = None if target is None else len(source) - len(target)
        unexplained = None if target is None else len(expected) - len(target)
        source_totals = target_totals = financial_diff = unexplained_financial = None
        billing = name == "billing"
        if billing:
            source_totals = _totals(source)
            target_totals = _totals(target) if target is not None else None
            expected_totals = _totals(expected)
            financial_diff = _difference(source_totals, target_totals)
            unexplained_financial = _difference(expected_totals, target_totals)
            if source_totals is None or expected_totals is None or (target is not None and target_totals is None):
                notes.append("Financial totals contain unparseable values")
            if unexplained_financial and any(abs(v) > tolerance for v in unexplained_financial.values()):
                notes.append("Unexplained financial totals differ")
        if target is not None:
            if unexplained:
                notes.append("Target count differs from accepted records after documented filters")
            try:
                # Use keys for exact identity, and compare billing values with the configured tolerance.
                if _signature(expected, spec.key) != _signature(target, spec.key):
                    notes.append("Target business keys differ from expected keys")
                if billing:
                    expected_by_key = {clean(r.get(spec.key)): r for r in expected}
                    for row in target:
                        key = clean(row.get(spec.key))
                        if key in expected_by_key and any(abs(money(row.get(c)) - money(expected_by_key[key].get(c))) > tolerance for c in FINANCIAL_FIELDS):
                            notes.append("Target billing values differ for a business key")
                            break
            except ValueError:
                notes.append("Target or expected billing contains invalid amounts")
        status = "FAIL" if notes else "PASS"
        explanation = "; ".join(notes) if notes else "Counts and keys reconcile after rejected records and documented filters"
        reports[name] = Reconciliation(name, validation.batch_id, validation.validation_id, len(source), target_count, len(accepted),
            len(result.rejections), result.duplicate_count, result.late_count, len(reasons), diff, unexplained,
            source_totals, target_totals, financial_diff, unexplained_financial, status, explanation)
    return reports
