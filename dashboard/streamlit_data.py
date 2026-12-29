"""Read the existing Gold snapshot for the Streamlit reporting app."""

from decimal import Decimal, InvalidOperation
from pathlib import Path
import json

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
GOLD_DIR = ROOT / "dashboard" / "gold" / "data"
VALIDATION = ROOT / "docs" / "Testing_Report" / "gold_independent_validation.json"

# Read only reporting fields. Patient history and identifiers are never sent to the UI.
SCHEMAS = {
    "daily": ("gold_daily_appointments.csv", ["appointment_date", "clinic_id", "clinic_name", "clinic_city", "booking_channel", "total_appointments"]),
    "performance": ("gold_appointment_performance.csv", ["clinic_id", "clinic_name", "total_appointments", "completed", "cancelled", "no_show"]),
    "revenue": ("gold_monthly_revenue.csv", ["bill_month", "clinic_id", "clinic_name", "gross_revenue", "total_discount", "net_revenue", "collections", "net_balance"]),
    "billing": ("gold_billing_reconciliation.csv", ["clinic_id", "net_amount", "paid_amount", "balance", "payment_category"]),
    "scorecard": ("gold_clinic_scorecard.csv", ["clinic_id", "clinic_name", "clinic_city", "region", "total_appointments", "completed", "cancelled", "no_show", "total_visits", "net_revenue", "collections", "net_balance"]),
    "frequency": ("gold_patient_visit_frequency.csv", ["visit_count"]),
}
COUNTS = {"total_appointments", "completed", "cancelled", "no_show", "total_visits", "visit_count"}
MONEY = {"gross_revenue", "total_discount", "net_revenue", "collections", "net_balance", "net_amount", "paid_amount", "balance"}


def to_paise(value: str) -> int:
    """Convert a decimal rupee amount to exact paise, rejecting extra precision."""
    try:
        amount = Decimal(value)
        if not amount.is_finite() or amount * 100 != (amount * 100).to_integral_value():
            raise ValueError(f"Invalid monetary precision: {value}")
        return int(amount * 100)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid monetary value: {value}") from exc


def load_gold(data_dir: Path = GOLD_DIR, validation_path: Path = VALIDATION) -> dict:
    """Load narrow reporting projections and the independent validation report."""
    tables = {}
    for name, (filename, columns) in SCHEMAS.items():
        frame = pd.read_csv(data_dir / filename, usecols=columns, dtype=str, keep_default_na=False)
        for column in set(columns) & COUNTS:
            frame[column] = pd.to_numeric(frame[column], errors="raise").astype("int64")
        for column in set(columns) & MONEY:
            frame[column + "_paise"] = frame.pop(column).map(to_paise).astype("int64")
        if name == "daily":
            frame["appointment_date"] = pd.to_datetime(frame["appointment_date"], format="%Y-%m-%d", errors="raise")
        if name == "revenue":
            frame["bill_month"] = pd.to_datetime(frame["bill_month"], format="%Y-%m", errors="raise")
        tables[name] = frame
    report = json.loads(validation_path.read_text(encoding="utf-8-sig"))
    tables["validation"] = report
    return tables


def selected(frame: pd.DataFrame, clinic_ids: list[str]) -> pd.DataFrame:
    return frame.loc[frame["clinic_id"].isin(clinic_ids)]


def financial_totals(revenue: pd.DataFrame) -> dict[str, int]:
    return {column: int(revenue[column + "_paise"].sum()) for column in ("net_revenue", "collections", "net_balance")}


def inr(paise: int) -> str:
    """Format integer paise with Indian digit grouping."""
    sign = "−" if paise < 0 else ""
    rupees, fraction = divmod(abs(int(paise)), 100)
    digits = str(rupees)
    if len(digits) > 3:
        head, tail = digits[:-3], digits[-3:]
        groups = []
        while head:
            groups.append(head[-2:])
            head = head[:-2]
        digits = ",".join(reversed(groups)) + "," + tail
    return f"{sign}₹{digits}.{fraction:02d}"


def frequency_distribution(frequency: pd.DataFrame) -> pd.DataFrame:
    return frequency.groupby("visit_count", as_index=False).size().rename(columns={"size": "patients"})
