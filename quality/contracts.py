"""Source contracts supplied for Mission E. Status values are supplied by the team."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class DatasetSpec:
    key: str
    columns: tuple[str, ...]
    required: tuple[str, ...]
    dates: tuple[str, ...] = ()
    timestamps: tuple[str, ...] = ()
    past_fields: tuple[str, ...] = ()
    references: dict[str, str] = field(default_factory=dict)
    status: str | None = None


SPECS = {
    "patients": DatasetSpec("patient_id", ("patient_id", "full_name", "date_of_birth", "city", "registration_date", "source_system", "updated_at"),
        ("patient_id", "full_name", "date_of_birth", "registration_date", "source_system", "updated_at"),
        ("date_of_birth", "registration_date"), ("updated_at",), ("date_of_birth", "registration_date", "updated_at")),
    "clinics": DatasetSpec("clinic_id", ("clinic_id", "clinic_name", "city", "region", "active_flag"),
        ("clinic_id", "clinic_name", "city", "region", "active_flag")),
    "appointments": DatasetSpec("appointment_id", ("appointment_id", "patient_id", "clinic_id", "appointment_datetime", "appointment_status", "booking_channel", "updated_at"),
        ("appointment_id", "patient_id", "clinic_id", "appointment_datetime", "appointment_status", "booking_channel", "updated_at"),
        timestamps=("appointment_datetime", "updated_at"), past_fields=("updated_at",),
        references={"patient_id": "patients", "clinic_id": "clinics"}, status="appointment_status"),
    "visits": DatasetSpec("visit_id", ("visit_id", "appointment_id", "patient_id", "clinic_id", "visit_datetime", "visit_type", "visit_status"),
        ("visit_id", "appointment_id", "patient_id", "clinic_id", "visit_datetime", "visit_type", "visit_status"),
        timestamps=("visit_datetime",), past_fields=("visit_datetime",),
        references={"appointment_id": "appointments", "patient_id": "patients", "clinic_id": "clinics"}, status="visit_status"),
    "billing": DatasetSpec("bill_id", ("bill_id", "visit_id", "bill_date", "gross_amount", "discount_amount", "net_amount", "bill_status", "updated_at"),
        ("bill_id", "visit_id", "bill_date", "gross_amount", "discount_amount", "net_amount", "bill_status", "updated_at"),
        dates=("bill_date",), timestamps=("updated_at",), past_fields=("bill_date", "updated_at"),
        references={"visit_id": "visits"}, status="bill_status"),
    "payments": DatasetSpec("payment_id", ("payment_id", "bill_id", "payment_datetime", "payment_amount", "payment_status", "payment_reference"),
        ("payment_id", "bill_id", "payment_datetime", "payment_amount", "payment_status"),
        timestamps=("payment_datetime",), past_fields=("payment_datetime",),
        references={"bill_id": "billing"}, status="payment_status"),
}

FINANCIAL_FIELDS = ("gross_amount", "discount_amount", "net_amount")
