"""Shared synthetic source and CDC contract; no external dependencies."""
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import json
import math
import stat

try:
    from .generate_carebridge import SCHEMAS
except ImportError:
    from generate_carebridge import SCHEMAS

CDC_FIELDS = frozenset("entity business_key operation source_sequence event_timestamp payload".split())
MAX_SOURCE_BYTES = 64 * 1024 * 1024

class ContractError(ValueError):
    """Invalid input; messages omit source field values."""

def timestamp(value):
    if not isinstance(value, str):
        raise ContractError("Timestamp must be a string")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError
        return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, OverflowError) as exc:
        raise ContractError("Invalid offset-aware timestamp") from exc

def bounded_read(path, limit=MAX_SOURCE_BYTES):
    path = Path(path)
    # Reject devices and directories before opening; check actual bytes as well.
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise ContractError("Source must be a bounded regular file")
    with path.open("rb") as handle:
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise ContractError("Source exceeds size limit")
    return data

def strict_decoder():
    def invalid(_):
        raise ContractError("Non-finite JSON number")
    def finite_float(value):
        parsed = float(value)
        if not math.isfinite(parsed):
            invalid(value)
        return parsed
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ContractError("Duplicate JSON object field")
            result[key] = value
        return result
    return json.JSONDecoder(parse_constant=invalid, parse_float=finite_float,object_pairs_hook=unique_object)

def strict_json(data):
    try:
        return strict_decoder().decode(data.decode("utf-8-sig") if isinstance(data,bytes) else data)
    except (json.JSONDecodeError, UnicodeError, RecursionError) as exc:
        raise ContractError("Malformed JSON encoding or structure") from exc

def validate_cdc(rows):
    """Full-row INSERT/UPDATE, key-only DELETE. Retain duplicate/stale deliveries."""
    if not isinstance(rows, list):
        raise ContractError("CDC must be a JSON array")
    for row in rows:
        if not isinstance(row, dict) or set(row) != CDC_FIELDS:
            raise ContractError("CDC envelope columns")
        entity, key, operation = row["entity"], row["business_key"], row["operation"]
        if not isinstance(entity, str) or entity not in SCHEMAS:
            raise ContractError("Unknown CDC entity")
        if not isinstance(key, str) or not key.strip():
            raise ContractError("Invalid CDC business key")
        if not isinstance(operation, str) or operation not in {"INSERT", "UPDATE", "DELETE"}:
            raise ContractError("Invalid CDC operation")
        if type(row["source_sequence"]) is not int or row["source_sequence"] < 0:
            raise ContractError("CDC sequence must be a nonnegative integer")
        timestamp(row["event_timestamp"])
        payload = row["payload"]
        key_field = SCHEMAS[entity][0]
        expected = {key_field} if operation == "DELETE" else set(SCHEMAS[entity])
        if not isinstance(payload, dict) or set(payload) != expected:
            raise ContractError("CDC payload columns do not match entity/operation")
        if payload[key_field] != key:
            raise ContractError("CDC payload business key mismatch")
        for field, value in payload.items():
            if field == "active_flag":
                if not (type(value) is int and value in (0, 1) or isinstance(value, str) and value in ("0", "1")):
                    raise ContractError("Invalid CDC active flag")
                continue
            if not isinstance(value, str) or not value.strip():
                raise ContractError("CDC payload requires nonempty string fields")
            if field.endswith("_datetime") or field == "updated_at":
                timestamp(value)
            if field in {"date_of_birth", "registration_date", "bill_date"}:
                try:
                    if date.fromisoformat(value).isoformat() != value:
                        raise ValueError
                except ValueError as exc:
                    raise ContractError("Invalid CDC date") from exc
            if field.endswith("_amount"):
                try:
                    amount = Decimal(value)
                    if not amount.is_finite() or amount < 0:
                        raise InvalidOperation
                except InvalidOperation as exc:
                    raise ContractError("Invalid CDC amount") from exc
        if entity == "billing" and operation != "DELETE":
            if Decimal(payload["gross_amount"]) - Decimal(payload["discount_amount"]) != Decimal(payload["net_amount"]):
                raise ContractError("Invalid CDC billing arithmetic")
    return rows
