"""Read the supplied synthetic source ZIP without extracting or modifying it."""
import csv
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZipFile

from .contracts import SPECS


def read_bundle(archive):
    archive = Path(archive)
    rows, locations, hashes = {}, {}, {}
    with ZipFile(archive) as bundle:
        for name, spec in SPECS.items():
            member = f"data/landing/{name}.csv"
            raw = bundle.read(member)
            reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
            headers = reader.fieldnames or []
            if len(headers) != len(set(headers)) or set(headers) != set(spec.columns):
                raise ValueError(f"Unexpected source columns in {member}")
            records = list(reader)
            if any(None in row or any(value is None for value in row.values()) for row in records):
                raise ValueError(f"Malformed CSV row in {member}")
            rows[name] = records
            locations[name] = f"{archive.name}!/{member}"
            hashes[name] = hashlib.sha256(raw).hexdigest()
        cdc = json.loads(bundle.read("data/landing/cdc_changes.json"))
        if not isinstance(cdc, list):
            raise ValueError("CDC source must be a JSON array")
    return rows, locations, hashes, cdc
