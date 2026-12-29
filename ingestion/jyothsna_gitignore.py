"""Append only Jyothsna's generated runtime ignores; preserve team rules."""
from pathlib import Path

MARKER="# Jyothsna Day08 generated runtime (keep original source files tracked)"
RULES=(
    "/data/landing/_archive/source=*/ingest_date=*/batch_id=jyothsna-*/",
    "/data/bronze/source=*/ingest_date=*/batch_id=jyothsna-*/",
    "/data/quarantine/jyothsna_ingestion/",
    "/checkpoints/jyothsna_ingestion.sqlite3*",
    "/checkpoints/.jyothsna_ingestion.lock",
    "/logs/jyothsna/",
    "/outputs/jyothsna/",
    "**/__pycache__/",
)
def update(root):
    path=Path(root)/".gitignore"
    data=path.read_bytes() if path.exists() else b""
    existing=set(data.decode("utf-8-sig").splitlines())
    missing=[rule for rule in RULES if rule not in existing]
    if not missing:return False
    newline=b"\r\n" if b"\r\n" in data else b"\n"
    with path.open("ab") as f:
        if data and not data.endswith(b"\n"):f.write(newline)
        content=([MARKER] if MARKER not in existing else [])+missing
        f.write(newline+b"" .join(line.encode()+newline for line in content))
    return True
if __name__=="__main__":
    print("PASS .gitignore updated" if update(Path(__file__).resolve().parents[1]) else "PASS .gitignore already up to date")
