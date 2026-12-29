"""Execute baseline queries 1–6 against the local MySQL database."""
import argparse
from pathlib import Path
import sys

from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", type=int, choices=range(1, 7), help="Run one query; default runs all six")
    parser.add_argument("--prompt-password", action="store_true")
    args = parser.parse_args()
    try:
        connection = connect(args.prompt_password)
        cursor = connection.cursor(dictionary=True)
        try:
            for path in sorted((HERE / "queries").glob("0[1-6]_*.sql")):
                if args.query and int(path.name[:2]) != args.query: continue
                for statement in statements(path):
                    cursor.execute(statement)
                    if cursor.with_rows:
                        rows = cursor.fetchall()
                        print(f"{path.name}: {len(rows)} rows")
                        for row in rows[:5]: print(row)
        finally:
            cursor.close()
            connection.close()
    except Exception as exc:
        print(f"Query execution failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
