"""Local MySQL connection settings. Passwords are never written to files."""
import getpass
import os


def connect(prompt_password=False):
    import mysql.connector
    password = os.environ.get("CAREBRIDGE_MYSQL_PASSWORD", "")
    if prompt_password:
        password = getpass.getpass("MySQL password: ")
    return mysql.connector.connect(host=os.environ.get("CAREBRIDGE_MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("CAREBRIDGE_MYSQL_PORT", "3306")),
        user=os.environ.get("CAREBRIDGE_MYSQL_USER", "root"), password=password,
        connection_timeout=5, autocommit=False, charset="utf8mb4")


def statements(path):
    # The supplied scripts contain simple statements and line comments only.
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--")]
    return [statement.strip() for statement in "\n".join(lines).split(";") if statement.strip()]
