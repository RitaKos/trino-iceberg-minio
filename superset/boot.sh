#!/bin/sh
set -eu
umask 077

/app/.venv/bin/python - <<'PY'
import os
import secrets
from pathlib import Path

home = Path(os.environ["SUPERSET_HOME"])
for name in ("secret-key", "admin-password"):
    path = home / name
    if not path.exists():
        path.write_text(secrets.token_urlsafe(36) + "\n", encoding="utf-8")
PY

/app/.venv/bin/superset db upgrade
if [ ! -f "$SUPERSET_HOME/admin-created" ]; then
    password="$(cat "$SUPERSET_HOME/admin-password")"
    set -- --username admin --firstname Local --lastname Admin
    set -- "$@" --email admin@localhost.test --password "$password"
    /app/.venv/bin/superset fab create-admin "$@"
    unset password
    touch "$SUPERSET_HOME/admin-created"
fi
/app/.venv/bin/superset init
/app/.venv/bin/python /opt/local/provision.py
exec /app/.venv/bin/gunicorn --bind 0.0.0.0:8088 --workers 1 --threads 2 --timeout 120 'superset.app:create_app()'
