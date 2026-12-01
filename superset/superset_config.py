import os
from pathlib import Path


home = Path(os.environ["SUPERSET_HOME"])
SECRET_KEY = (home / "secret-key").read_text(encoding="utf-8").strip()
SQLALCHEMY_DATABASE_URI = f"sqlite:///{home / 'superset.db'}?check_same_thread=false"
ROW_LIMIT = 25_000
