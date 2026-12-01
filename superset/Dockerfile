FROM apache/superset:6.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python 'trino[sqlalchemy]==0.336.0'
RUN mkdir -p /app/superset_home && chown superset:superset /app/superset_home
COPY --chown=superset:superset boot.sh superset_config.py provision.py sales.sql /opt/local/
USER superset
