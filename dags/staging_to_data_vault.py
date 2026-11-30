from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, get_current_context, task

from scripts import load_data_vault
from scripts.sql_files import SQL_ROOT


RETRY_DELAY = timedelta(seconds=20)


@task(retries=1, retry_delay=RETRY_DELAY)
def process_source(source):
    context = get_current_context()
    attempt_id = f"{context['run_id']}#{context['ti'].try_number}"
    load_data_vault.load_source(SQL_ROOT, source, attempt_id)


with DAG(
    'staging_to_data_vault',
    description='Process the staging backlog in sequence for each source',
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    tags=['data_vault', 'dq'],
) as dag:
    for source in load_data_vault.SOURCE_MAPPINGS:
        process_source.override(task_id=f'process_{source.lower()}')(source)
