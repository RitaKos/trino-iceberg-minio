from datetime import datetime, timedelta, timezone
from hashlib import sha256

from airflow.exceptions import AirflowSkipException
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, TaskGroup, get_current_context, task

from scripts import load_data_vault
from scripts.sql_files import SQL_ROOT


DAG_ID = 'staging_to_data_vault'
RETRY_DELAY = timedelta(seconds=20)


@task
def init():
    load_data_vault.initialize_tables(SQL_ROOT)


@task
def prepare(source):
    queue = load_data_vault.pending_batches(SQL_ROOT, source)
    if queue:
        return load_data_vault.prepare_batch(SQL_ROOT, source, queue[0]['batch_id'])
    return None


@task(trigger_rule='none_failed')
def load_table(batch, target):
    if load_data_vault.load_target(SQL_ROOT, batch, target) is None:
        raise AirflowSkipException('Для таблицы нет новых данных.')


@task(trigger_rule='none_failed')
def dq(batch):
    if not batch or batch['vault_status'] in load_data_vault.COMPLETED:
        return 0
    context = get_current_context()
    attempt = f"{context['run_id']}#{context['ti'].try_number}"
    dq_run_id = f"{attempt}/{batch['source_system_cd']}/{batch['batch_id']}"
    return load_data_vault.validate_batch(SQL_ROOT, batch, dq_run_id)


@task
def publish(batch, check_count):
    load_data_vault.publish_batch(SQL_ROOT, batch, check_count)


@task.short_circuit
def continue_if_pending():
    if not any(load_data_vault.pending_batches(SQL_ROOT, source) for source in load_data_vault.SOURCE_MAPPINGS):
        return False
    context = get_current_context()
    run_hash = sha256(context['run_id'].encode()).hexdigest()
    context['ti'].xcom_push(key='continuation_run_id', value=f'continuation__{run_hash}')
    return True


with DAG(
    DAG_ID,
    description='Process the staging backlog in sequence for each source',
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    default_args={'retries': 1, 'retry_delay': RETRY_DELAY},
    tags=['data_vault', 'dq'],
) as dag:
    initialization = init()
    continuation = continue_if_pending()
    for source, mapping in load_data_vault.SOURCE_MAPPINGS.items():
        with TaskGroup(group_id=source.lower()):
            batch = prepare(source)
            initialization >> batch
            previous = batch
            for group_name in ('keys', 'links', 'satellites'):
                with TaskGroup(group_id=group_name) as group:
                    for target in mapping[group_name]:
                        load_table.override(task_id=target)(batch, target)
                previous >> group
                previous = group
            checks = dq(batch)
            previous >> checks
            publish(batch, checks) >> continuation

    continuation >> TriggerDagRunOperator(
        task_id='next_batch',
        trigger_dag_id=DAG_ID,
        trigger_run_id="{{ ti.xcom_pull(task_ids='continue_if_pending', key='continuation_run_id') }}",
        skip_when_already_exists=True,
    )
