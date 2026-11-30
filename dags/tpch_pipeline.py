import logging
import socket
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from urllib.error import URLError

from airflow.exceptions import AirflowException
from airflow.sdk import DAG, Param, TaskGroup, get_current_context, task

from scripts import load_staging


LOG = logging.getLogger(__name__)
RESUME = 'После устранения причины выполните Clear для упавших задач и их зависимых задач в том же запуске.'


@contextmanager
def log_failure():
    ti = get_current_context()['ti']
    try:
        yield
    except Exception as error:
        reason = error.reason if isinstance(error, URLError) else error
        if isinstance(reason, socket.gaierror):
            summary = 'Airflow не смог разрешить имя хоста при запросе к Trino.'
            action = 'Проверьте имя хоста в логе задачи и общую сеть Docker для Airflow и Trino.'
        elif isinstance(reason, (OSError, URLError)):
            summary = 'Ошибка транспорта при запросе к Trino.'
            action = 'Проверьте доступность Trino из контейнера Airflow.'
        elif isinstance(error, ValueError):
            summary = str(error)
            action = 'Проверьте журнал DQ и ожидаемые значения в логе задачи.'
        else:
            summary = str(error)
            action = 'Откройте Logs этой задачи и проверьте сообщение Trino.'
        LOG.error('%s %s', summary, action)
        try:
            ti.xcom_push(key='failure_summary', value={'summary': summary, 'action': action})
        except Exception:
            LOG.warning('Не удалось передать описание ошибки в сводку батча.', exc_info=True)
        raise


@task(retries=2, retry_delay=timedelta(seconds=20))
def init_batch():
    context = get_current_context()
    with log_failure():
        batch = load_staging.initialize_batch(context['run_id'], context['params']['batch_id'])
        LOG.info("Batch %s (#%s), replay=%s", batch['batch_id'], batch['batch_seq'], batch['replay'])
        return batch


@task(retries=1, retry_delay=timedelta(seconds=10))
def dq_pre(source, batch):
    context = get_current_context()
    with log_failure():
        return load_staging.pre_load(source, batch, context['run_id'], context['ti'].try_number)


@task(retries=1, retry_delay=timedelta(seconds=10))
def load(source, batch, expected_rows):
    with log_failure():
        return load_staging.load(source, batch, expected_rows)


@task(retries=1, retry_delay=timedelta(seconds=10))
def dq_post(source, batch, metrics):
    context = get_current_context()
    with log_failure():
        load_staging.post_load(source, batch, metrics, context['run_id'], context['ti'].try_number)


@task(retries=1, retry_delay=timedelta(seconds=10))
def publish_batch(batch):
    with log_failure():
        load_staging.publish_batch(batch, get_current_context()['run_id'])


@task(trigger_rule='all_done')
def report_batch_failure():
    context = get_current_context()
    ti = context['ti']
    run_id = context['run_id']
    states = ti.get_task_states(dag_id=ti.dag_id, run_ids=[run_id]).get(run_id, {})
    if states.get('publish_batch') == 'success':
        return

    batch = ti.xcom_pull(task_ids='init_batch')
    batch_id = batch['batch_id'] if batch else context['params']['batch_id']
    LOG.error('Сбой батча %s, запуск %s.', batch_id or 'с неизвестным ID', run_id)
    failed = sorted(task_id for task_id, state in states.items() if state == 'failed')
    if not failed:
        LOG.error('Публикация не завершилась. Проверьте статусы задач в Task Instances.')
    for task_id in failed:
        details = ti.xcom_pull(task_ids=task_id, key='failure_summary')
        if details:
            LOG.error('%s: %s %s', task_id, details['summary'], details['action'])
        else:
            LOG.error('%s: подробности в Logs упавшей задачи.', task_id)

    try:
        if batch_id:
            status, counts = load_staging.batch_progress(batch_id)
            if counts:
                stored = [f'{source} ({count})' for source, count in counts.items() if count]
                missing = [source for source, count in counts.items() if not count]
                LOG.error('Статус публикации: %s.', status or 'NOT_READY')
                LOG.error('Есть строки в %s из %s таблиц: %s. Пустые таблицы: %s.',
                          len(stored), len(counts), ', '.join(stored) or '—', ', '.join(missing) or '—')
            else:
                LOG.error('В реестре нет записи для батча %s.', batch_id)
        else:
            LOG.error('ID батча не получен. Проверьте Logs задачи init_batch.')
    except Exception:
        LOG.warning('Состояние записи и публикации не подтверждено. После восстановления Trino проверьте реестр.',
                    exc_info=True)
    if batch and batch['replay']:
        LOG.error('Для дозагрузки батча повторите упавшие задачи исходного запуска %s.',
                  batch['origin_run_id'])
    else:
        LOG.error(RESUME)
    raise AirflowException('Батч не прошёл все шаги. Сводка и действия указаны в Logs.')


with DAG(
    'tpch_staging',
    description='Load a TPC-H snapshot or replay an existing batch with staging DQ',
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    tags=['tpch', 'staging', 'dq'],
    params={
        'batch_id': Param(None, type=['null', 'string'], pattern=load_staging.BATCH_PATTERN,
                          description='Empty for a new TPC-H snapshot. Enter an existing tpch_snapshot_… to replay it.'),
    },
) as dag:
    batch = init_batch()
    post_checks = []
    pipeline_tasks = [batch]
    for source in load_staging.SOURCES:
        with TaskGroup(group_id=source):
            expected_rows = dq_pre(source, batch)
            metrics = load(source, batch, expected_rows)
            post_check = dq_post(source, batch, metrics)
            post_checks.append(post_check)
            pipeline_tasks.extend((expected_rows, metrics, post_check))
    publication = publish_batch(batch)
    report = report_batch_failure()
    for post_check in post_checks:
        post_check >> publication
    for pipeline_task in (*pipeline_tasks, publication):
        pipeline_task >> report
