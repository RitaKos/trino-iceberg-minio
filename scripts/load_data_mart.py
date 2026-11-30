"""Build the TPC-H marts from a fixed window of published Data Vault data."""

import logging

from scripts.load_staging import execute, sql_text
from scripts.sql_files import SQL_ROOT, render


LOG = logging.getLogger(__name__)
CONTROL = SQL_ROOT / 'tech_check/data_mart'
LOADS = SQL_ROOT / 'query/data_mart/tpch'
CHECKS = SQL_ROOT / 'dq_check/data_mart/tpch'
MODELS = SQL_ROOT / 'models/data_mart'
PUBLISHED = SQL_ROOT / 'common/data_mart/published_batches.sql'


def open_window(source_system_cd):
    for statement in (MODELS / 'create_tables.sql').read_text(encoding='utf-8').split(';'):
        if statement.strip():
            execute(statement)
    rows, _ = execute(render(CONTROL / 'get_window.sql', source_system_cd=sql_text(source_system_cd)))
    window = {**rows[0], 'source_system_cd': source_system_cd}
    if not window['through_dttm']:
        raise RuntimeError(f'В Data Vault нет загруженных данных {source_system_cd}. Запустите staging_to_data_vault.')
    if window['has_changes']:
        LOG.info('Обработка Data Mart от %s до %s.', window['after_dttm'], window['through_dttm'])
    else:
        LOG.info('В Data Vault нет новых опубликованных изменений.')
    return window


def run_window_sql(path, window):
    parameters = {name: sql_text(window[name]) for name in ('after_dttm', 'through_dttm', 'source_system_cd')}
    published = render(PUBLISHED, **parameters)
    return execute(render(path, published_batches=published, **parameters).rstrip(';'))


def load_table(name, window):
    if not window['has_changes']:
        return
    _, changed = run_window_sql(LOADS / f'{name}.sql', window)
    LOG.info('%s: Trino изменил %s строк.', name, changed)


def check_and_publish(window, dq_run_id):
    if not window['has_changes']:
        return
    rows, _ = run_window_sql(CHECKS / 'validate.sql', window)
    if not rows:
        raise RuntimeError('Проверки Data Mart не вернули результаты.')
    dq_values = ',\n        '.join(
        f"({sql_text(row['object_name'])}, {sql_text(row['rule_cd'])}, BIGINT '{int(row['issue_cnt'])}')"
        for row in rows
    )
    execute(render(CHECKS.parent / 'store_dq.sql', dq_run_id=sql_text(dq_run_id), dq_values=dq_values))
    for row in rows:
        LOG.info('%s.%s: %s нарушений.', row['object_name'], row['rule_cd'], row['issue_cnt'])
    failures = [row['rule_cd'] for row in rows if row['issue_cnt']]
    if failures:
        raise ValueError('Проверки Data Mart не пройдены: ' + ', '.join(failures))
    run_window_sql(CONTROL / 'finish_window.sql', window)
