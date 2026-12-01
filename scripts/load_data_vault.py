"""Dispatch staging batches to the SQL mappings for each source system."""

import logging
import re

from scripts.load_staging import (
    BATCH_PATTERN,
    batch_fingerprints,
    ensure_fingerprint_table,
    execute,
    filter_batch,
    sql_text,
)
from scripts.sql_files import render


LOG = logging.getLogger(__name__)
COMPLETED = {'LOADED', 'NO_CHANGES'}
CUSTOMER_SATELLITES = ('sat_customer_profile_tpch', 'sat_customer_pd_tpch', 'sat_customer_balance_tpch')
SOURCE_MAPPINGS = {
    'TPCH': {
        'directory': 'tpch',
        'batch_pattern': BATCH_PATTERN,
        'keys': ('hub_customer', 'hub_order', 'hub_part', 'hub_supplier', 'ref_nation', 'ref_region'),
        'links': ('link_order_customer', 'link_part_supplier', 'link_order_line'),
        'satellites': (
            *CUSTOMER_SATELLITES, 'sat_order_tpch', 'sat_order_line_tpch', 'sat_part_tpch',
            'sat_supplier_tpch', 'sat_part_supplier_tpch', 'sat_ref_nation_tpch', 'sat_ref_region_tpch',
        ),
        'checks': ('dq_keys', 'dq_coverage', 'dq_customer_satellites', 'dq_relationships'),
        'fingerprints': batch_fingerprints,
        'ensure_fingerprints': ensure_fingerprint_table,
        'target_sources': {
            'hub_customer': 'customer', **dict.fromkeys(CUSTOMER_SATELLITES, 'customer'),
            'hub_order': 'orders', 'link_order_customer': 'orders', 'sat_order_tpch': 'orders',
            'link_order_line': 'lineitem', 'sat_order_line_tpch': 'lineitem',
            'hub_part': 'part', 'sat_part_tpch': 'part',
            'link_part_supplier': 'partsupp', 'sat_part_supplier_tpch': 'partsupp',
            'hub_supplier': 'supplier', 'sat_supplier_tpch': 'supplier',
            'ref_nation': 'nation', 'sat_ref_nation_tpch': 'nation',
            'ref_region': 'region', 'sat_ref_region_tpch': 'region',
        },
    },
}


def initialize_tables(sql_root):
    ddl = sql_root / 'models/data_vault/create_tables.sql'
    for statement in ddl.read_text(encoding='utf-8').split(';'):
        if statement.strip():
            execute(statement)


def run_sql(sql_dir, name, params, *, section=None, dq_values=None):
    literals = {key: sql_text(value) for key, value in params.items() if value is not None}
    if 'load_date' in literals:
        literals['batch_filter'] = filter_batch(params)
    if dq_values is not None:
        literals['dq_values'] = ',\n        '.join(
            f"({sql_text(row['object_name'])}, {sql_text(row['rule_cd'])}, BIGINT '{int(row['issue_cnt'])}')"
            for row in dq_values
        )
    return execute(render(sql_dir / f'{name}.sql', section=section, **literals).rstrip(';'))


def get_batch(sql_root, params):
    rows, _ = run_sql(sql_root / 'tech_check/data_vault', 'batch_registry', params, section='get_batch')
    if len(rows) != 1:
        raise ValueError(f"Ожидалась одна запись для батча {params['batch_id']}, найдено {len(rows)}.")
    return {**params, **rows[0]}


def prepare_batch(sql_root, source, batch_id):
    if source not in SOURCE_MAPPINGS:
        raise ValueError(f'Источник {source} не подключён к Data Vault.')
    mapping = SOURCE_MAPPINGS[source]
    if not isinstance(batch_id, str) or not re.fullmatch(mapping['batch_pattern'], batch_id):
        raise ValueError(f'Некорректный batch_id для {source}.')
    params = {'source_system_cd': source, 'batch_id': batch_id, 'batch_pattern': mapping['batch_pattern']}
    batch = get_batch(sql_root, params)
    if batch['staging_status'] != 'READY':
        raise ValueError(f"Батч {batch_id} не готов в staging. Статус: {batch['staging_status'] or 'NOT_READY'}.")
    if batch['vault_status'] in COMPLETED:
        LOG.info('%s / %s уже обработан (%s). Новых строк: 0.', source, batch_id, batch['vault_status'])
        return batch

    control = sql_root / 'tech_check/data_vault'
    earlier, _ = run_sql(control, 'batch_queue', batch, section='earlier_batches')
    if earlier:
        pending = ', '.join(f"{row['batch_id']} ({row['status_cd'] or 'NOT_READY'})" for row in earlier)
        raise ValueError(f'Сначала обработайте предыдущие батчи источника: {pending}.')
    previous, _ = run_sql(control, 'batch_queue', batch, section='previous_batch')
    mapping['ensure_fingerprints']()
    current_hashes = mapping['fingerprints'](batch)
    previous_hashes = mapping['fingerprints'](previous[0]) if previous else {}
    changed = sorted(table for table, fingerprint in current_hashes.items()
                     if previous_hashes.get(table) != fingerprint)

    run_sql(control, 'batch_registry', batch, section='start_batch')
    batch = get_batch(sql_root, batch)
    if batch['vault_status'] != 'LOADING' or not batch['load_dttm']:
        raise RuntimeError(f'Не удалось начать загрузку батча {batch_id}.')
    if not changed:
        LOG.info('Батч %s совпадает с %s по всем хешам. Новых строк: 0.',
                 batch_id, previous[0]['batch_id'])
        return finish_batch(sql_root, batch, 'NO_CHANGES')
    LOG.info('%s / %s: %s строк в staging, изменились %s. Метка загрузки %s.',
             source, batch_id, sum(count for count, _ in current_hashes.values()),
             ', '.join(changed), batch['load_dttm'])
    return {**batch, 'changed_tables': changed}


def load_target(sql_root, batch, target):
    if not batch or batch['vault_status'] in COMPLETED:
        return None
    mapping = SOURCE_MAPPINGS[batch['source_system_cd']]
    if mapping['target_sources'][target] not in batch.get('changed_tables', mapping['target_sources'].values()):
        return None
    LOG.info('Батч %s, объект %s.', batch['batch_id'], target)
    target_dir = sql_root / 'query/data_vault' / mapping['directory']
    _, inserted = run_sql(target_dir, target, batch)
    LOG.info('Объект %s: вставлено %s строк.', target, inserted)
    return inserted or 0


def load_group(sql_root, batch, group):
    mapping = SOURCE_MAPPINGS[batch['source_system_cd']]
    return {target: load_target(sql_root, batch, target) or 0 for target in mapping[group]}


def finish_batch(sql_root, batch, status):
    run_sql(sql_root / 'tech_check/data_vault', 'batch_registry',
            {**batch, 'result_status': status}, section='finish_batch')
    completed = get_batch(sql_root, batch)
    if completed['vault_status'] != status:
        raise RuntimeError(f"Не удалось подтвердить статус {status} для {batch['batch_id']}.")
    return completed


def validate_batch(sql_root, batch, dq_run_id):
    if not batch or batch['vault_status'] in COMPLETED:
        return 0
    mapping = SOURCE_MAPPINGS[batch['source_system_cd']]
    checks_dir = sql_root / 'dq_check/data_vault'
    source_dir = checks_dir / mapping['directory']
    checks = []
    for name in mapping['checks']:
        rows, _ = run_sql(source_dir, name, batch)
        if not rows:
            raise RuntimeError(f'DQ-запрос {name} не вернул результаты.')
        checks.extend(rows)
    run_sql(checks_dir, 'store_dq', {**batch, 'dq_run_id': dq_run_id}, dq_values=checks)
    failures = [f"{row['object_name']}.{row['rule_cd']}={row['issue_cnt']}" for row in checks if row['issue_cnt']]
    if failures:
        raise ValueError('Проверки Data Vault не пройдены: ' + ', '.join(failures))

    return len(checks)


def publish_batch(sql_root, batch, check_count):
    if not batch or batch['vault_status'] in COMPLETED:
        return
    if not check_count:
        raise RuntimeError(f"Батч {batch['batch_id']} не прошёл проверки Data Vault.")
    finish_batch(sql_root, batch, 'LOADED')
    LOG.info('Батч %s загружен в Data Vault. Пройдено проверок: %s.', batch['batch_id'], check_count)


def validate_and_finish(sql_root, batch, dq_run_id):
    publish_batch(sql_root, batch, validate_batch(sql_root, batch, dq_run_id))


def pending_batches(sql_root, source):
    mapping = SOURCE_MAPPINGS[source]
    control = sql_root / 'tech_check/data_vault'
    params = {'source_system_cd': source, 'batch_pattern': mapping['batch_pattern']}
    queue, _ = run_sql(control, 'batch_queue', params, section='pending_batches')
    if (len({row['batch_id'] for row in queue}) != len(queue)
            or len({row['batch_seq'] for row in queue}) != len(queue)):
        raise RuntimeError(f'Дубли в очереди батчей {source}. Проверьте реестры staging и Data Vault.')

    return queue


def load_source(sql_root, source, attempt_id):
    queue = pending_batches(sql_root, source)
    LOG.info('%s: батчей к обработке: %s.', source, len(queue))
    for position, pending in enumerate(queue, start=1):
        batch_id = pending['batch_id']
        LOG.info('%s: батч %s (%s из %s).', source, batch_id, position, len(queue))
        try:
            batch = prepare_batch(sql_root, source, batch_id)
            for group in ('keys', 'links', 'satellites'):
                load_group(sql_root, batch, group)
            validate_and_finish(sql_root, batch, f'{attempt_id}/{source}/{batch_id}')
        except Exception:
            LOG.exception('%s: обработка остановлена на %s. Следующие батчи ждут.', source, batch_id)
            raise
