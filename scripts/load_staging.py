"""Batch registration, Iceberg writes, and the two staging quality gates."""

import json
import logging
import os
import re
from pathlib import Path
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from scripts.sql_files import SQL_ROOT, render


LOG = logging.getLogger(__name__)
SCHEMA = 'iceberg.staging'
BATCHES = f'{SCHEMA}.load_batches'
DQ = f'{SCHEMA}.dq_results'
MODELS = SQL_ROOT / 'models/staging'
CONTROL = SQL_ROOT / 'tech_check/staging'
CHECKS = SQL_ROOT / 'dq_check/staging/tpch'
LOADS = SQL_ROOT / 'query/staging/tpch'
CONTROL_DDL = CONTROL / 'create_tables.sql'
TPCH_DDL = MODELS / 'tpch/create_tables.sql'
BATCH_REGISTRY_SQL = CONTROL / 'batch_registry.sql'
BATCH_PROGRESS_SQL = CONTROL / 'batch_progress.sql'
FINGERPRINT_SQL = CONTROL / 'batch_fingerprints.sql'
BATCH_FINGERPRINTS = f'{SCHEMA}.batch_fingerprints'
FINGERPRINT_ALGORITHM = 'sha256-json-v1'
BATCH_PATTERN = r'^tpch_snapshot_[0-9]{4,}$'
POST_RULES = ('row_count', 'null_keys', 'duplicate_rows', 'invalid_metadata', 'rows_inserted')

SOURCE = json.loads((Path(__file__).resolve().parent / 'sources/tpch.json').read_text(encoding='utf-8'))
SOURCES = SOURCE['tables']
METADATA_COLUMNS = (
    'loaded_at', 'load_date', 'batch_id', 'batch_seq', 'record_source',
)


def sql_text(text):
    return "'" + str(text).replace("'", "''") + "'"


def execute(sql, timeout=60, poll_attempts=4):
    base = os.environ.get('TRINO_URL', 'http://localhost:8080').rstrip('/')
    headers = {'X-Trino-User': os.environ.get('TRINO_USER', 'airflow'), 'X-Trino-Source': 'tpch_staging'}
    request = Request(f'{base}/v1/statement', data=sql.strip().encode('utf-8'), headers=headers)
    rows, names, updated = [], [], None
    while request:
        for attempt in range(poll_attempts):
            try:
                with urlopen(request, timeout=timeout) as response:
                    page = json.load(response)
                break
            except (ConnectionError, TimeoutError, URLError) as error:
                if (request.get_method() != 'GET' or attempt == poll_attempts - 1
                        or isinstance(error, HTTPError) and error.code not in (502, 503, 504)):
                    target = urlsplit(request.full_url).netloc
                    LOG.error('Trino HTTP %s failed for %s: %s', request.get_method(), target, error)
                    raise
                sleep(attempt + 1)
        if 'error' in page:
            raise RuntimeError(f"Trino {page['id']}: {page['error']['message']}")
        if 'columns' in page:
            names = [column['name'] for column in page['columns']]
        rows.extend(dict(zip(names, row)) for row in page.get('data', []))
        updated = page.get('updateCount', updated)
        request = Request(page['nextUri'], headers=headers) if 'nextUri' in page else None
    LOG.info('Trino query %s returned %s rows, updated %s', page['id'], len(rows), updated)
    return rows, updated


def table_name(source):
    return f'{SCHEMA}.tpch_{source}'


def fields(source):
    return SOURCES[source]['columns']


def source_table(source):
    return f"{SOURCE['catalog']}.{SOURCE['schema']}.{source}"


def warehouse():
    name = os.environ.get('WAREHOUSE_BUCKET', 'warehouse')
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', name):
        raise ValueError('WAREHOUSE_BUCKET is not a valid bucket name')
    return name


def filter_batch(batch):
    return render(SQL_ROOT / 'common/staging/batch_filter.sql',
                  load_date=sql_text(batch['load_date']), batch_id=sql_text(batch['batch_id']))


def find_batch(column, value, **options):
    sql = render(BATCH_REGISTRY_SQL, section='find_batch', registry=BATCHES, column=column, value=sql_text(value))
    return execute(sql, **options)[0]


def initialize_batch(run_id, requested_id):
    for sql in render(CONTROL_DDL, section='initialize_batch_control', warehouse=warehouse()).split(';'):
        if sql.strip():
            execute(sql)
    if requested_id:
        if not re.fullmatch(BATCH_PATTERN, requested_id):
            raise ValueError(f'Invalid Airflow batch_id: {requested_id}')
        batches = find_batch('batch_id', requested_id)
    else:
        batches = find_batch('origin_run_id', run_id)
    if len(batches) > 1:
        raise RuntimeError('The batch registry has duplicate identifiers')
    if batches:
        ensure_staging_tables()
        return {**batches[0], 'replay': bool(requested_id)}
    if requested_id:
        raise ValueError(f'Batch {requested_id} does not exist in the Airflow batch registry')

    rows, _ = execute(render(BATCH_REGISTRY_SQL, section='max_sequence', registry=BATCHES))
    seq = (rows[0]['last_seq'] or 0) + 1
    batch_id = f'tpch_snapshot_{seq:04d}'
    execute(render(BATCH_REGISTRY_SQL, section='register_batch', registry=BATCHES, batch_id=sql_text(batch_id),
                   batch_seq=seq, run_id=sql_text(run_id)))
    registered = find_batch('origin_run_id', run_id)
    if len(registered) != 1:
        raise RuntimeError('Failed to register a unique batch for this Airflow run')
    ensure_staging_tables()
    return {**registered[0], 'replay': False}


def record_checks(source, batch, run_id, attempt, phase, checks):
    values = []
    failures = []
    for rule, ok, expected, actual in checks:
        values.append('(' + ', '.join(sql_text(value) for value in (rule, 'PASS' if ok else 'FAIL', expected, actual)) + ')')
        if not ok:
            failures.append(f'{rule}: expected {expected}, actual {actual}')
    rows = ',\n        '.join(values)
    execute(render(CHECKS / 'store_dq.sql', journal=DQ, batch_id=sql_text(batch['batch_id']),
                   run_id=sql_text(run_id), attempt=int(attempt), source=sql_text(source),
                   phase=sql_text(phase), rows=rows))
    if failures:
        raise ValueError(f"{source} / {batch['batch_id']} / {phase}: " + ', '.join(failures))


def profile(source, relation, predicate='TRUE', batch=None):
    keys = SOURCES[source]['key']
    null_condition = ' OR '.join(f'{key} IS NULL' for key in keys)
    metadata_check = ''
    if batch:
        metadata_check = render(CHECKS / 'profile_metadata.sql', loaded_at=sql_text(batch['loaded_at']),
                                batch_seq=int(batch['batch_seq']), record_source=sql_text(source_table(source)))
    rows, _ = execute(render(CHECKS / 'profile.sql', table=relation, predicate=predicate,
                             null_condition=null_condition, keys=', '.join(keys), metadata_check=metadata_check))
    result = rows[0]
    result['duplicate_rows'] = result['row_count'] - result['distinct_keys']
    return result


def pre_load(source, batch, run_id, attempt):
    if batch['replay']:
        saved, _ = execute(render(CHECKS / 'read_replay_count.sql', journal=DQ, source=sql_text(source),
                                  batch_id=sql_text(batch['batch_id']), origin_run_id=sql_text(batch['origin_run_id'])))
        expected_rows = saved[0]['expected_rows']
        if expected_rows is None:
            record_checks(source, batch, run_id, attempt, 'pre', [('input_rows', False, 'Recorded input count', 'Missing')])
        actual = profile(source, table_name(source), filter_batch(batch))
        checks = [('input_rows', actual['row_count'] == expected_rows, expected_rows, actual['row_count'])]
    else:
        info, _ = execute(render(CHECKS / 'source_schema.sql', catalog=SOURCE['catalog'],
                                 schema=sql_text(SOURCE['schema']), source=sql_text(source)))
        actual_fields = [f"{row['column_name']} {row['data_type']}" for row in info]
        checks = [('source_schema', actual_fields == fields(source), ', '.join(fields(source)), ', '.join(actual_fields))]
        if actual_fields != fields(source):
            record_checks(source, batch, run_id, attempt, 'pre', checks)
        actual = profile(source, source_table(source))
        checks.append(('input_rows', actual['row_count'] > 0, '> 0', actual['row_count']))
    checks.extend((name, actual[name] == 0, 0, actual[name]) for name in ('null_keys', 'duplicate_rows'))
    record_checks(source, batch, run_id, attempt, 'pre', checks)
    return actual['row_count']


def ensure_staging_tables():
    for statement in render(TPCH_DDL, warehouse=warehouse()).split(';'):
        if statement.strip():
            execute(statement)


def validate_staging_layout(source):
    location = f's3://{warehouse()}/staging/tpch/{source}'
    rows, _ = execute(f'SHOW CREATE TABLE {table_name(source)}')
    definition = rows[0]['Create Table']
    expected = (f"location = '{location}'", "partitioning = ARRAY['load_date']", "format = 'PARQUET'")
    if not all(value in definition for value in expected):
        raise RuntimeError(f'{table_name(source)} has an unexpected location or layout')


def load(source, batch, expected_rows):
    validate_staging_layout(source)
    table = table_name(source)
    predicate = filter_batch(batch)
    current, _ = execute(render(BATCH_PROGRESS_SQL, section='batch_count', table=table, batch_filter=predicate))
    before = current[0]['row_count']
    if before not in (0, expected_rows) or batch['replay'] and before != expected_rows:
        raise RuntimeError(f'{source}: batch has {before} rows, expected 0 or {expected_rows}')
    source_columns = [field.split()[0] for field in fields(source)]
    column_names = [*source_columns, *METADATA_COLUMNS]
    originals = ', '.join(source_columns)
    columns = ', '.join(column_names)
    values = ', '.join(f'src.{name}' for name in column_names)
    keys = ' AND '.join(f'dst.{key} = src.{key}' for key in SOURCES[source]['key'])
    if batch['replay']:
        incoming = render(LOADS / 'read_stored_snapshot.sql', table=table, columns=columns, batch_filter=predicate)
    else:
        incoming = render(LOADS / 'read_source.sql', columns=originals, loaded_at=sql_text(batch['loaded_at']),
                          load_date=sql_text(batch['load_date']), batch_id=sql_text(batch['batch_id']),
                          batch_seq=int(batch['batch_seq']), record_source=sql_text(source_table(source)),
                          source_table=source_table(source))
    _, inserted = execute(render(LOADS / 'merge_table.sql', table=table, incoming=incoming,
                                 load_date=sql_text(batch['load_date']), keys=keys, columns=columns, values=values))
    return {'expected_rows': expected_rows, 'expected_inserted': expected_rows - before, 'inserted': inserted}


def post_load(source, batch, metrics, run_id, attempt):
    actual = profile(source, table_name(source), filter_batch(batch), batch)
    expected = {'row_count': metrics['expected_rows'], 'null_keys': 0, 'duplicate_rows': 0,
                'invalid_metadata': 0, 'rows_inserted': metrics['expected_inserted']}
    actual['rows_inserted'] = metrics['inserted']
    checks = [(rule, actual[rule] == expected[rule], expected[rule], actual[rule]) for rule in POST_RULES]
    record_checks(source, batch, run_id, attempt, 'post', checks)


def ensure_fingerprint_table():
    tables, _ = execute(f"SHOW TABLES FROM {SCHEMA} LIKE 'batch_fingerprints'")
    if not tables:
        execute(render(CONTROL_DDL, section='create_batch_fingerprints', warehouse=warehouse()))


def batch_fingerprints(batch):
    batch_id = sql_text(batch['batch_id'])
    algorithm = sql_text(FINGERPRINT_ALGORITHM)
    lookup = render(FINGERPRINT_SQL, section='read_fingerprints', registry=BATCH_FINGERPRINTS,
                    batch_id=batch_id, algorithm=algorithm)
    saved, _ = execute(lookup)
    missing = set(SOURCES) - {row['table_name'] for row in saved}
    if missing:
        # Exact ordering inside fixed shards makes the hash independent of scan order and Parquet layout.
        queries = [
            'SELECT * FROM (' + render(FINGERPRINT_SQL, section='table_fingerprint',
                fields=', '.join(f"CAST({column.split()[0]} AS varchar)" for column in fields(source)),
                table=table_name(source), batch_filter=filter_batch(batch),
                record_source=sql_text(source_table(source)), table_name=sql_text(source),
            ) + ')'
            for source in SOURCES if source in missing
        ]
        computed, _ = execute('\nUNION ALL\n'.join(queries))
        if {row['table_name'] for row in computed if row['row_count'] > 0} != missing:
            raise ValueError(f"Невозможно сохранить хеши {batch['batch_id']}: отсутствуют полные данные staging.")
        values = ',\n    '.join(
            f"({sql_text(row['table_name'])}, BIGINT '{int(row['row_count'])}', {sql_text(row['content_sha256'])})"
            for row in computed
        )
        execute(render(FINGERPRINT_SQL, section='store_fingerprints', registry=BATCH_FINGERPRINTS,
                       batch_id=batch_id, algorithm=algorithm, values=values))
        saved, _ = execute(lookup)
    fingerprints = {row['table_name']: (row['row_count'], row['content_sha256']) for row in saved}
    if (len(saved) != len(SOURCES) or fingerprints.keys() != SOURCES.keys()
            or any(count <= 0 or not re.fullmatch(r'[0-9A-F]{64}', digest)
                   for count, digest in fingerprints.values())):
        raise RuntimeError(f"Некорректный набор хешей для {batch['batch_id']}.")
    return fingerprints


def publish_batch(batch, run_id):
    batch_id = sql_text(batch['batch_id'])
    rules = ', '.join(map(sql_text, POST_RULES))
    passed, _ = execute(render(CHECKS / 'publish_dq.sql', journal=DQ, batch_id=batch_id,
                               run_id=sql_text(run_id), rules=rules, rule_count=len(POST_RULES)))
    missing = set(SOURCES) - {row['table_name'] for row in passed}
    if missing:
        raise ValueError('Публикация невозможна. Нет успешных постпроверок: ' + ', '.join(sorted(missing)))
    ensure_fingerprint_table()
    batch_fingerprints(batch)
    # READY is set in one commit. Re-running publication preserves the same state.
    execute(render(BATCH_REGISTRY_SQL, section='mark_ready', registry=BATCHES, batch_id=batch_id))
    rows, _ = execute(render(BATCH_REGISTRY_SQL, section='batch_status', registry=BATCHES, batch_id=batch_id))
    if rows != [{'status_cd': 'READY'}]:
        raise RuntimeError(f"Не удалось подтвердить публикацию {batch['batch_id']}")
    LOG.info('Батч %s опубликован: READY, %s/%s таблиц прошли DQ',
             batch['batch_id'], len(SOURCES), len(SOURCES))


def batch_progress(batch_id):
    rows = find_batch('batch_id', batch_id, timeout=5, poll_attempts=1)
    if not rows:
        return None, {}
    if len(rows) != 1:
        raise RuntimeError(f'В реестре несколько записей для {batch_id}')
    batch = rows[0]
    tables, _ = execute(f"SHOW TABLES FROM {SCHEMA}", timeout=5, poll_attempts=1)
    existing = {row['Table'] for row in tables}
    queries = [
        render(BATCH_PROGRESS_SQL, section='source_progress', source=sql_text(source), table=table_name(source),
               batch_filter=filter_batch(batch))
        for source in SOURCES if f'tpch_{source}' in existing
    ]
    counts, _ = execute(' UNION ALL '.join(queries), timeout=5, poll_attempts=1) if queries else ([], None)
    result = dict.fromkeys(SOURCES, 0)
    result.update({row['source']: row['rows_loaded'] for row in counts})
    return batch['status_cd'], result
