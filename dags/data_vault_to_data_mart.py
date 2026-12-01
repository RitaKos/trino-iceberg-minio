from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, get_current_context, task

from scripts import load_data_mart


@task
def dq_results(window):
    context = get_current_context()
    load_data_mart.check_and_publish(window, f"{context['run_id']}#{context['ti'].try_number}")


with DAG(
    'data_vault_to_data_mart',
    description='Build and validate the customer, order and balance marts',
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    default_args={'retries': 1, 'retry_delay': timedelta(seconds=20)},
    tags=['data_mart', 'tpch', 'dq'],
) as dag:
    window = task(load_data_mart.open_window, task_id='init')('TPCH')
    dimension = task(load_data_mart.load_table, task_id='dim_customer')('dim_customer', window)
    orders = task(load_data_mart.load_table, task_id='fct_order')('fct_order', window)
    balances = task(load_data_mart.load_table, task_id='fct_customer_balance')('fct_customer_balance', window)
    publication = dq_results(window)
    (dimension, orders, balances) >> publication
