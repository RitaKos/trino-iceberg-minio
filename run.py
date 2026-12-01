"""Start the local Lakehouse, load its three layers, and open access to Sales Report."""

import argparse
import json
import re
import subprocess
import sys
from http.client import HTTPException
from pathlib import Path
from time import monotonic, sleep
from urllib.request import urlopen
from uuid import uuid4

from scripts.load_data_vault import COMPLETED
from scripts.load_staging import BATCHES, BATCH_REGISTRY_SQL, sql_text
from scripts.sql_files import render


ROOT = Path(__file__).resolve().parent
COMPOSE = ("docker", "compose", "-f", "docker-compose.yml")
AIRFLOW = (*COMPOSE, "--profile", "airflow")
SUPERSET = (*COMPOSE, "--profile", "superset")
DAGS = ("tpch_staging", "staging_to_data_vault", "data_vault_to_data_mart")


def command(*args, capture=False, check=True):
    return subprocess.run(
        args, cwd=ROOT, check=check, encoding="utf-8", errors="replace",
        capture_output=capture, timeout=60 if capture else None,
    )


def service_url(compose, service, port):
    binding = command(*compose, "port", service, str(port), capture=True).stdout.splitlines()[0]
    return f"http://127.0.0.1:{binding.rsplit(':', 1)[-1]}"


def read_health(url):
    try:
        with urlopen(url, timeout=5) as response:
            return json.load(response)
    except (OSError, HTTPException, ValueError):
        return {}


def wait_for(label, predicate, timeout=900, interval=5):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        result = predicate()
        if result:
            return result
        sleep(interval)
    raise RuntimeError(f"Истекло время ожидания: {label}")


def read_command(*args, label):
    for attempt in range(5):
        try:
            return command(*args, capture=True)
        except subprocess.SubprocessError as error:
            if attempt == 4:
                output = (error.stderr or error.stdout or "") if isinstance(error, subprocess.CalledProcessError) else ""
                detail = output.strip() or str(error)
                raise RuntimeError(f"{label}. {detail}") from error
            print(f"{label}. Повторяю через 5 секунд ({attempt + 1}/4).", flush=True)
            sleep(5)


def airflow_json(*args):
    result = read_command(
        *AIRFLOW, "exec", "-T", "airflow", "airflow", *args, "-o", "json",
        label=f"Не удалось получить ответ Airflow ({' '.join(args)})",
    )
    lines = result.stdout.splitlines(keepends=True)
    for line_index, line in enumerate(lines):
        if not line.lstrip().startswith("["):
            continue
        try:
            rows, _ = json.JSONDecoder().raw_decode("".join(lines[line_index:]).lstrip())
            if isinstance(rows, list) and all(isinstance(row, dict) for row in rows):
                return rows
        except ValueError:
            pass
    raise RuntimeError(f"Команда Airflow {' '.join(args)} не вернула список JSON.")


def airflow_ready(url):
    health = read_health(f"{url}/api/v2/monitor/health")
    return all(
        health.get(component, {}).get("status") == "healthy"
        for component in ("metadatabase", "scheduler", "dag_processor")
    )


def discovered_dags():
    errors = airflow_json("dags", "list-import-errors")
    if errors:
        raise RuntimeError(f"Ошибки импорта DAG в Airflow\n{json.dumps(errors, ensure_ascii=False, indent=2)}")
    dags = {row["dag_id"]: row for row in airflow_json("dags", "list")}
    return dags if all(dag in dags for dag in DAGS) else None


def dag_state(dag, run_id):
    return next(
        (row["state"] for row in airflow_json("dags", "list-runs", dag) if row["run_id"] == run_id),
        None,
    )


def run_dag(dag, run_id, airflow_url, *, resume):
    if not resume or dag_state(dag, run_id) is None:
        print(f"Запускаю {dag} ({run_id})", flush=True)
        command(*AIRFLOW, "exec", "-T", "airflow", "airflow", "dags", "trigger", "-r", run_id, dag)

    def succeeded():
        state = dag_state(dag, run_id)
        if state == "failed":
            raise RuntimeError(f"Упал {dag}. Откройте логи запуска {run_id} в {airflow_url}/dags/{dag}/runs/{run_id}")
        return state == "success"

    wait_for(f"{dag} / {run_id}. Логи в {airflow_url}/dags/{dag}/runs/{run_id}", succeeded, interval=10)
    print(f"{dag} завершился успешно", flush=True)


def trino_rows(sql):
    client = (
        "import json, sys; from scripts.load_staging import execute; "
        "print(json.dumps(execute(sys.argv[1], timeout=15, poll_attempts=2)[0]))"
    )
    result = read_command(
        *AIRFLOW, "exec", "-T", "airflow", "python", "-c", client, sql,
        label="Не удалось прочитать реестр через Trino",
    )
    return json.loads(result.stdout)


def vault_status(batch_id):
    rows = trino_rows(
        "SELECT status_cd FROM iceberg.data_vault.load_batches "
        f"WHERE source_system_cd = 'TPCH' AND batch_id = {sql_text(batch_id)}",
    )
    return rows[0]["status_cd"] if rows and rows[0]["status_cd"] in COMPLETED else None


def main(run_id, *, resume):
    print("Запускаю Lakehouse и Airflow", flush=True)
    command(*AIRFLOW, "up", "-d", "--build")
    trino_url = service_url(AIRFLOW, "trino", 8080)
    airflow_url = service_url(AIRFLOW, "airflow", 8080)
    wait_for("Trino", lambda: read_health(f"{trino_url}/v1/info").get("starting") is False)
    wait_for("бакет MinIO", lambda: command(
        *AIRFLOW, "exec", "-T", "mc", "sh", "-c", '/usr/bin/mc ls "minio/$WAREHOUSE_BUCKET"',
        capture=True, check=False,
    ).returncode == 0)
    wait_for("Airflow", lambda: airflow_ready(airflow_url))
    dags = wait_for("регистрация DAG в Airflow", discovered_dags)
    paused = [dag for dag in DAGS if str(dags[dag].get("is_paused")).lower() == "true"]
    if paused:
        raise RuntimeError(f"Включите DAG в Airflow и повторите запуск: {', '.join(paused)}")

    run_dag(DAGS[0], run_id, airflow_url, resume=resume)
    batches = trino_rows(render(
        BATCH_REGISTRY_SQL, section="find_batch", registry=BATCHES,
        column="origin_run_id", value=sql_text(run_id),
    ))
    if len(batches) != 1 or batches[0]["status_cd"] != "READY":
        raise RuntimeError(f"Staging не опубликовал батч. Проверьте запуск {run_id} в Airflow.")
    batch_id = batches[0]["batch_id"]

    run_dag(DAGS[1], run_id, airflow_url, resume=resume)
    status = wait_for(f"публикация {batch_id} в Data Vault. Логи в {airflow_url}/dags/{DAGS[1]}", lambda: vault_status(batch_id))
    print(f"Батч {batch_id} в Data Vault: {status}", flush=True)
    run_dag(DAGS[2], run_id, airflow_url, resume=resume)

    print("Запускаю Superset", flush=True)
    command(*SUPERSET, "up", "--build", "--wait", "--wait-timeout", "240", "superset")
    superset_url = service_url(SUPERSET, "superset", 8088)
    print(f"Sales Report: {superset_url}/superset/dashboard/sales-report/", flush=True)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resume", metavar="RUN_ID", help="Продолжить прерванный автоматический запуск.")
    args = parser.parse_args()
    if args.resume and not re.fullmatch(r"manual__lakehouse_[0-9a-f]{32}", args.resume):
        parser.error("--resume ожидает RUN_ID, напечатанный предыдущим запуском run.py")
    run_id = args.resume or f"manual__lakehouse_{uuid4().hex}"
    try:
        main(run_id, resume=bool(args.resume))
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Запуск остановлен. {error}", file=sys.stderr)
        print(f"Продолжить из того же Compose-проекта: python run.py --resume {run_id}", file=sys.stderr)
        sys.exit(1)
