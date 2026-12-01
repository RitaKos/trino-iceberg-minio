# Прототип Lakehouse

Локальный стенд на Trino, Iceberg, MinIO, Airflow и Superset. Источник — восемь таблиц `tpch.tiny`.

## Документация данных

1. [Описание источника TPC-H](docs/tpch_source_description.md) — предметная область, структура таблиц, объёмы, логические ключи, доля NULL и ER-диаграмма.
2. [Модель Data Vault и метаданные для каталога](docs/data_vault_model.md) — ER-диаграмма, правила формирования ключей и JSON для импорта.
3. [Модель Data Mart](docs/data_mart_model.md) — ER-диаграмма, гранулярность, правила расчёта и JSON для импорта.

## Доступ к сервисам

- **Airflow.** Откройте [localhost:8082](http://localhost:8082) и войдите как `admin`. Пайплайны находятся в меню **DAGs**. После запуска Airflow получите пароль из корня репозитория командой `docker compose --profile airflow exec airflow cat simple_auth_manager_passwords.json.generated`.
- **Trino и DBeaver.** [Trino Web UI](http://localhost:8080/ui/) показывает состояние запросов. Для работы с таблицами в DBeaver создайте подключение с драйвером **Trino**, хостом `localhost`, портом `8080`, каталогом `iceberg` и пользователем `trino`. Пароль оставьте пустым и нажмите **Проверить соединение**.
- **MinIO.** Откройте [localhost:9001](http://localhost:9001). С настройками по умолчанию логин `admin`, пароль `password`. В бакете `warehouse` находятся пути `staging/tpch/`, `data_vault/` и `data_mart/`.
- **Superset.** Откройте [Sales Report](http://127.0.0.1:8088/superset/dashboard/sales-report/) и войдите как `admin`. Получите пароль из корня репозитория.

  ```bash
  docker compose --profile superset exec superset sh -c 'cat "$SUPERSET_HOME/admin-password"'
  ```

## Запуск и инициализация

### Автоматический запуск

**Требования.** Python 3.9 или новее и запущенный Docker Desktop.

Выполните из корня репозитория.

```bash
python run.py
```

Скрипт поднимет стенд, последовательно запустит три DAG и выведет ссылку на Sales Report. Как получить пароль, описано в разделе [«Доступ к сервисам»](#доступ-к-сервисам).

> **Примечание.** Если прогон прервался, выполните `python run.py --resume RUN_ID` в том же Compose-проекте. Значение `RUN_ID` берётся из вывода скрипта.

### Ручной запуск

1. Запустите Docker Desktop и выполните команду в терминале.

   ```bash
   docker compose --profile airflow up -d
   ```

2. Дождитесь запуска [Trino](http://localhost:8080/ui/) и появления бакета `warehouse` в [MinIO](http://localhost:9001/).
3. В Airflow запустите DAG `tpch_staging` с пустым `batch_id` и дождитесь успешного завершения. В схеме `iceberg.staging` появятся таблицы источника и результаты DQ в `dq_results`. Статус батча в `load_batches` — `READY`.
4. Запустите DAG `staging_to_data_vault` без параметров и дождитесь успешного завершения. В схеме `iceberg.data_vault` появятся данные модели и результаты DQ в `dq_results`. Статус того же батча в `load_batches` — `LOADED`.
5. Запустите DAG `data_vault_to_data_mart` без параметров и дождитесь успешного завершения. В схеме `iceberg.data_mart` появятся `dim_customer`, `fct_order`, `fct_customer_balance` и результаты DQ в `dq_results`. В `load_state` сохраняется время, до которого обработаны данные Data Vault.
6. Запустите Superset для просмотра Sales Report.

   ```bash
   docker compose --profile superset up --build --wait --wait-timeout 240 superset
   ```

## DAG

**`tpch_staging`**

- Задача `init` создаёт таблицы staging и регистрирует батч.
- Пустой `batch_id` создаёт снимок. Указанный `batch_id` повторно проверяет уже сохранённый снимок.
- Для восьми таблиц выполняет `dq_pre → load → dq_post`. Проверяет схему, объём, заполненность и уникальность ключей, метаданные и число вставок.
- После DQ сохраняет хеши таблиц и присваивает батчу `READY`.

**`staging_to_data_vault`**

- Задача `init` создаёт таблицы Data Vault.
- Запускается без параметров. В графе видны отдельные задачи по таблицам, DQ и публикация.
- Обрабатывает по одному батчу на источник за запуск. Если очередь ещё не пуста, автоматически запускает следующий прогон.
- Совпавшие по хешам снимки помечает `NO_CHANGES`. Из изменившихся таблиц добавляет новые ключи и связи, а в сателлиты — версии с новым `hash_diff`.
- Проверяет уникальность, полноту ключей и связи. После DQ ставит `LOADED`.
- Профиль клиента, ПД и баланс загружаются в три отдельных сателлита.

**`data_vault_to_data_mart`**

- Задача `init` создаёт таблицы Data Mart и определяет окно загрузки.
- Читает опубликованные данные Data Vault. Собирает историческое измерение клиентов, добавляет наблюдения баланса и пересчитывает затронутые заказы.
- Задача `dq_results` проверяет ключи, интервалы, полноту и суммы. Результаты `PASS` и `FAIL` сохраняются в `dq_results`. При успехе обновляется контрольное время в `load_state`.

### Как восстановить загрузку после падения

**Staging**

1. В упавшем запуске `tpch_staging` откройте **Logs** задачи со статусом **Failed**. Краткая сводка доступна в `report_batch_failure`.
2. В том же запуске выберите **Clear** для упавших и зависимых задач. Параметры запуска сохранятся.

**Data Vault**

1. В упавшем запуске `staging_to_data_vault` откройте **Logs** задачи со статусом **Failed**.
2. Запустите `staging_to_data_vault` заново без параметров.

**Data Mart**

1. В упавшем запуске `data_vault_to_data_mart` откройте **Logs** задачи со статусом **Failed**.
2. Запустите `data_vault_to_data_mart` заново без параметров.

## Где искать код

| Путь | Что здесь лежит |
|---|---|
| [`docker-compose.yml`](docker-compose.yml), [`.env.example`](.env.example) | Сервисы стенда, порты и настройки окружения |
| [`trino/iceberg.properties`](trino/iceberg.properties), [`minio/`](minio/) | Подключение Trino к Iceberg и файлы сборки MinIO и `mc` |
| [`dags/`](dags/) | `tpch_pipeline.py` для staging, `staging_to_data_vault.py` для Data Vault, `data_vault_to_data_mart.py` для Data Mart |
| [`scripts/`](scripts/), [`scripts/sources/tpch.json`](scripts/sources/tpch.json) | Загрузчики Python, клиент Trino, подстановка параметров в SQL, поля и ключи TPC-H |
| [`sql/models/`](sql/models/) | DDL [staging TPC-H](sql/models/staging/tpch/create_tables.sql), [Data Vault](sql/models/data_vault/create_tables.sql) и [Data Mart](sql/models/data_mart/create_tables.sql) |
| [`sql/query/`](sql/query/) | SQL загрузки и преобразований для [staging](sql/query/staging/tpch/), [Data Vault](sql/query/data_vault/tpch/) и [Data Mart](sql/query/data_mart/tpch/) |
| [`sql/tech_check/`](sql/tech_check/) | В staging хранятся DDL служебных таблиц и запросы к реестру, состоянию и хешам батчей. В Data Vault — очередь и статусы батчей. В Data Mart — чтение и сохранение окна загрузки |
| [`sql/dq_check/`](sql/dq_check/) | Правила DQ, запись результатов и запросы для диагностики [staging](sql/dq_check/staging/inspect_batches.sql) и [Data Mart](sql/dq_check/data_mart/inspect_marts.sql) |
| [`sql/common/`](sql/common/) | Фильтр [батча staging](sql/common/staging/batch_filter.sql) и выборка [опубликованных батчей Data Vault](sql/common/data_mart/published_batches.sql) |
| [`superset/`](superset/) | Сборка Superset, SQL датасета и настройка Sales Report |
| [`docs/`](docs/) | Описание TPC-H, модели, ER-диаграммы и метаданные для каталога |

## Как подключить новый источник

1. Опишите каталог, схему, поля и ключи в `scripts/sources/<источник>.json`. Добавьте DDL в `sql/models/staging/<источник>/create_tables.sql`.
2. Добавьте загрузчик по примеру `scripts/load_staging.py` и DAG в `dags/`. Положите SQL загрузки в `sql/query/staging/<источник>/`, а проверки в `sql/dq_check/staging/<источник>/`. Регистрируйте батчи в общем `iceberg.staging.load_batches` с отдельным префиксом `batch_id` для источника. Присваивайте статус `READY` после DQ.
3. Добавьте SQL загрузки в `sql/query/data_vault/<источник>/` и проверки в `sql/dq_check/data_vault/<источник>/`. При необходимости дополните `sql/models/data_vault/create_tables.sql`. В `SOURCE_MAPPINGS` файла `scripts/load_data_vault.py` укажите код источника, каталог SQL, шаблон `batch_id`, целевые объекты, соответствие таблиц Staging целевым объектам, DQ и функции работы с хешами снимка. DAG `staging_to_data_vault` подключит источник из этого реестра.
4. Если источник нужен в витринах, добавьте его SQL и DQ в `sql/query/data_mart/<источник>/` и `sql/dq_check/data_mart/<источник>/`. Обновите `scripts/load_data_mart.py` и `dags/data_vault_to_data_mart.py`. Сейчас в DAG указан код `TPCH`, а загрузчик и проверки используют каталоги `tpch`.
