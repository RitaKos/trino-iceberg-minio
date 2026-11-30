# Модель Data Mart

Слой в схеме `iceberg.data_mart` отвечает на вопросы о заказах по клиентам, странам, регионам, сегментам и датам. История баланса доступна отдельно по ключу клиента.

| Таблица | Гранулярность | Логический ключ |
|---|---|---|
| `dim_customer` | Версия клиента | `(customer_hk, valid_from_dttm)` |
| `fct_order` | Заказ | `order_hk` |
| `fct_customer_balance` | Первое наблюдение или изменение баланса клиента | `(customer_hk, account_balance_dttm)` |

## Логическая ER-диаграмма

```mermaid
erDiagram
    dim_customer ||..o{ fct_order : "customer_hk + order_dt"
    dim_customer ||..o{ fct_customer_balance : "customer_hk + account_balance_dttm"

    dim_customer {
        varchar customer_hk PK
        timestamp valid_from_dttm PK
        timestamp valid_to_dttm
        varchar customer_bk
        varchar customer_full_name "personal_data"
        varchar customer_address_txt "personal_data"
        varchar customer_phone_num "personal_data"
        varchar country_bk
        varchar country_name
        varchar region_bk
        varchar region_name
        varchar market_segment_cd
        varchar customer_comment_desc
    }
    fct_order {
        varchar order_hk PK
        varchar order_bk
        varchar customer_hk FK
        date order_dt
        varchar order_status
        varchar order_priority_cd
        decimal order_gross_amt
        decimal order_discount_amt
        decimal order_tax_amt
        decimal order_total_amt
    }
    fct_customer_balance {
        varchar customer_hk PK, FK
        timestamp account_balance_dttm PK
        decimal account_balance_amt
    }
```

Связи логические. При соединении по `customer_hk` момент должен попасть в интервал `[valid_from_dttm, valid_to_dttm)`. Для заказа используем начало дня `order_dt` по Москве, для баланса — `account_balance_dttm`. В витринах доступны данные батчей Data Vault со статусом `LOADED`.

## Клиенты и баланс

- `dim_customer` объединяет профиль и контакты из клиентских сателлитов, страну и регион — из справочных сателлитов. Изменения, зарегистрированные в один момент, образуют одну версию. Границы первой и текущей версий — технические `0001-01-01 UTC` и `9999-12-31 UTC`. Для заказов до первого снимка это означает использование первого известного профиля.
- ФИО, адрес и телефон маркированы `personal_data` в каталоге. Тег описывает поля. Права доступа настраиваются отдельно.
- `fct_customer_balance` сохраняет первое известное значение и каждое изменение баланса. `account_balance_dttm` — время регистрации в Data Vault. Для даты заказа берём последнюю запись клиента на начало дня или раньше. До первого наблюдения баланс неизвестен.

## Заказы

Количество заказов — `COUNT(*)`. Средний чек считаем по `order_total_amt`. Сумма продаж после скидок до налога — `order_gross_amt − order_discount_amt`. Итог заказа берём из заголовка и сверяем с `gross − discount + tax`. По правилам генератора TPC-H дробная часть цента отбрасывается после скидки и после начисления налога по каждой позиции.

| `order_status` | Условие в источнике |
|---|---|
| `complete` | Заказ `F` и у всех позиций `returnflag` равен `A` или `R` |
| `shipped` | Заказ `F`, получение всех позиций ещё не подтверждено |
| `in_progress` | Заказ `P` |
| `pending` | Заказ `O` |

`A` и `R` обозначают полученные позиции на контрольную дату симуляции TPC-H. Для группировки по времени используется дата оформления заказа.

## Загрузка

DAG `data_vault_to_data_mart` создаёт таблицы, обновляет измерение и два факта, проверяет ключи, временные интервалы, полноту и суммы. Задача `dq_results` сохраняет результаты проверок в одноимённой таблице. `load_state` хранит границу успешно обработанных данных Data Vault отдельно для каждого источника.

[DDL](../sql/models/data_mart/create_tables.sql) · [SQL загрузки](../sql/query/data_mart/tpch/) · [Проверки](../sql/dq_check/data_mart/tpch/)

## Метаданные для каталога

JSON между маркерами содержит таблицы, поля, происхождение данных и условия временных связей.

<!-- catalog-model:start -->

```json
{
  "schema_version": 1,
  "model": "data_mart",
  "namespace": "iceberg.data_mart",
  "storage": {"table_format": "iceberg", "format_version": 2, "file_format": "parquet"},
  "conventions": {"load_timezone": "Europe/Moscow", "timestamp_storage_timezone": "UTC", "key_constraints": "logical"},
  "objects": [
    {
      "id": "iceberg.data_mart.dim_customer",
      "kind": "dimension",
      "grain": "Одна версия клиента",
      "logical_primary_key": ["customer_hk", "valid_from_dttm"],
      "location": "s3://warehouse/data_mart/dim_customer/",
      "upstream": ["iceberg.data_vault.hub_customer", "iceberg.data_vault.sat_customer_profile_tpch", "iceberg.data_vault.sat_customer_pd_tpch", "iceberg.data_vault.sat_ref_nation_tpch", "iceberg.data_vault.sat_ref_region_tpch"],
      "columns": [
        {"name": "customer_hk", "type": "varchar", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "customer_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ клиента в системе-источнике"},
        {"name": "customer_full_name", "type": "varchar", "nullable": true, "description": "ФИО клиента", "tags": ["personal_data"]},
        {"name": "customer_address_txt", "type": "varchar", "nullable": true, "description": "Адрес клиента", "tags": ["personal_data"]},
        {"name": "customer_phone_num", "type": "varchar", "nullable": true, "description": "Телефон клиента", "tags": ["personal_data"]},
        {"name": "country_bk", "type": "varchar", "nullable": true, "description": "Бизнес-ключ страны в системе-источнике"},
        {"name": "country_name", "type": "varchar", "nullable": true, "description": "Наименование страны"},
        {"name": "region_bk", "type": "varchar", "nullable": true, "description": "Бизнес-ключ региона в системе-источнике"},
        {"name": "region_name", "type": "varchar", "nullable": true, "description": "Наименование региона"},
        {"name": "market_segment_cd", "type": "varchar", "nullable": true, "description": "Код рыночного сегмента клиента"},
        {"name": "customer_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для клиента"},
        {"name": "valid_from_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Начало интервала действия версии, включительно"},
        {"name": "valid_to_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Конец интервала действия версии, исключительно"}
      ]
    },
    {
      "id": "iceberg.data_mart.fct_customer_balance",
      "kind": "fact",
      "grain": "Первое наблюдение или изменение баланса клиента",
      "logical_primary_key": ["customer_hk", "account_balance_dttm"],
      "location": "s3://warehouse/data_mart/fct_customer_balance/",
      "upstream": ["iceberg.data_vault.sat_customer_balance_tpch"],
      "columns": [
        {"name": "customer_hk", "type": "varchar", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "account_balance_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Момент регистрации баланса в Data Vault"},
        {"name": "account_balance_amt", "type": "decimal(18, 2)", "nullable": false, "description": "Баланс счёта"}
      ]
    },
    {
      "id": "iceberg.data_mart.fct_order",
      "kind": "fact",
      "grain": "Один заказ",
      "logical_primary_key": ["order_hk"],
      "location": "s3://warehouse/data_mart/fct_order/",
      "upstream": ["iceberg.data_vault.hub_order", "iceberg.data_vault.sat_order_tpch", "iceberg.data_vault.link_order_customer", "iceberg.data_vault.link_order_line", "iceberg.data_vault.sat_order_line_tpch"],
      "columns": [
        {"name": "order_hk", "type": "varchar", "nullable": false, "description": "Хеш-ключ заказа в Data Vault"},
        {"name": "order_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ заказа в системе-источнике"},
        {"name": "customer_hk", "type": "varchar", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "order_dt", "type": "date", "nullable": false, "description": "Дата оформления заказа"},
        {"name": "order_status", "type": "varchar", "nullable": false, "description": "Состояние исполнения заказа в симуляции TPC-H"},
        {"name": "order_priority_cd", "type": "varchar", "nullable": true, "description": "Приоритет заказа"},
        {"name": "order_gross_amt", "type": "decimal(18, 2)", "nullable": false, "description": "Сумма позиций до скидок и налога"},
        {"name": "order_discount_amt", "type": "decimal(18, 2)", "nullable": false, "description": "Сумма скидок по позициям"},
        {"name": "order_tax_amt", "type": "decimal(18, 2)", "nullable": false, "description": "Сумма налогов после применения скидок"},
        {"name": "order_total_amt", "type": "decimal(18, 2)", "nullable": false, "description": "Полная сумма заказа по источнику"}
      ]
    },
    {
      "id": "iceberg.data_mart.dq_results",
      "kind": "quality_log",
      "grain": "Результат одного правила по объекту за попытку запуска DAG",
      "logical_primary_key": ["dq_run_id", "object_name", "rule_cd"],
      "location": "s3://warehouse/data_mart/control/dq_results/",
      "upstream": ["iceberg.data_mart.dim_customer", "iceberg.data_mart.fct_order", "iceberg.data_mart.fct_customer_balance"],
      "columns": [
        {"name": "dq_run_id", "type": "varchar", "nullable": false, "description": "Идентификатор запуска Airflow и номер попытки"},
        {"name": "object_name", "type": "varchar", "nullable": false, "description": "Имя проверяемой таблицы"},
        {"name": "rule_cd", "type": "varchar", "nullable": false, "description": "Код правила качества"},
        {"name": "status_cd", "type": "varchar", "nullable": false, "description": "Результат проверки PASS или FAIL"},
        {"name": "issue_cnt", "type": "bigint", "nullable": false, "description": "Число найденных нарушений"},
        {"name": "checked_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время выполнения проверки"}
      ]
    },
    {
      "id": "iceberg.data_mart.load_state",
      "kind": "load_control",
      "grain": "Последняя подтверждённая контрольная отметка",
      "logical_primary_key": ["mart_name"],
      "location": "s3://warehouse/data_mart/control/load_state/",
      "upstream": ["iceberg.data_vault.load_batches"],
      "columns": [
        {"name": "mart_name", "type": "varchar", "nullable": false, "description": "Код системы-источника в нижнем регистре"},
        {"name": "processed_through_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Последнее успешно обработанное время загрузки Data Vault"}
      ]
    }
  ],
  "relationships": [
    {"source_table": "iceberg.data_mart.fct_order", "source_columns": ["customer_hk"], "target_table": "iceberg.data_mart.dim_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one", "temporal": {"source_column": "order_dt", "source_timezone": "Europe/Moscow", "target_from": "valid_from_dttm", "target_to": "valid_to_dttm", "interval": "[)"}},
    {"source_table": "iceberg.data_mart.fct_customer_balance", "source_columns": ["customer_hk"], "target_table": "iceberg.data_mart.dim_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one", "temporal": {"source_column": "account_balance_dttm", "source_timezone": null, "target_from": "valid_from_dttm", "target_to": "valid_to_dttm", "interval": "[)"}}
  ]
}
```

<!-- catalog-model:end -->
