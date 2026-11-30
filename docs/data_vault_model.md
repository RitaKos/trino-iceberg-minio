# Модель данных Data Vault 2.0

Модель описывает заказы, клиентов, товары, поставщиков и географию TPC-H. Данные поступают из восьми таблиц `tpch.tiny` через staging. Модель содержит 19 таблиц данных и 2 служебные таблицы в схеме `iceberg.data_vault`.

## Объекты и гранулярность

| Группа | Что хранит одна строка |
|---|---|
| Хабы `hub_*` | Один бизнес-ключ клиента, заказа, товара или поставщика в системе-источнике |
| Линки `link_*` | Одну связь заказа с клиентом, товара с поставщиком или позиции заказа с заказом, товаром и поставщиком |
| Сателлиты `sat_*` | Одну зафиксированную версию атрибутов хаба, линка или справочного ключа |
| Справочные ключи `ref_*` | Один код страны или региона в системе-источнике |
| `load_batches`, `dq_results` | Результат обработки батча и результаты его проверок качества |

В позиции заказа `order_line_num` обозначает номер строки внутри заказа. Наличие пары «товар — поставщик» проверяется по `link_part_supplier`. Для клиента и поставщика код страны сопоставляется со справочником TPC-H.

Профиль клиента, персональные данные и баланс версионируются в отдельных сателлитах.

## Логическая ER-диаграмма

Схема показывает ключи и связи 19 таблиц модели. PK и FK логические. Связи `[TPCH]` дополнительно фильтруют справочник по `source_system_cd` со значением `TPCH`. Служебные таблицы `load_batches` и `dq_results` описаны в каталоге ниже.

```mermaid
erDiagram
    direction LR
    hub_order ||..o{ link_order_customer : "order_hk"
    hub_customer ||..o{ link_order_customer : "customer_hk"
    hub_order ||..o{ link_order_line : "order_hk"
    hub_part ||..o{ link_order_line : "part_hk"
    hub_supplier ||..o{ link_order_line : "supplier_hk"
    link_part_supplier ||..o{ link_order_line : "part_hk, supplier_hk"
    hub_part ||..o{ link_part_supplier : "part_hk"
    hub_supplier ||..o{ link_part_supplier : "supplier_hk"
    hub_customer ||--o{ sat_customer_profile_tpch : "customer_hk"
    hub_customer ||--o{ sat_customer_pd_tpch : "customer_hk"
    hub_customer ||--o{ sat_customer_balance_tpch : "customer_hk"
    hub_order ||--o{ sat_order_tpch : "order_hk"
    hub_part ||--o{ sat_part_tpch : "part_hk"
    hub_supplier ||--o{ sat_supplier_tpch : "supplier_hk"
    link_order_line ||--o{ sat_order_line_tpch : "order_line_hk"
    link_part_supplier ||--o{ sat_part_supplier_tpch : "part_supplier_hk"
    ref_nation ||--o{ sat_ref_nation_tpch : "source_system_cd, country_bk"
    ref_region ||--o{ sat_ref_region_tpch : "source_system_cd, region_bk"
    ref_nation ||..o{ sat_customer_profile_tpch : "country_bk [TPCH]"
    ref_nation ||..o{ sat_supplier_tpch : "country_bk [TPCH]"
    ref_region ||..o{ sat_ref_nation_tpch : "source_system_cd, region_bk"
    hub_customer {
        varbinary customer_hk PK
    }
    hub_order {
        varbinary order_hk PK
    }
    hub_part {
        varbinary part_hk PK
    }
    hub_supplier {
        varbinary supplier_hk PK
    }
    link_order_customer {
        varbinary order_customer_hk PK
        varbinary order_hk FK
        varbinary customer_hk FK
    }
    link_order_line {
        varbinary order_line_hk PK
        varbinary order_hk FK
        varbinary part_hk FK
        varbinary supplier_hk FK
    }
    link_part_supplier {
        varbinary part_supplier_hk PK
        varbinary part_hk FK
        varbinary supplier_hk FK
    }
    sat_customer_profile_tpch {
        varbinary customer_hk PK, FK
        timestamp load_dttm PK
        varchar country_bk FK
    }
    sat_customer_pd_tpch {
        varbinary customer_hk PK, FK
        timestamp load_dttm PK
    }
    sat_customer_balance_tpch {
        varbinary customer_hk PK, FK
        timestamp load_dttm PK
    }
    sat_order_tpch {
        varbinary order_hk PK, FK
        timestamp load_dttm PK
    }
    sat_order_line_tpch {
        varbinary order_line_hk PK, FK
        timestamp load_dttm PK
    }
    sat_part_tpch {
        varbinary part_hk PK, FK
        timestamp load_dttm PK
    }
    sat_supplier_tpch {
        varbinary supplier_hk PK, FK
        timestamp load_dttm PK
        varchar country_bk FK
    }
    sat_part_supplier_tpch {
        varbinary part_supplier_hk PK, FK
        timestamp load_dttm PK
    }
    ref_nation {
        varchar source_system_cd PK
        varchar country_bk PK
    }
    ref_region {
        varchar source_system_cd PK
        varchar region_bk PK
    }
    sat_ref_nation_tpch {
        varchar source_system_cd PK, FK
        varchar country_bk PK, FK
        timestamp load_dttm PK
        varchar region_bk FK
    }
    sat_ref_region_tpch {
        varchar source_system_cd PK, FK
        varchar region_bk PK, FK
        timestamp load_dttm PK
    }
```

## Ключи, история и хранение

- **Хаб.** В текущем маппинге SHA-256 версии 2 вычисляется из типа сущности, кода системы и бизнес-ключа. Например, для строки с кодом клиента `42` входом служит JSON-массив `["CUSTOMER","TPCH","42"]`.
- **Линк.** В хеш входят тип связи, код системы и бизнес-ключи участников в порядке, заданном SQL-маппингом. Для позиции заказа к ним добавляется номер строки. Ссылки на хабы используют формулу соответствующего хаба.
- **Сателлит.** Логический ключ включает ключ родителя и `load_dttm`. Новую версию вставляют при изменении `hash_diff`. Поле `batch_id` указывает на исходный снимок, а `record_source_cd` — на исходную таблицу.
- **Хранение.** Таблицы Iceberg v2 расположены в `s3://warehouse/data_vault/`, файлы имеют формат Parquet. Бизнес-даты TPC-H имеют тип `DATE`. Для технических меток используется московское время (`Europe/Moscow`, UTC+03:00). Iceberg хранит момент события в UTC, а в отчётах его отображают в московском времени. Уникальность ключей и целостность ссылок проверяются при загрузке.

[DDL модели](../sql/models/data_vault/create_tables.sql) · [SQL загрузки TPC-H](../sql/query/data_vault/tpch/) · [Проверки Data Vault](../sql/dq_check/data_vault/tpch/)

## Метаданные для каталога

JSON между маркерами `catalog-model:start` и `catalog-model:end` описывает таблицы, поля, логические ключи, связи и происхождение данных. Для импорта каталог может использовать адаптер к этой схеме. Идентификаторы таблиц полностью квалифицированы. В `relationships` списки полей источника и цели сопоставляются по позиции, а `target_constants` задаёт фиксированную часть условия. Поля с ФИО, адресом и телефоном клиента маркированы `personal_data`; значения в TPC-H синтетические.

<!-- catalog-model:start -->

```json
{
  "schema_version": 1,
  "model": "data_vault_2_0",
  "namespace": "iceberg.data_vault",
  "storage": {"table_format": "iceberg", "format_version": 2, "file_format": "parquet"},
  "source_systems": [{"code": "TPCH", "namespace": "tpch.tiny", "synthetic": true}],
  "conventions": {"key_version": 2, "hk_algorithm": "SHA-256", "hk_input_encoding": "UTF-8 JSON array", "key_constraints": "logical", "load_timezone": "Europe/Moscow", "timestamp_storage_timezone": "UTC"},
  "objects": [
    {
      "id": "iceberg.data_vault.hub_customer",
      "kind": "hub",
      "grain": "Один клиент по коду системы и бизнес-ключу",
      "logical_primary_key": ["customer_hk"],
      "alternate_keys": [["source_system_cd", "customer_bk"]],
      "location": "s3://warehouse/data_vault/hub_customer/",
      "upstream": ["iceberg.staging.tpch_customer"],
      "record_source": "tpch.tiny.customer",
      "columns": [
        {"name": "customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "customer_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ клиента в системе-источнике"},
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.hub_order",
      "kind": "hub",
      "grain": "Один заказ по коду системы и бизнес-ключу",
      "logical_primary_key": ["order_hk"],
      "alternate_keys": [["source_system_cd", "order_bk"]],
      "location": "s3://warehouse/data_vault/hub_order/",
      "upstream": ["iceberg.staging.tpch_orders"],
      "record_source": "tpch.tiny.orders",
      "columns": [
        {"name": "order_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ заказа в Data Vault"},
        {"name": "order_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ заказа в системе-источнике"},
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.hub_part",
      "kind": "hub",
      "grain": "Один товар по коду системы и бизнес-ключу",
      "logical_primary_key": ["part_hk"],
      "alternate_keys": [["source_system_cd", "part_bk"]],
      "location": "s3://warehouse/data_vault/hub_part/",
      "upstream": ["iceberg.staging.tpch_part"],
      "record_source": "tpch.tiny.part",
      "columns": [
        {"name": "part_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ товара в Data Vault"},
        {"name": "part_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ товара в системе-источнике"},
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.hub_supplier",
      "kind": "hub",
      "grain": "Один поставщик по коду системы и бизнес-ключу",
      "logical_primary_key": ["supplier_hk"],
      "alternate_keys": [["source_system_cd", "supplier_bk"]],
      "location": "s3://warehouse/data_vault/hub_supplier/",
      "upstream": ["iceberg.staging.tpch_supplier"],
      "record_source": "tpch.tiny.supplier",
      "columns": [
        {"name": "supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ поставщика в Data Vault"},
        {"name": "supplier_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ поставщика в системе-источнике"},
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.link_order_customer",
      "kind": "link",
      "grain": "Одна связь между заказом и клиентом",
      "logical_primary_key": ["order_customer_hk"],
      "alternate_keys": [["order_hk", "customer_hk"]],
      "location": "s3://warehouse/data_vault/link_order_customer/",
      "upstream": ["iceberg.staging.tpch_orders"],
      "record_source": "tpch.tiny.orders",
      "columns": [
        {"name": "order_customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ связи заказа и клиента в Data Vault"},
        {"name": "order_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ заказа в Data Vault"},
        {"name": "customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.link_order_line",
      "kind": "link",
      "grain": "Одна связь заказа, товара и поставщика с номером позиции",
      "logical_primary_key": ["order_line_hk"],
      "alternate_keys": [["order_hk", "part_hk", "supplier_hk", "order_line_num"]],
      "location": "s3://warehouse/data_vault/link_order_line/",
      "upstream": ["iceberg.staging.tpch_lineitem"],
      "record_source": "tpch.tiny.lineitem",
      "columns": [
        {"name": "order_line_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ позиции заказа в Data Vault"},
        {"name": "order_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ заказа в Data Vault"},
        {"name": "part_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ товара в Data Vault"},
        {"name": "supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ поставщика в Data Vault"},
        {"name": "order_line_num", "type": "integer", "nullable": false, "description": "Номер позиции внутри заказа"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.link_part_supplier",
      "kind": "link",
      "grain": "Одна пара «товар — поставщик»",
      "logical_primary_key": ["part_supplier_hk"],
      "alternate_keys": [["part_hk", "supplier_hk"]],
      "location": "s3://warehouse/data_vault/link_part_supplier/",
      "upstream": ["iceberg.staging.tpch_partsupp"],
      "record_source": "tpch.tiny.partsupp",
      "columns": [
        {"name": "part_supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ связи товара и поставщика в Data Vault"},
        {"name": "part_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ товара в Data Vault"},
        {"name": "supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ поставщика в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_customer_profile_tpch",
      "kind": "satellite",
      "grain": "Одна версия страны, сегмента и комментария клиента",
      "logical_primary_key": ["customer_hk", "load_dttm"],
      "alternate_keys": [["customer_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_customer_profile_tpch/",
      "upstream": ["iceberg.staging.tpch_customer"],
      "record_source": "tpch.tiny.customer",
      "columns": [
        {"name": "customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "country_bk", "type": "varchar", "nullable": true, "description": "Бизнес-ключ страны в системе-источнике"},
        {"name": "market_segment_cd", "type": "varchar", "nullable": true, "description": "Код рыночного сегмента клиента"},
        {"name": "customer_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для клиента"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_customer_pd_tpch",
      "kind": "satellite",
      "grain": "Одна версия ФИО, адреса и телефона клиента",
      "logical_primary_key": ["customer_hk", "load_dttm"],
      "alternate_keys": [["customer_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_customer_pd_tpch/",
      "upstream": ["iceberg.staging.tpch_customer"],
      "record_source": "tpch.tiny.customer",
      "columns": [
        {"name": "customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "customer_full_name", "type": "varchar", "nullable": true, "description": "ФИО клиента", "tags": ["personal_data"]},
        {"name": "customer_address_txt", "type": "varchar", "nullable": true, "description": "Адрес клиента", "tags": ["personal_data"]},
        {"name": "customer_phone_num", "type": "varchar", "nullable": true, "description": "Телефон клиента", "tags": ["personal_data"]}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_customer_balance_tpch",
      "kind": "satellite",
      "grain": "Первое зарегистрированное значение или изменение баланса клиента",
      "logical_primary_key": ["customer_hk", "load_dttm"],
      "alternate_keys": [["customer_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_customer_balance_tpch/",
      "upstream": ["iceberg.staging.tpch_customer"],
      "record_source": "tpch.tiny.customer",
      "columns": [
        {"name": "customer_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ клиента в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "account_balance_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Баланс счёта"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_order_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов заказа",
      "logical_primary_key": ["order_hk", "load_dttm"],
      "alternate_keys": [["order_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_order_tpch/",
      "upstream": ["iceberg.staging.tpch_orders"],
      "record_source": "tpch.tiny.orders",
      "columns": [
        {"name": "order_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ заказа в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "order_dt", "type": "date", "nullable": true, "description": "Дата оформления заказа"},
        {"name": "order_status_cd", "type": "varchar", "nullable": true, "description": "Код статуса заказа"},
        {"name": "order_total_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Полная сумма заказа по источнику"},
        {"name": "order_priority_cd", "type": "varchar", "nullable": true, "description": "Приоритет заказа"},
        {"name": "clerk_id", "type": "varchar", "nullable": true, "description": "Идентификатор оператора заказа"},
        {"name": "ship_priority_num", "type": "integer", "nullable": true, "description": "Приоритет отгрузки"},
        {"name": "order_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для заказа"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_order_line_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов позиции заказа",
      "logical_primary_key": ["order_line_hk", "load_dttm"],
      "alternate_keys": [["order_line_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_order_line_tpch/",
      "upstream": ["iceberg.staging.tpch_lineitem"],
      "record_source": "tpch.tiny.lineitem",
      "columns": [
        {"name": "order_line_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ позиции заказа в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "order_line_qty", "type": "double", "nullable": true, "description": "Количество товара в позиции"},
        {"name": "line_gross_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Сумма позиции до скидки и налога"},
        {"name": "discount_rate", "type": "decimal(5, 4)", "nullable": true, "description": "Скидка в долях единицы"},
        {"name": "tax_rate", "type": "decimal(5, 4)", "nullable": true, "description": "Налоговая ставка в долях единицы"},
        {"name": "return_status_cd", "type": "varchar", "nullable": true, "description": "Код возврата позиции"},
        {"name": "line_status_cd", "type": "varchar", "nullable": true, "description": "Код статуса позиции"},
        {"name": "ship_dt", "type": "date", "nullable": true, "description": "Дата отгрузки"},
        {"name": "commit_dt", "type": "date", "nullable": true, "description": "Дата обязательства по поставке"},
        {"name": "receipt_dt", "type": "date", "nullable": true, "description": "Дата получения"},
        {"name": "shipping_instruction_desc", "type": "varchar", "nullable": true, "description": "Инструкция по отгрузке"},
        {"name": "ship_mode_cd", "type": "varchar", "nullable": true, "description": "Способ перевозки"},
        {"name": "line_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для позиции заказа"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_part_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов товара",
      "logical_primary_key": ["part_hk", "load_dttm"],
      "alternate_keys": [["part_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_part_tpch/",
      "upstream": ["iceberg.staging.tpch_part"],
      "record_source": "tpch.tiny.part",
      "columns": [
        {"name": "part_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ товара в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "part_name", "type": "varchar", "nullable": true, "description": "Наименование товара"},
        {"name": "manufacturer_name", "type": "varchar", "nullable": true, "description": "Производитель товара"},
        {"name": "brand_name", "type": "varchar", "nullable": true, "description": "Марка товара"},
        {"name": "part_type_name", "type": "varchar", "nullable": true, "description": "Тип товара"},
        {"name": "part_size_value", "type": "integer", "nullable": true, "description": "Размер товара по классификации источника"},
        {"name": "container_cd", "type": "varchar", "nullable": true, "description": "Вид упаковки"},
        {"name": "retail_price_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Розничная цена товара"},
        {"name": "part_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для товара"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_supplier_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов поставщика",
      "logical_primary_key": ["supplier_hk", "load_dttm"],
      "alternate_keys": [["supplier_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_supplier_tpch/",
      "upstream": ["iceberg.staging.tpch_supplier"],
      "record_source": "tpch.tiny.supplier",
      "columns": [
        {"name": "supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ поставщика в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "supplier_name", "type": "varchar", "nullable": true, "description": "Наименование поставщика"},
        {"name": "supplier_address_txt", "type": "varchar", "nullable": true, "description": "Адрес поставщика"},
        {"name": "supplier_phone_num", "type": "varchar", "nullable": true, "description": "Телефон поставщика"},
        {"name": "country_bk", "type": "varchar", "nullable": true, "description": "Бизнес-ключ страны в системе-источнике"},
        {"name": "account_balance_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Баланс счёта"},
        {"name": "supplier_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для поставщика"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_part_supplier_tpch",
      "kind": "satellite",
      "grain": "Одна версия условий поставки товара",
      "logical_primary_key": ["part_supplier_hk", "load_dttm"],
      "alternate_keys": [["part_supplier_hk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_part_supplier_tpch/",
      "upstream": ["iceberg.staging.tpch_partsupp"],
      "record_source": "tpch.tiny.partsupp",
      "columns": [
        {"name": "part_supplier_hk", "type": "varbinary", "nullable": false, "description": "Хеш-ключ связи товара и поставщика в Data Vault"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "available_qty", "type": "integer", "nullable": true, "description": "Доступное количество товара у поставщика"},
        {"name": "unit_supply_cost_amt", "type": "decimal(18, 2)", "nullable": true, "description": "Закупочная стоимость единицы товара"},
        {"name": "part_supplier_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для условий поставки"}
      ]
    },
    {
      "id": "iceberg.data_vault.ref_nation",
      "kind": "reference_key",
      "grain": "Один код страны в системе-источнике",
      "logical_primary_key": ["source_system_cd", "country_bk"],
      "alternate_keys": [],
      "location": "s3://warehouse/data_vault/ref_nation/",
      "upstream": ["iceberg.staging.tpch_nation"],
      "record_source": "tpch.tiny.nation",
      "columns": [
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "country_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ страны в системе-источнике"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.ref_region",
      "kind": "reference_key",
      "grain": "Один код региона в системе-источнике",
      "logical_primary_key": ["source_system_cd", "region_bk"],
      "alternate_keys": [],
      "location": "s3://warehouse/data_vault/ref_region/",
      "upstream": ["iceberg.staging.tpch_region"],
      "record_source": "tpch.tiny.region",
      "columns": [
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "region_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ региона в системе-источнике"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_ref_nation_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов страны",
      "logical_primary_key": ["source_system_cd", "country_bk", "load_dttm"],
      "alternate_keys": [["source_system_cd", "country_bk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_ref_nation_tpch/",
      "upstream": ["iceberg.staging.tpch_nation"],
      "record_source": "tpch.tiny.nation",
      "columns": [
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "country_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ страны в системе-источнике"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "country_name", "type": "varchar", "nullable": true, "description": "Наименование страны"},
        {"name": "region_bk", "type": "varchar", "nullable": true, "description": "Бизнес-ключ региона в системе-источнике"},
        {"name": "country_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для страны"}
      ]
    },
    {
      "id": "iceberg.data_vault.sat_ref_region_tpch",
      "kind": "satellite",
      "grain": "Одна версия атрибутов региона",
      "logical_primary_key": ["source_system_cd", "region_bk", "load_dttm"],
      "alternate_keys": [["source_system_cd", "region_bk", "batch_id"]],
      "location": "s3://warehouse/data_vault/sat_ref_region_tpch/",
      "upstream": ["iceberg.staging.tpch_region"],
      "record_source": "tpch.tiny.region",
      "columns": [
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "region_bk", "type": "varchar", "nullable": false, "description": "Бизнес-ключ региона в системе-источнике"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "record_source_cd", "type": "varchar", "nullable": false, "description": "Квалифицированное имя исходной таблицы"},
        {"name": "hash_diff", "type": "varbinary", "nullable": false, "description": "SHA-256 для сравнения версий атрибутов родителя"},
        {"name": "region_name", "type": "varchar", "nullable": true, "description": "Наименование региона"},
        {"name": "region_comment_desc", "type": "varchar", "nullable": true, "description": "Комментарий источника для региона"}
      ]
    },
    {
      "id": "iceberg.data_vault.dq_results",
      "kind": "quality_log",
      "grain": "Результат одного правила для объекта в попытке проверки",
      "logical_primary_key": ["dq_run_id", "object_name", "rule_cd"],
      "alternate_keys": [],
      "location": "s3://warehouse/data_vault/dq_results/",
      "upstream": ["iceberg.data_vault.hub_customer", "iceberg.data_vault.hub_order", "iceberg.data_vault.hub_part", "iceberg.data_vault.hub_supplier", "iceberg.data_vault.link_order_customer", "iceberg.data_vault.link_order_line", "iceberg.data_vault.link_part_supplier", "iceberg.data_vault.ref_nation", "iceberg.data_vault.ref_region", "iceberg.data_vault.sat_customer_profile_tpch", "iceberg.data_vault.sat_customer_pd_tpch", "iceberg.data_vault.sat_customer_balance_tpch", "iceberg.data_vault.sat_order_tpch", "iceberg.data_vault.sat_part_tpch", "iceberg.data_vault.sat_supplier_tpch", "iceberg.data_vault.sat_order_line_tpch", "iceberg.data_vault.sat_part_supplier_tpch", "iceberg.data_vault.sat_ref_nation_tpch", "iceberg.data_vault.sat_ref_region_tpch"],
      "columns": [
        {"name": "dq_run_id", "type": "varchar", "nullable": false, "description": "Идентификатор попытки выполнения проверок"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "object_name", "type": "varchar", "nullable": false, "description": "Имя проверяемого объекта"},
        {"name": "rule_cd", "type": "varchar", "nullable": false, "description": "Код правила качества"},
        {"name": "status_cd", "type": "varchar", "nullable": false, "description": "Статус проверки качества"},
        {"name": "issue_cnt", "type": "bigint", "nullable": false, "description": "Количество нарушений правила"},
        {"name": "expected_value", "type": "varchar", "nullable": true, "description": "Ожидаемый результат проверки"},
        {"name": "actual_value", "type": "varchar", "nullable": true, "description": "Фактический результат проверки"},
        {"name": "checked_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время выполнения проверки"},
        {"name": "details_desc", "type": "varchar", "nullable": true, "description": "Подробности проверки"}
      ]
    },
    {
      "id": "iceberg.data_vault.load_batches",
      "kind": "batch_registry",
      "grain": "Один батч по коду системы и идентификатору",
      "logical_primary_key": ["source_system_cd", "batch_id"],
      "alternate_keys": [],
      "location": "s3://warehouse/data_vault/load_batches/",
      "upstream": ["iceberg.staging.load_batches"],
      "columns": [
        {"name": "source_system_cd", "type": "varchar", "nullable": false, "description": "Код системы, в которой определён бизнес-ключ"},
        {"name": "batch_id", "type": "varchar", "nullable": false, "description": "Идентификатор снимка staging"},
        {"name": "load_dttm", "type": "timestamp(6) with time zone", "nullable": false, "description": "Время регистрации записи или батча в Data Vault"},
        {"name": "status_cd", "type": "varchar", "nullable": false, "description": "Статус обработки батча"},
        {"name": "completed_dttm", "type": "timestamp(6) with time zone", "nullable": true, "description": "Время завершения обработки батча"}
      ]
    }
  ],
  "relationships": [
    {"source_table": "iceberg.data_vault.link_order_customer", "source_columns": ["order_hk"], "target_table": "iceberg.data_vault.hub_order", "target_columns": ["order_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_order_customer", "source_columns": ["customer_hk"], "target_table": "iceberg.data_vault.hub_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_order_line", "source_columns": ["order_hk"], "target_table": "iceberg.data_vault.hub_order", "target_columns": ["order_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_order_line", "source_columns": ["part_hk"], "target_table": "iceberg.data_vault.hub_part", "target_columns": ["part_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_order_line", "source_columns": ["supplier_hk"], "target_table": "iceberg.data_vault.hub_supplier", "target_columns": ["supplier_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_order_line", "source_columns": ["part_hk", "supplier_hk"], "target_table": "iceberg.data_vault.link_part_supplier", "target_columns": ["part_hk", "supplier_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_part_supplier", "source_columns": ["part_hk"], "target_table": "iceberg.data_vault.hub_part", "target_columns": ["part_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.link_part_supplier", "source_columns": ["supplier_hk"], "target_table": "iceberg.data_vault.hub_supplier", "target_columns": ["supplier_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_customer_profile_tpch", "source_columns": ["customer_hk"], "target_table": "iceberg.data_vault.hub_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_customer_pd_tpch", "source_columns": ["customer_hk"], "target_table": "iceberg.data_vault.hub_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_customer_balance_tpch", "source_columns": ["customer_hk"], "target_table": "iceberg.data_vault.hub_customer", "target_columns": ["customer_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_order_tpch", "source_columns": ["order_hk"], "target_table": "iceberg.data_vault.hub_order", "target_columns": ["order_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_part_tpch", "source_columns": ["part_hk"], "target_table": "iceberg.data_vault.hub_part", "target_columns": ["part_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_supplier_tpch", "source_columns": ["supplier_hk"], "target_table": "iceberg.data_vault.hub_supplier", "target_columns": ["supplier_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_order_line_tpch", "source_columns": ["order_line_hk"], "target_table": "iceberg.data_vault.link_order_line", "target_columns": ["order_line_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_part_supplier_tpch", "source_columns": ["part_supplier_hk"], "target_table": "iceberg.data_vault.link_part_supplier", "target_columns": ["part_supplier_hk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_ref_nation_tpch", "source_columns": ["source_system_cd", "country_bk"], "target_table": "iceberg.data_vault.ref_nation", "target_columns": ["source_system_cd", "country_bk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_ref_region_tpch", "source_columns": ["source_system_cd", "region_bk"], "target_table": "iceberg.data_vault.ref_region", "target_columns": ["source_system_cd", "region_bk"], "cardinality": "many_to_one"},
    {"source_table": "iceberg.data_vault.sat_customer_profile_tpch", "source_columns": ["country_bk"], "target_table": "iceberg.data_vault.ref_nation", "target_columns": ["country_bk"], "cardinality": "many_to_one", "target_constants": {"source_system_cd": "TPCH"}},
    {"source_table": "iceberg.data_vault.sat_supplier_tpch", "source_columns": ["country_bk"], "target_table": "iceberg.data_vault.ref_nation", "target_columns": ["country_bk"], "cardinality": "many_to_one", "target_constants": {"source_system_cd": "TPCH"}},
    {"source_table": "iceberg.data_vault.sat_ref_nation_tpch", "source_columns": ["source_system_cd", "region_bk"], "target_table": "iceberg.data_vault.ref_region", "target_columns": ["source_system_cd", "region_bk"], "cardinality": "many_to_one"}
  ]
}
```

<!-- catalog-model:end -->
