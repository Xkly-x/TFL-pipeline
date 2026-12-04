# Модель данных

Проект: хранилище открытых данных Transport for London (автор: Ал, логин `osmonov`).
Общее описание и запуск — в [README.md](../README.md).

## 1. Общие правила

- **Схемы PostgreSQL** (база `aiacademy`): `osmonov` — источник CDC, `osmonov_stg`, `osmonov_ods`,
  `osmonov_dds` (Core), `osmonov_datamart`. В ClickHouse база `osmonov`.
- **Имена таблиц:** `stg_*`, `ods_*`, `dds_*`, `dm_*`.
- **Время** хранится в UTC; сутки (`ds`) и часы в витринах считаются по UTC.
- **Граница загрузки** — наше время снимка `_snapshot_ts` (равно `data_interval_end` запуска),
  а не время из API: максимальный timestamp в ответе API растёт неровно.
- **Ключи.** В базе объявлены первичные ключи таблиц Core и источника CDC. Внешние ключи **логические**:
  в базе они не объявлены, целостность проверяют загрузки (`check_stg`) и тесты dbt (`relationships`).
- **Слои.** STG хранит данные как пришли; ODS приводит типы и убирает дубли; Core — модель
  со справочниками, фактом и историей; Datamart — агрегаты. ODS, Core и витрины строятся
  процедурами PostgreSQL (`osmonov_ods.sp_*`, `osmonov_dds.sp_*`, процедуры витрин).

## 2. ER-диаграммы

### Источник: TfL Unified API

![ER-диаграмма источника](er_source.png)

Сущности из ответов API; показаны поля, которые использует проект. `LineStatus` выделен: из него
строится CDC. Пунктир у связи прогноза с остановкой означает, что ссылка выполняется не всегда:
92 прогноза приходят с остановкой, которой нет в справочнике.

### Core: схема `osmonov_dds`

![ER-диаграмма Core](er_core.png)

PK — первичный ключ, объявлен в БД. FK — логическая ссылка на другую таблицу.

## 3. Источник CDC: `osmonov.line_status`

Текущий статус каждой линии. Опросчик пишет UPSERT только при изменении статуса.

| Колонка | Тип | Описание |
|---|---|---|
| `line_id` | text, PK | идентификатор линии |
| `line_name` | text | название линии |
| `mode_name` | text | вид транспорта |
| `status_severity` | integer | код серьёзности статуса (10 — Good Service) |
| `status_description` | text | текст статуса |
| `reason` | text | причина, если есть |
| `updated_at` | timestamptz | время изменения строки |

`replica identity full` и публикация `dbz_osmonov_line_status`: в событии Debezium есть и старая,
и новая строка.

## 4. STG: схема `osmonov_stg`

Данные как пришли: все поля из API хранятся текстом, плюс технические поля.

### `stg_line` — линии (`Line/Mode/{modes}`)

| Колонка | Тип | Описание |
|---|---|---|
| `line_id`, `line_name`, `mode_name` | text | идентификатор, название, вид транспорта |
| `payload` | text | ответ API как есть |
| `_ds` | date | дата загрузки |
| `_source` | text | источник |
| `_loaded_at` | timestamp | время записи |
| `is_active`, `is_deleted` | boolean | признаки актуальности записи |

### `stg_stop` — остановки (`Line/{id}/StopPoints`)

| Колонка | Тип | Описание |
|---|---|---|
| `naptan_id`, `common_name`, `stop_type` | text | идентификатор, название, тип остановки |
| `line_id` | text | линия, для которой получена остановка |
| `payload` | text | ответ API как есть |
| `_ds`, `_source`, `_loaded_at`, `is_active`, `is_deleted` | | технические поля, как у `stg_line` |

### `stg_arrival` — прогнозы прибытия (`Line/{ids}/Arrivals`)

| Колонка | Тип | Описание |
|---|---|---|
| `arrival_id`, `vehicle_id`, `naptan_id`, `station_name`, `line_id` | text | идентификаторы прогноза, транспорта, остановки, линии |
| `platform_name`, `direction`, `destination_name` | text | платформа, направление, конечная |
| `api_timestamp`, `expected_arrival`, `time_to_live` | text | времена из API |
| `time_to_station` | text | секунд до прибытия |
| `_snapshot_ts` | timestamp | время снимка (граница загрузки) |
| `_ds` | date | дата снимка |
| `_source`, `_loaded_at`, `is_active`, `is_deleted` | | технические поля |

### `stg_line_status` — события CDC

Таблицу заполняет коннектор `sink-osmonov` (Debezium JDBC Sink), по одной строке на каждое событие.

| Колонка | Тип | Описание |
|---|---|---|
| `__connect_topic`, `__connect_partition`, `__connect_offset` | text, integer, bigint | адрес сообщения в Kafka; вместе ключ строки, режим upsert |
| `line_id`, `line_name`, `mode_name` | text | линия |
| `status_severity`, `status_description`, `reason` | integer, text, text | статус |
| `updated_at` | timestamp | время изменения в источнике |
| `__op` | text | тип события: `r` (снимок), `c`, `u` |
| `__source_ts_ms` | bigint | время события в источнике, мс |
| `_loaded_at` | timestamp | время записи в STG |

### `etl_load_log` — журнал загрузок

Одна строка на каждую попытку каждой задачи.

| Колонка | Тип | Описание |
|---|---|---|
| `id` | bigint | номер записи |
| `dag_id`, `task_id`, `source` | text | DAG, задача, источник или процедура |
| `ds` | date | логическая дата запуска |
| `started_at`, `finished_at` | timestamp | начало и конец попытки |
| `status` | text | успех или ошибка |
| `rows_loaded` | bigint | число строк |
| `error_text` | text | текст ошибки |

## 5. ODS: схема `osmonov_ods`

Типы приведены, ключи заданы, дублей нет.

| Таблица | Одна строка = | Колонки |
|---|---|---|
| `ods_line` | линия | `line_id`, `line_name`, `mode_name`, `loaded_at` |
| `ods_stop` | остановка | `naptan_id`, `common_name`, `stop_type`, `loaded_at` |
| `ods_line_stop` | пара «линия — остановка» | `line_id`, `naptan_id`, `loaded_at` |
| `ods_arrival` | прогноз в снимке | `arrival_id`, `snapshot_ts`, `vehicle_id`, `naptan_id`, `station_name`, `line_id`, `platform_name`, `direction`, `destination_name`, `api_timestamp` (timestamptz), `time_to_station` (integer, сек), `expected_arrival` (timestamptz), `time_to_live` (timestamptz), `ds`, `loaded_at` |
| `ods_line_status` | линия (текущее состояние, представление поверх `stg_line_status`) | `line_id`, `line_name`, `mode_name`, `status_severity`, `status_description`, `reason`, `changed_at` |

`ods_line_status` показывает последнее событие по каждой линии; `changed_at` — время изменения строки
в источнике (`updated_at`).

## 6. Core: схема `osmonov_dds`

| Таблица | Одна строка = | Ключ | Тип |
|---|---|---|---|
| `dds_line` | линия | `line_id` | SCD1 |
| `dds_stop` | остановка, в том числе inferred | `naptan_id` | SCD1 |
| `dds_line_stop` | пара «линия — остановка» | `line_id` + `naptan_id` | связь |
| `dds_arrival` | один прогноз прибытия в одном снимке | `snapshot_ts` + `arrival_id` | факт, дельта по снимку |
| `dds_line_status` | версия статуса линии в `[valid_from, valid_to)` | `line_id` + `valid_from` | SCD2 |

### `dds_line` (SCD1)

`line_id` (PK), `line_name`, `mode_name`, `updated_at`.

### `dds_stop` (SCD1)

`naptan_id` (PK), `common_name`, `stop_type`, `updated_at`, `is_inferred` (boolean).

Прогнозы для остановок вне справочника получают запись с `is_inferred = true`
(92 прогноза, станции Elizabeth line): 472 записи против 470 в справочнике.

### `dds_line_stop`

`line_id` (PK, FK), `naptan_id` (PK, FK).

### `dds_arrival` (факт)

| Колонка | Тип | Описание |
|---|---|---|
| `snapshot_ts` | timestamp, PK | время нашего снимка |
| `arrival_id` | text, PK | идентификатор прогноза из API |
| `vehicle_id` | text | транспортное средство |
| `line_id`, `naptan_id` | text, FK | линия и остановка |
| `platform_name`, `direction`, `destination_name` | text | платформа, направление, конечная |
| `expected_arrival` | timestamptz | ожидаемое прибытие |
| `time_to_station_sec` | integer | ожидание в секундах |
| `time_to_station_min` | numeric | ожидание в минутах |
| `snapshot_hour` | timestamp | час снимка |
| `ds` | date | дата снимка |

### `dds_line_status` (SCD2)

| Колонка | Тип | Описание |
|---|---|---|
| `line_id` | text, PK, FK | линия |
| `valid_from` | timestamp, PK | начало версии |
| `valid_to` | timestamp | конец версии |
| `is_current` | boolean | признак текущей версии |
| `status_severity`, `status_description`, `reason` | integer, text, text | статус |

При смене статуса текущая версия закрывается (`valid_to`, `is_current = false`) и открывается новая.
Процедура `sp_load_dds_line_status` каждый раз пересобирает версии из всей истории событий в
`stg_line_status`, поэтому ни одна смена не теряется, а повторный запуск даёт тот же результат.
У каждой линии ровно одна текущая версия.

### `dds_line_status_v` — представление для дашборда

`dds_line_status` + `line_name`, `mode_name` из `dds_line`; `valid_to_calc` — конец версии, а для
текущей версии текущее время. Данных не хранит.

### SCD1 и SCD2

- **SCD1** (`dds_line`, `dds_stop`): изменённые атрибуты перезаписываются на месте, обновление идёт только
  при реальном изменении (`is distinct from`), история не хранится.
- **SCD2** (`dds_line_status`): история хранится версиями с границами `valid_from` и `valid_to`.

## 7. Datamart: схема `osmonov_datamart`

Обе витрины считаются только из Core. Процедура удаляет строки своего дня и вставляет их заново в одной
транзакции, поэтому повторный запуск даёт те же числа.

### `dm_line_daily` — день × линия (процедура `sp_load_line_daily`)

| Колонка | Тип | Описание |
|---|---|---|
| `ds` | date | день |
| `line_id`, `line_name`, `mode_name` | text | линия |
| `snapshots` | integer | число снимков за день |
| `arrivals` | integer | число прогнозов |
| `vehicles` | integer | число разных транспортных средств |
| `avg_wait_min` | numeric | среднее ожидание до прибытия по прогнозам, минут |
| `avg_headway_min` | numeric | средний интервал между поездами, минут |
| `loaded_at` | timestamp | время загрузки |

### `dm_mode_hour` — день × вид транспорта × час (процедура `sp_load_mode_hour`)

| Колонка | Тип | Описание |
|---|---|---|
| `ds` | date | день |
| `mode_name` | text | вид транспорта |
| `hour_of_day` | integer | час суток (UTC) |
| `snapshots`, `arrivals` | integer | число снимков, число прогнозов |
| `stops` | integer | число разных остановок |
| `avg_wait_min`, `avg_headway_min` | numeric | ожидание и интервал, минут |
| `loaded_at` | timestamp | время загрузки |

**Метрики.** `avg_wait_min` — среднее `time_to_station_min`. `avg_headway_min` — разница `expected_arrival`
соседних прогнозов (оконная функция `lag` внутри снимка, линии, остановки, платформы и направления).
Число прогнозов в Core за день равно сумме `arrivals` в каждой витрине (сверка в задаче `reconcile_marts`).

### Модели dbt

`dm_line_daily_dbt` и `dm_mode_hour_dbt` — те же метрики, построенные dbt на таблицах Core
(`source()`, `ref()`, промежуточная модель `int_arrival_headway`). Суффикс `_dbt` не даёт затереть
витрины DAG; тесты `assert_dm_*_consistent` сверяют их с витринами DAG.

## 8. ClickHouse: база `osmonov`

Копия `dm_line_daily`, `MergeTree`, партиции по месяцу, сортировка `(ds, line_id)`.

| Колонка | Тип |
|---|---|
| `ds` | Date |
| `line_id`, `line_name`, `mode_name` | String |
| `snapshots`, `arrivals`, `vehicles` | UInt32 |
| `avg_wait_min`, `avg_headway_min` | Nullable(Decimal(8, 2)) |
| `etl_loaded_at` | DateTime64(6, 'UTC') |
| `etl_run_id` | String |

Публикация: витрина загружается во временную таблицу `dm_line_daily__tmp`, число строк и сумма
сверяются, затем таблицы меняются местами (`EXCHANGE TABLES`). Пока новая таблица не сверена, рабочая не
меняется, а дублей при повторе нет.

## 9. Соответствие источника и Core

| Источник | Путь по слоям | Что меняется |
|---|---|---|
| `Line/Mode/{modes}` | `stg_line` → `ods_line` → `dds_line` | типы и ключи; в Core SCD1 |
| `Line/{id}/StopPoints` | `stg_stop` → `ods_stop`, `ods_line_stop` → `dds_stop`, `dds_line_stop` | остановки отдельно от связи «линия — остановка»; недостающие остановки — inferred |
| `Line/{ids}/Arrivals` | `stg_arrival` → `ods_arrival` → `dds_arrival` | типы, ключ «снимок + прогноз», ожидание в минутах, час снимка |
| `Line/{id}/Status` | `osmonov.line_status` → Kafka → `stg_line_status` → `ods_line_status` → `dds_line_status` | текущий статус в ODS, история смен в Core (SCD2) |
