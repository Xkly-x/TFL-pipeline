# TfL: хранилище открытых данных Transport for London

Финальный проект по инженерии данных. Автор: Ал (логин `osmonov`).

Прогнозы прибытия и справочники из TfL Unified API каждые 30 минут проходят слои
**STG → ODS → Core (DDS) → Datamart** в PostgreSQL. Одна витрина копируется в ClickHouse.
Смены статуса линий ловит CDC (PostgreSQL → Debezium → Kafka → JDBC Sink) с опросом раз в 30 секунд.
Результат смотрят на дашборде в Superset.

Модель данных, ER-диаграммы и описание таблиц: [docs/data_model.md](docs/data_model.md).

## Источник

TfL Unified API (`api.tfl.gov.uk`, ключ не нужен). Четыре типа запросов:

| Запрос | Что даёт | Объём |
|---|---|---|
| `Line/Mode/{modes}` | линии: tube, dlr, overground, elizabeth-line | 19 линий |
| `Line/{id}/StopPoints` | остановки каждой линии | 470 остановок, 590 пар «линия — остановка» |
| `Line/{ids}/Arrivals` | прогнозы прибытия по сети | 8–8,5 тыс. строк на снимок |
| `Line/{id}/Status` | текущий статус линии, источник для CDC | 19 линий |

API отдаёт только текущее состояние, истории нет, поэтому историю копим сами.
Время везде в UTC.

## Стек

Apache Airflow 2.10 · PostgreSQL 16 · Debezium + Kafka + Debezium JDBC Sink · ClickHouse ·
dbt-postgres · Superset · Python (requests, kafka-python).

## Два контура

```
Пакетный (каждые 30 минут):
  TfL API -> stg_* -> ods_* -> dds_* -> dm_* -> копия dm_line_daily в ClickHouse
                                          \-> dbt (модели на данных Core, тесты)

CDC (секунды):
  опрос статуса каждые 30 с -> osmonov.line_status -> Debezium -> Kafka
  -> JDBC Sink -> stg_line_status -> ods_line_status -> dds_line_status (SCD2)
```

## DAG-и

Каждый слой — отдельный DAG, их по очереди запускает оркестратор. В Airflow DAG-и
отображаются с префиксом `osmonov.`. В файле DAG только граф, логика лежит в пакете `osmonov_etl`.

| DAG | Когда запускается | Задачи |
|---|---|---|
| `final_osmonov_pipeline` | каждые 30 минут (`*/30 * * * *`) | `create_objects` → `run_stg` → `run_ods` → `run_dds` → `run_datamart` → `run_dbt` |
| `final_osmonov_stg` | оркестратором | `load_stg_line` → `load_stg_stop`, `load_stg_arrival`: API → STG |
| `final_osmonov_ods` | оркестратором | `load_ods_line`, `load_ods_stop`, `load_ods_arrival`: процедуры ODS |
| `final_osmonov_dds` | оркестратором | `load_dds_reference` → `load_dds_arrival` → `check_stg`; `load_line_status` (SCD2 статусов) |
| `final_osmonov_datamart` | оркестратором | `load_dm_line_daily`, `load_dm_mode_hour` → `reconcile_marts` → `publish_clickhouse` → `reconcile_clickhouse` |
| `final_osmonov_dbt` | оркестратором | `dbt build -s source:core+` |
| `final_osmonov_line_status_poll` | каждые 10 минут | цикл около 9 минут, опрос статуса линий каждые 30 с |
| `final_osmonov_cdc_connector` | вручную (один раз и при смене конфигурации) | `register_connector`, `check_connector`, `register_sink`, `check_sink`, `peek_topic`, `check_stg_rows` |

Все слои получают одно время снимка (`data_interval_end`), поэтому STG, ODS, Core и витрины
описывают один и тот же момент. Каждый запуск трогает только строки своего снимка
(`_snapshot_ts`): загрузка идёт в дельту, прошлые снимки не перезаливаются.

## Структура проекта

```
osmonov/
├── README.md
├── docs/
│   ├── data_model.md           модель данных, описание таблиц
│   ├── er_source.png           ER-диаграмма источника
│   └── er_core.png             ER-диаграмма Core
├── dag/                        DAG-и (только граф)
├── osmonov_etl/                логика: common, stg, ods, dds, marts, clickhouse, checks,
│                               cdc, status_poll, dbt_run
├── sql/                        SQL по слоям: schemas, stg, ods, dds, dm, ch, cdc_source
├── cdc/                        конфигурации коннекторов Debezium (без секретов)
└── dbt/                        проект dbt: models, tests, profiles.yml
```

## Как поднять проект

Требования: стенд с Airflow 2.10, PostgreSQL, Kafka Connect с Debezium, ClickHouse.
Хосты стенда: Kafka Connect `http://kafka-connect:8083`, брокер `kafka:19092`
(указаны в `osmonov_etl/cdc.py`).

1. Положить папку проекта в каталог DAG-ов Airflow (на стенде `dags/osmonov/project/osmonov/`).
2. Создать в Airflow два Connection (Admin → Connections). Логин и пароль хранятся только там:
   - `aiacademy_pg_osmonov` — PostgreSQL (хост `postgres`, порт 5432, база `aiacademy`);
   - `aiacademy_ch_osmonov` — ClickHouse.
3. Включить (unpause) все DAG `final_osmonov_*`. Слои запускает оркестратор, и
   выключенный DAG не выполнит задачи.
4. Запустить `final_osmonov_pipeline`. Первая задача `create_objects` создаёт схемы, таблицы и
   процедуры слоёв из файлов `sql/` (`schemas`, `stg`, `ods`, `dds`, `dm`). Таблица ClickHouse
   создаётся при первой публикации витрины из `sql/ch_osmonov.sql`; база `osmonov` в ClickHouse
   должна быть создана заранее с движком Atomic (нужен для `EXCHANGE TABLES`).
   Дальше оркестратор сам запускается каждые 30 минут.
5. Запустить `final_osmonov_line_status_poll`. При запуске он применяет `sql/cdc_source_osmonov.sql`:
   создаёт таблицу `osmonov.line_status`, включает `replica identity full` и создаёт публикацию
   `dbz_osmonov_line_status`, затем начинает писать статусы.
6. Один раз запустить `final_osmonov_cdc_connector`: коннекторы регистрируются из `cdc/*.json`,
   а подключение к базе берётся из Connection. Публикация должна уже существовать (автосоздание
   отключено), поэтому шаг 5 идёт раньше. Повторный запуск безопасен (конфигурация отправляется
   командой PUT).

### dbt

```bash
cd dbt
# логин и пароль передаются переменными окружения; их имена указаны в profiles.yml
dbt build -s source:core+
```

В Airflow то же самое делает DAG `final_osmonov_dbt`. Модели витрин имеют суффикс `_dbt`
(`dm_line_daily_dbt`, `dm_mode_hour_dbt`), чтобы не затирать витрины из DAG. Тесты
`assert_dm_*_consistent` сверяют их с витринами DAG. В Airflow dbt после успешной
сборки может вернуть код 1 из-за конфликта версий protobuf, поэтому `dbt_run.py` решает
об успехе по файлу `run_results.json`.

## Проверка работы

Витрины сходятся с Core (число прогнозов за день):

```sql
select (select count(*) from osmonov_dds.dds_arrival where ds = date '2026-11-14') as core,
       (select sum(arrivals) from osmonov_datamart.dm_line_daily where ds = date '2026-11-14') as mart_line,
       (select sum(arrivals) from osmonov_datamart.dm_mode_hour where ds = date '2026-11-14') as mart_mode;
```

SCD2: у каждой линии ровно одна текущая версия (запрос должен вернуть 0 строк):

```sql
select line_id from osmonov_dds.dds_line_status
group by line_id having count(*) filter (where is_current) <> 1;
```

Демо CDC: изменить строку источника и увидеть её в ODS:

```sql
update osmonov.line_status set updated_at = now() where line_id = 'victoria';
select changed_at from osmonov_ods.ods_line_status where line_name = 'Victoria';
```

Журнал загрузок: `select * from osmonov_stg.etl_load_log order by id desc;`

## Журнал, идемпотентность, надёжность

- **Журнал.** Каждая задача пишет в `osmonov_stg.etl_load_log` строку на каждую попытку:
  успех с числом строк или ошибку с текстом.
- **Идемпотентность.** Слой удаляет свои строки за этот запуск и вставляет их заново
  в одной транзакции, справочники обновляются по `is distinct from`. Повторный запуск даёт
  те же числа в ODS, Core и витринах; в журнале появляется новая попытка. В STG числа
  могут отличаться, потому что источник живой. В ClickHouse дублей нет: витрина
  грузится во временную таблицу и после сверки меняется местами с рабочей (`EXCHANGE TABLES`).
- **API.** Таймаут запроса 30 секунд, три повтора на уровне Airflow, пустой ответ считается ошибкой.
- **Проверки качества.** `check_stg` считает прогнозы без линии или остановки в Core;
  `reconcile_marts` и `reconcile_clickhouse` падают при расхождении; тесты dbt;
  `check_connector` и `check_sink` падают, если коннектор не вышел в RUNNING.
- **Секреты.** Пароли только в Airflow Connections и переменных окружения. В коде,
  `profiles.yml`, JSON коннекторов и этом файле значений паролей нет.

## CDC: как устроена цепочка

1. Опросчик (`final_osmonov_line_status_poll`) каждые 30 секунд запрашивает `Line/Mode/{modes}/Status`
   и пишет UPSERT в `osmonov.line_status`, только если статус линии изменился.
2. Таблица создана с `replica identity full` и публикацией `dbz_osmonov_line_status`:
   в событии есть и старая, и новая строка.
3. Коннектор `line_status-source-osmonov` читает WAL (плагин `pgoutput`) и пишет события в
   топик `osmonov.osmonov.line_status`: сначала снимок (`op: r`), затем изменения (`c`, `u`).
   Слот репликации `osmonov_line_status_slot` не удаляется при остановке коннектора
   (`slot.drop.on.stop = false`).
4. Коннектор `sink-osmonov` (Debezium JDBC Sink) пишет каждое событие в
   `osmonov_stg.stg_line_status`. Ключ строки — адрес сообщения в Kafka (топик, partition, offset),
   режим upsert: повторное сообщение перезапишет свою строку, а не создаст дубль.
5. `ods_line_status` показывает последнее событие по каждой линии, то есть текущее состояние.
6. `dds_line_status` (SCD2) пересобирается процедурой `sp_load_dds_line_status` из всей истории событий
   в STG; запускается задачей `load_line_status` в `final_osmonov_dds`.

## Результаты проверки

| Что проверено | Результат |
|---|---|
| Слои как отдельные DAG | цепочка STG → ODS → Core → Datamart → dbt проходит без ошибок, слои получают одно время снимка |
| Витрины сходятся с Core | 45 723 = 45 723 = 45 723 |
| Копия в ClickHouse | число строк, `sum(arrivals)` и уникальность ключа (`ds`, `line_id`) сверяются |
| CDC: задержка до ODS | изменение в источнике видно в ODS не позже чем через 9 секунд (требование: 30) |
| SCD2 по статусам | 552 версии, 19 текущих, по одной на линию (16 ноября) |
| dbt | `dbt build` проходит (PASS=30), тесты сверки с витринами DAG сходятся |
| Контрольный запуск | все шесть шагов оркестратора зелёные; шаги слоёв занимают 10–20 секунд каждый; укладывается в лимит 10 минут |

## Ограничения

- **Срезы.** Пакетный контур даёт срез сети раз в 30 минут; что было между срезами, в прогнозах не видно.
  Для статусов эту дыру закрывает CDC.
- **Живой API.** Повторная загрузка того же снимка может дать другие числа в STG.
- **Пауза опросчика.** Цикл идёт около 9 минут из 10, между запусками возможна пауза до минуты.
- **Пробел в истории статусов.** 14 ноября вечером слот репликации был потерян: коннектор работал с
  `slot.drop.on.stop = true` и при остановке удалил слот. События с 14 по 16 ноября в Kafka не попали.
  Состояние восстановлено обновлением строк источника, поэтому смены за этот период получили
  время восстановления, а не настоящее время смены.
- **Ожидание по видам транспорта.** По Elizabeth line и Overground API отдаёт прогнозы на час-два вперёд
  (среднее 56–57 минут, максимум 122–130), по метро только на полчаса (максимум 31), поэтому
  `avg_wait_min` между видами транспорта сравнивать нельзя; для сравнения служит `avg_headway_min`.

## Почему не использованы другие технологии

- **Spark.** Объём данных — единицы мегабайт на снимок (8–8,5 тыс. строк прогнозов, 380–410 тыс. в сутки).
  Такой объём PostgreSQL обрабатывает процедурами внутри базы без передачи данных через память Python;
  кластер Spark добавил бы инфраструктуру без выигрыша.
- **Greenplum.** MPP-база нужна для сотен гигабайт и терабайт. Здесь хватает одного узла PostgreSQL,
  а для быстрых агрегатов есть ClickHouse.
- **Отдельный consumer на Python.** Не нужен: Debezium JDBC Sink сам пишет события из Kafka в STG
  и в режиме upsert не создаёт дублей.

Spark и Greenplum имеет смысл подключать, если объём вырастет до сотен гигабайт в сутки.
