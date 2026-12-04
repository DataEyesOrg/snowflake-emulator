# План реализации

Локальный эмулятор Snowflake: самостоятельный сервер на Python + DuckDB +
sqlglot, совместимый по протоколу с драйверами Snowflake.

## Состояние

Фазы 1, 2 и 3 сделаны (кроме прогона на реальном dbt-проекте и сверки корпуса
с настоящим аккаунтом), фаза 4 начата. Сделано и проверено автотестами на
`snowflake-connector-python` 5.2, 3.15 и 4.8 и на Snowflake CLI 3.34:

- [x] логин, сессия, логаут (продление токена и heartbeat проверены только сырым HTTP)
- [x] `SELECT`, `INSERT` / `UPDATE` / `DELETE`, `CREATE` / `DROP` для баз, схем, таблиц и view
- [x] `USE`, `ALTER SESSION`, параметры сессии из логина, транзакции, `CURRENT_*()`
- [x] результаты в формате JSON, базовые типы, коды ошибок Snowflake
- [x] строгий режим: неподдержанный оператор получает `000002 (0A000)`
- [x] результаты в Arrow: row-режим, `fetch_pandas_all`, `get_result_batches`
      (структура epoch/fraction и метаданные полей сверены с декодерами
      коннекторов и с fakesnow, Apache-2.0)
- [x] большие результаты чанками: JSON и Arrow, скачивание по URL
- [x] проверка на Snowflake CLI и коннекторах 3.x / 4.x в CI
      (`.github/workflows/ci.yml`)
- [x] Docker-образ: собирается и отвечает коннектору, проверяется в CI
- [x] бинды: числа, строки, даты, время, binary; `executemany` через
      describe-only и массивные бинды
- [x] строгий режим внутри запросов: неизвестные функции, табличные функции
      DuckDB и `INFORMATION_SCHEMA` отклоняются, имена таблиц чувствительны
      к регистру, у DuckDB нет доступа к файлам и сети

Фаза 2, сделано (dbt Core 1.11 + dbt-snowflake и dbt Fusion 2.0, оба в
автотестах; jaffle_shop — отдельным шагом в CI):

- [x] `SHOW` для баз, схем, объектов, таблиц и view; `DESCRIBE TABLE` / `VIEW`
- [x] `INFORMATION_SCHEMA`: `SCHEMATA`, `TABLES`, `VIEWS`, `COLUMNS`
- [x] `MERGE`, `INSERT OVERWRITE`
- [x] `ALTER TABLE` / `VIEW`: переименование, колонки, комментарии; `COMMENT ON`
- [x] transient- и временные таблицы; `GRANT` / `REVOKE` как no-op
- [x] DDL фиксирует открытую транзакцию, как в Snowflake
- [x] `dbt seed` / `run` / `test` / `snapshot` / `build` / `docs generate`
      зелёные на jaffle_shop и на тестовом проекте `tests/dbt_project`
- [x] multi-statement в протоколе (`MULTI_STATEMENT_COUNT`), результат и
      статус запроса по query ID
- [x] `SHOW COLUMNS` / `PARAMETERS` / `PRIMARY KEYS`; первичные ключи
      запоминаются и не навязываются
- [x] `ALTER TABLE ... SWAP WITH`, переименование в другую схему той же базы
- [x] `RESULT_SCAN` и `LAST_QUERY_ID` (в том числе `get_results_from_sfqid`
      на коннекторах 3.x / 4.x)
- [x] `SHOW UNIQUE KEYS` / `IMPORTED KEYS`; уникальные и внешние ключи
      запоминаются и не навязываются
- [ ] один реальный dbt-проект — вторая половина критерия готовности
- [ ] переименование в другую базу; `SHOW EXPORTED KEYS`,
      `DROP UNIQUE (...)` / `DROP FOREIGN KEY (...)`

Фаза 3, сделано (корпус `tests/conformance/`: `semi_structured.sql`,
`conversion.sql`, `dates.sql` и `functions.sql`, 269 запросов, проходит
целиком в форматах JSON и Arrow на коннекторах 5.2, 3.15 и 4.8):

- [x] хранение `VARIANT` / `OBJECT` / `ARRAY` как канонического JSON
      (`sfemu/variant.py`); JSON `null` отличается от SQL `NULL`
- [x] пути `v:a.b[0]`, `v['a']`, `GET`, `GET_PATH`; `PARSE_JSON`, `TO_VARIANT`,
      `TO_JSON`; `OBJECT_CONSTRUCT`, `OBJECT_*`, `ARRAY_*`, `ARRAY_AGG`,
      `OBJECT_AGG`; `TYPEOF`, `IS_*`, `AS_*`
- [x] `FLATTEN`: lateral и `TABLE(...)`, `PATH`, `OUTER`, `RECURSIVE`
- [x] неявное приведение `VARIANT` в сравнениях, арифметике и функциях; тип
      колонки прослеживается через таблицы, view, CTE и подзапросы
      (`sfemu/sql/semi.py`)
- [x] каркас conformance-тестов: `tests/conformance/*.sql` и раннер
      `tests/test_conformance.py`
- [x] `TRY_*` и `TO_*`: `TRY_CAST`, `TRY_TO_NUMBER`, `TRY_TO_DATE`,
      `TRY_TO_TIMESTAMP*`, `TO_TIMESTAMP` от текста, числа и строки цифр
- [x] даты: `DATEADD` / `DATEDIFF` / `DATE_TRUNC` и остальные функции, `DATE`
      остаётся `DATE`; форматы `TO_CHAR` / `TO_DATE`; `CONVERT_TIMEZONE`;
      текстовый вид timestamp как в Snowflake (`sfemu/sql/dates.py`,
      `sfemu/temporal.py`)
- [x] `TIMESTAMP_TZ` как тип: виден в каталоге и в результатах, момент
      верный, смещение берётся из часового пояса сессии
- [x] числовые форматы `TO_CHAR` / `TO_NUMBER` (`sfemu/numbers.py`), сверены
      с примерами из документации; параметры `*_OUTPUT_FORMAT`
- [x] чтение дат из текста как у `AUTO` в Snowflake (форматы из документации)
      и по параметрам `*_INPUT_FORMAT`; `WEEK_START` и `WEEK_OF_YEAR_POLICY`,
      сверены с примерами из документации
- [x] экспоненты (`EE` ... `EEEEEEE`) и `%` в числовых форматах
- [x] общий корпус функций (`functions.sql`): условные, числовые, битовые,
      строковые, регулярные выражения, агрегаты, окна, `PIVOT`, `QUALIFY`;
      по его итогам добавлены `BOOLAND` / `BOOLOR` / `BOOLXOR`, `HASH`,
      `GETBIT`, `WIDTH_BUCKET`, `HAVERSINE`, `RATIO_TO_REPORT`,
      `CONDITIONAL_TRUE_EVENT`, `SPLIT_TO_TABLE`, `MAP_*`, `FROM DUAL`,
      контекстные функции (`sfemu/sql/functions.py`)
- [x] колонка `NUMBER` там, где функция ждёт целое (`LEFT`, `SUBSTR`, `LPAD`,
      `REPEAT`, `BITAND`, `LAG`, `дата + n` и др.); арифметика целых литералов
      без переполнения; `MEDIAN` / `PERCENTILE_CONT` без округления до целого
- [x] `OBJECT_CONSTRUCT(*)`, `FLATTEN` с `MODE`; позиционные колонки `$1` и
      `COLUMN1` у `VALUES` (`sfemu/sql/positional.py`); `CREATE TABLE ... CLONE`
- [x] структурные типы принимаются и работают как `ARRAY` / `OBJECT`, функции
      `MAP_*` есть; типы элементов не проверяются (см. ниже)
- [x] `ARRAY` / `OBJECT` / `VARIANT` различаются в каталоге и в типах
      результата: тип колонки запоминается при объявлении и прослеживается
      через CTAS, view, `LIKE`, `CLONE`, `ALTER TABLE` (`Engine.column_kinds`)
- [ ] ожидаемые результаты корпуса записаны по документации Snowflake; их
      нужно снять с настоящего аккаунта (нужен доступ)

Сознательно оставлено за пределами фазы 3 (описано в README, «Known
differences»): исходное смещение `TIMESTAMP_TZ` и наносекунды (в DuckDB нет
таких типов, нужна смена представления колонок), проверка типов элементов у
структурных типов, `TWO_DIGIT_CENTURY_START`, `CONNECT BY`,
`MATCH_RECOGNIZE`, collation.

Найдено корпусом фазы 3 и сделано следом (`tests/test_variables.py`,
`tests/test_sequences.py`, примеры из документации Snowflake):

- [x] переменные сессии: `SET` (одна, несколько, из запроса, из бинда),
      `UNSET`, `$name`, `GETVARIABLE`, `SHOW VARIABLES`; `IDENTIFIER(...)` и
      `TABLE($name)` для имён таблиц и колонок (`sfemu/sql/variables.py`)
- [x] последовательности: `CREATE` / `ALTER` / `DROP SEQUENCE`,
      `SHOW SEQUENCES`, `seq.NEXTVAL` в запросах и как `DEFAULT`;
      `AUTOINCREMENT` / `IDENTITY(start, step)`. Счётчики держит эмулятор, а
      не DuckDB (`sfemu/sequences.py`)
- [x] `EXPLAIN` (`TABULAR` / `JSON` / `TEXT`): оператор компилируется и не
      выполняется, план — заглушка
- [ ] `SHOW FUNCTIONS`, `DESCRIBE SEQUENCE`, `TABLE(GETNEXTVAL(seq))`,
      `INFORMATION_SCHEMA.SEQUENCES`

Фаза 4, начата (`tests/test_stages.py`, `tests/test_copy.py`; проходит на
коннекторах 5.2, 3.15 и 4.8):

- [x] внутренние стейджи: именованные, пользовательский `@~`, табличный
      `@%t`; `CREATE` / `DROP` / `SHOW STAGES`. Файлы лежат в каталоге
      эмулятора (`sfemu/stages.py`)
- [x] `PUT` / `GET` / `LIST` / `REMOVE`. Драйверу сообщается, что стейдж —
      бакет GCS по адресу самого эмулятора, и файл принимает тот же
      HTTP-сервер (`/stages/...`). Коннекторам Python до 5.0, которые
      приписывают к адресу `https://`, выдаётся готовый URL на каждый файл
- [x] форматы файлов: `CREATE` / `DROP` / `SHOW FILE FORMATS` и inline; CSV,
      JSON, Parquet; сжатие gzip, bz2, zstd, brotli, deflate. Файлы читает
      Python, а не DuckDB, у которого доступа к файлам нет (`sfemu/files.py`)
- [x] `COPY INTO <table>`: `FILES`, `PATTERN`, `ON_ERROR`, `FORCE`, `PURGE`,
      `MATCH_BY_COLUMN_NAME`, трансформации, история загрузок по таблице
- [x] `SELECT ... FROM @stage` с `METADATA$`-колонками, `INFER_SCHEMA`,
      `write_pandas` (в том числе с автосозданием таблицы)
- [ ] выгрузка `COPY INTO @stage`
- [ ] внешние стейджи (S3 и др.): создаются, но не читаются
- [ ] `VALIDATION_MODE`, `DESCRIBE STAGE` / `FILE FORMAT`, `ALTER STAGE`,
      Avro / ORC / XML, каталог стейджа (directory table)
- [ ] проверка на других драйверах (JDBC, Go, ODBC) — вместе с фазой 5
- [ ] ожидания записаны по документации и по поведению коннекторов; с
      настоящим аккаунтом не сверены

Фаза 0 пропущена и остаётся открытой: спайк на fakesnow не сделан, корпус
conformance-тестов начат в фазе 3, но с настоящим аккаунтом ещё не сверен.

## Почему не на коде LocalStack

- Snowflake-эмулятор LocalStack закрыт: community-версии нет, образ
  `localstack/snowflake` проприетарный. Его код не используем и не изучаем.
- Ядро LocalStack в архиве с 23 марта 2026, а актуальный дистрибутив требует
  auth-токен. Расширение внутри их контейнера означало бы зависимость от
  платного продукта.
- У LocalStack берём подход: один контейнер, настоящие драйверы без правок
  кода, init-скрипты, сброс состояния, parity-тесты на снапшотах
  (их библиотека snapshot-тестирования открыта под Apache 2.0).

## Что уже есть в опенсорсе

| Проект | Стек | Состояние |
|---|---|---|
| [fakesnow](https://github.com/tekumara/fakesnow) | Python, DuckDB, sqlglot | Apache-2.0, есть HTTP-сервер; нет access control и процедур, semi-structured, стейджи и COPY INTO частично |
| [nnnkkk7/snowflake-emulator](https://github.com/nnnkkk7/snowflake-emulator) | Go, DuckDB | MIT, gosnowflake и REST API v2 |
| [Embucket](https://github.com/embucket/embucket) | Rust, DataFusion | Движок под AWS Lambda и S3 Tables, не локальный эмулятор |

Свой проект оправдан тем, чего у них нет: процедуры и Snowflake Scripting,
RBAC, строгий режим. Трансформации SQL из fakesnow можно переносить с
атрибуцией, лицензии совместимы.

## Архитектура

1. **Протокол** (`sfemu/server`). Внутренний API драйверов: `login-request`,
   `query-request`, `token-request`, heartbeat, закрытие сессии; позже статус
   и результат запроса по query ID и публичный SQL API v2.
2. **Сессии** (`sfemu/session.py`). Токены, текущие database / schema /
   warehouse / role, параметры сессии. У каждой сессии свой курсор DuckDB.
3. **SQL-слой** (`sfemu/sql`). Парсинг диалекта Snowflake через sqlglot,
   затем транспиляция в DuckDB или обработка самим эмулятором.
4. **Каталог** (`sfemu/engine.py`). База Snowflake — подключённая база DuckDB,
   поэтому трёхчастные имена работают нативно. Объекты без данных
   (warehouses, roles, stages) — во внутреннем хранилище метаданных, его ещё нет.
5. **Типы** (`sfemu/types.py`). Маппинг типов DuckDB в метаданные и значения
   Snowflake.
6. **Стейджи.** Внутренние на локальном диске, внешние S3 через httpfs.
7. **Поставка.** CLI, pytest-хелпер (`sfemu.testing`), Docker-образ, позже
   модуль для Testcontainers.

## Фазы

Оценки грубые, на одного инженера.

| Фаза | Содержание | Критерий готовности | Срок |
|---|---|---|---|
| 0. Спайк | Целевой сценарий на fakesnow, список падений; каркас conformance-тестов | Бэклог из реальных падений | 2–3 дня |
| 1. Каркас | Логин, сессия, `SELECT`, DDL/DML, базовые типы, JSON, затем Arrow | Python-коннектор и Snowflake CLI подключаются; работает `fetch_pandas_all` | 1–2 недели |
| 2. dbt | `SHOW` / `DESCRIBE`, `INFORMATION_SCHEMA`, `MERGE`, `ALTER TABLE`, transient-таблицы, `GRANT` как no-op, multi-statement | `dbt seed/run/test/snapshot` зелёные на jaffle_shop и одном реальном проекте | 3–5 недель |
| 3. Semi-structured и функции | `VARIANT`, путь через `:`, `FLATTEN`, `OBJECT_CONSTRUCT`, `TRY_*`, даты и таймзоны | Согласованный процент conformance-корпуса | 3–4 недели, дальше хвост |
| 4. Загрузка | `PUT` / `GET`, file formats, `COPY INTO`, внешние стейджи | Загрузка CSV / Parquet / JSON со стейджа | 2–3 недели |
| 5. Другие драйверы | JDBC, Go, Node.js, ODBC; SQL API v2; key-pair / JWT и OAuth без проверки; async-запросы | Матрица драйверов в CI | 2–3 недели |
| 6. Продвинутое | Процедуры и Snowflake Scripting, UDF, streams / tasks, time travel, clone, RBAC, Snowpark | По одной фиче, по приоритету | Каждая от недели |

Сквозные задачи: CI, персистентность (память или файл), эндпоинт сброса
состояния, таблица совместимости.

## Риски

- **Длинный хвост диалекта.** Основная стоимость — семантика: регистр
  идентификаторов, точность `NUMBER`, таймзоны, порядок `NULL`. Нужен
  conformance-корпус со снапшотами с настоящего аккаунта.
- **Ложноположительные тесты.** Запрос, прошедший локально, не должен падать
  на Snowflake. Отсюда строгий режим.
- **Недокументированный протокол.** Внутренний API драйверов официально не
  описан и меняется между версиями. Коннектор Python 5.x ходит в сеть через
  нативное ядро `sf_core`, более старые версии — через собственный HTTP-код,
  поэтому в CI нужна матрица версий.
- **Название.** `snowflake-emulator` совпадает с проектом nnnkkk7 и содержит
  чужой товарный знак. Перед публичным релизом вопрос нужно показать юристу.

## Открытые решения

- Первый целевой сценарий: dbt, pytest с Python-коннектором или JDBC. От него
  зависит порядок фаз 2–5.
- Целые типы: решено, `INT` / `BIGINT` / `SMALLINT` / `TINYINT` / `BYTEINT` —
  это `DECIMAL(38, 0)`, как и `NUMBER`. Арифметика целых литералов считается
  до DuckDB; целые, которые DuckDB вычисляет сам (`COUNT(*)`), остаются
  64-битными.
- Ошибка внутри транзакции: DuckDB срывает транзакцию целиком, Snowflake
  продолжает её. Без savepoint-ов в DuckDB это не эмулируется.
- Метаданные каталога: времени создания, владельцев и признака transient нет,
  DuckDB их не хранит. Нужно собственное хранилище метаданных (оно же
  понадобится для warehouses, ролей и стейджей).
- Целочисленное деление: в DuckDB результат `DOUBLE`, в Snowflake `NUMBER(p, 6)`.
- Регистр имён колонок: DuckDB сравнивает их без учёта регистра, проверка
  сделана только для таблиц и view.
- Функции: отклоняются те, которых sqlglot не знает. Функции из других
  диалектов, которые он знает, проходят; нужен список функций Snowflake.
- `TIMESTAMP_TZ`: в DuckDB нет типа с сохранённым смещением.
- Часовой пояс по умолчанию: сейчас `UTC`, у Snowflake `America/Los_Angeles`.
- Размер чанка результатов: сейчас строки (`CLIENT_RESULT_CHUNK_SIZE` = 160,
  как у Snowflake в строках), JDBC читает этот параметр как мегабайты — при
  работе с JDBC стоит свериться с его бюджетом памяти.
