# ДЗ-2. Airflow, инкрементальная загрузка, dbt и SCD2

Пайплайн продолжает [ДЗ-1](https://github.com/pivandm/hse-de-hw-1): те же посты JSONPlaceholder переносятся из фиксированных JSON-срезов в PostgreSQL под управлением Apache Airflow. Добавлены слои STG → ODS → DDS, инкремент по ключу и хешу, проверки качества, dbt и SCD2-история.

## Источник и фиксированные входы

Исходный источник — [JSONPlaceholder Posts API](https://jsonplaceholder.typicode.com/posts). Чтобы запуск не зависел от доступности API и повтор всегда использовал один вход, ответ сохранён в двух небольших JSON-файлах:

| Файл | `snapshot_at` | Строк | Отличие |
| --- | --- | --- | --- |
| `sample_data/batch_001.json` | 2026-11-01 00:00 UTC | 100 | Исходные посты с `id=1…100` |
| `sample_data/batch_002.json` | 2026-11-02 00:00 UTC | 100 | Изменён пост `2`, удалён пост `100`, добавлен пост `101` |

Формат файла:

```json
{
  "batch_id": "batch_001",
  "snapshot_at": "2026-11-01T00:00:00Z",
  "posts": [
    {"userId": 1, "id": 1, "title": "...", "body": "..."}
  ]
}
```

`batch_id` задаётся параметром DAG. SHA-256 всего файла сохраняется в `stg.batches`; повтор с другим содержимым под тем же `batch_id` отклоняется.

## Архитектура и DAG

```mermaid
flowchart LR
    A[sample_data/batch_XXX.json] --> B[load_stg]
    B --> C[(STG: исходные пакеты)]
    C --> D[dbt_build]
    D --> E[(ODS: текущие очищенные посты)]
    E --> F[(DDS: SCD2-история)]
    D --> G[dbt tests]
    E --> H[quality_check]
    F --> H
    H --> I[mark_complete: прогресс]
```

Граф Airflow:

```text
load_stg → dbt_build → quality_check → mark_complete
```

- `load_stg` проверяет схему, типы исходных значений, обязательные поля и уникальность `id` внутри пакета, затем транзакционно сохраняет срез.
- `dbt_build` выполняет incremental-модель, snapshot и шесть dbt-тестов. Ненулевой код dbt делает задачу `failed`.
- `quality_check` дополнительно проверяет содержимое ODS и корректность SCD2.
- `mark_complete` отмечает пакет завершённым только после успешных проверок.

Для задач настроены `retries=1` и пауза 10 секунд; намеренный сбой качества выполняется без retry. `max_active_runs=1` и PostgreSQL advisory lock исключают параллельное применение срезов.

## Слои данных

### STG — исходные данные и прогресс

Таблица `stg.posts_raw`, гранулярность: **одна запись на пост внутри пакета**. Ключ: `(batch_id, post_id)`. Пакеты накапливаются, повтор не добавляет строки.

| Поле | Тип | Назначение |
| --- | --- | --- |
| `batch_id` | `TEXT` | Идентификатор среза, внешний ключ на `stg.batches` |
| `post_id`, `user_id` | `TEXT` | Исходные идентификаторы до типизации |
| `title`, `body` | `TEXT` | Исходный текст |
| `raw_record` | `JSONB` | Полная исходная запись |
| `loaded_at` | `TIMESTAMPTZ` | Время приёма |

Служебные таблицы:

- `stg.batches`: `batch_id`, `snapshot_at`, `source_sha256`, `row_count`, `loaded_at`, `built_at`;
- `stg.current_batch`: указатель на обрабатываемый срез;
- `stg.pipeline_state`: владелец активного запуска и время старта.

### ODS — очищенные текущие данные

Таблица `ods.posts`, гранулярность: **одна актуальная строка на пост**. Бизнес-ключ: `post_id`; уникальность подтверждается dbt-тестом.

| Поле | Тип | Правило |
| --- | --- | --- |
| `post_id`, `user_id` | `INTEGER` | Приведение из текста |
| `title` | `TEXT` | `trim` |
| `body` | `TEXT` | Нормализация переводов строк |
| `business_hash` | `CHAR(32)` | MD5 массива бизнес-атрибутов |
| `last_batch_id` | `TEXT` | Последний пакет, изменивший строку |
| `loaded_at` | `TIMESTAMPTZ` | Время приёма последней версии |

Модель `dbt/models/ods/ods_posts.sql` использует `materialized='incremental'` и `unique_key='post_id'`. На новом срезе выбираются только новые строки или строки с новым `business_hash`. Post-hook удаляет из ODS посты, которых нет в полном текущем срезе. Неизменённые строки не перезаписываются.

### DDS — SCD2

Таблица `dds.posts_history`, гранулярность: **одна строка на версию поста**. Технический ключ версии — `dbt_scd_id`, бизнес-ключ — `post_id`.

Дополнительно к полям ODS dbt snapshot создаёт:

- `dbt_valid_from`, `dbt_valid_to` — интервал действия версии;
- `dbt_updated_at` — время обнаружения изменения;
- `dbt_scd_id` — уникальный идентификатор версии.

Признак актуальной версии: `dbt_valid_to IS NULL`. Используется `strategy='check'` по `business_hash`, поэтому технические поля не создают ложные версии. Границы задаёт время обработки dbt, так как у источника нет `updated_at`. При изменении атрибутов старая версия закрывается и создаётся новая; при удалении текущая версия закрывается через `invalidate_hard_deletes=true`. Повтор не создаёт версий.

## Инкремент, граница и опоздавшие данные

Инкремент реализован на переходе **STG → ODS** и далее в SCD2:

1. Полный срез сохраняется один раз в STG.
2. `snapshot_at` должен быть больше границы предыдущих пакетов.
3. Прогресс хранится в `stg.batches.built_at` и `stg.current_batch`.
4. В ODS попадают только новые/изменённые `post_id` по хешу; отсутствующие ключи удаляются.
5. Повтор текущего пакета разрешён и даёт `INSERT 0 0` при отсутствии изменений.

Новый пакет нельзя принять, пока предыдущий не завершён. Опоздавший старый пакет отклоняется, чтобы не перезаписать более новое состояние. Изменение уже принятого файла под тем же `batch_id` также отклоняется по SHA-256.

## Проверки качества

Во время каждого запуска выполняются:

- dbt: `unique` и `not_null` для `post_id`, `not_null` для `user_id`, `title`, `body`, `business_hash`;
- Python/SQL: положительные идентификаторы, непустые тексты, отсутствие дублей;
- SCD2: не более одной актуальной версии на `post_id`, отсутствие пересечений интервалов;
- сверка ODS с актуальной SCD2-версией по ключу и хешу.

Любое нарушение вызывает исключение или ненулевой код, задача получает `failed`, а `mark_complete` не выполняется.

## Запуск

### 1. Поднять стенд

```bash
git clone https://github.com/pivandm/hse-de-hw-2.git
cd hse-de-hw-2
cp .env.example .env
docker compose up --build -d --wait
```

Airflow UI: <http://localhost:18080>, логин `admin`, пароль `admin_local_only` (значения можно изменить в `.env`). PostgreSQL доступен на `localhost:15432`.

Проверка конфигурации:

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose run --rm tools dbt debug --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
```

### 2. Выполнить два пакета и их повторы

```bash
docker compose exec airflow-scheduler airflow dags unpause posts_pipeline

docker compose exec airflow-scheduler airflow dags trigger posts_pipeline \
  --run-id demo_batch_001 \
  --conf '{"batch_id":"batch_001","simulate_quality_failure":false}'

docker compose exec airflow-scheduler airflow dags trigger posts_pipeline \
  --run-id repeat_batch_001 \
  --conf '{"batch_id":"batch_001","simulate_quality_failure":false}'

docker compose exec airflow-scheduler airflow dags trigger posts_pipeline \
  --run-id demo_batch_002 \
  --conf '{"batch_id":"batch_002","simulate_quality_failure":false}'

docker compose exec airflow-scheduler airflow dags trigger posts_pipeline \
  --run-id repeat_batch_002 \
  --conf '{"batch_id":"batch_002","simulate_quality_failure":false}'
```

Дождитесь `success` каждого запуска в UI перед следующим. Порядок важен: повтор текущего пакета выполняется до перехода к следующему.

### 3. Прочитать каждый слой и проверки

```bash
docker compose exec -T postgres psql -U de_user -d raw_data \
  -c "SELECT * FROM stg.posts_raw ORDER BY batch_id, post_id LIMIT 5;"

docker compose exec -T postgres psql -U de_user -d raw_data \
  -c "SELECT * FROM ods.posts ORDER BY post_id LIMIT 5;"

docker compose exec -T postgres psql -U de_user -d raw_data \
  -c "SELECT * FROM dds.posts_history ORDER BY post_id, dbt_valid_from LIMIT 5;"

docker compose exec -T postgres psql -U de_user -d raw_data < sql/checks.sql
```

## Подтверждённые результаты

| Сценарий | STG | ODS | Уникальных `post_id` | Всего SCD2 | Актуальных SCD2 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Первый `batch_001` | 100 | 100 | 100 | 100 | 100 |
| Повтор `batch_001` | 100 | 100 | 100 | 100 | 100 |
| Первый `batch_002` | 200 | 100 | 100 | 102 | 100 |
| Повтор `batch_002` | 200 | 100 | 100 | 102 | 100 |

После `batch_002`:

- у неизменённого поста `1` остался `last_batch_id=batch_001`;
- у поста `2` две версии, прежняя закрыта, новая актуальна;
- пост `100` удалён из ODS, его версия в SCD2 закрыта;
- пост `101` добавлен в ODS и SCD2;
- при повторе dbt сообщает `INSERT 0 0` и для ODS, и для snapshot.

Полный вывод SQL: [`evidence/results.txt`](evidence/results.txt). В нём `batch_002.completed=false`, поскольку вывод снят после следующего ниже намеренного сбоя: `mark_complete` специально не выполнился.

## Демонстрация обнаружения нарушения

Параметр `simulate_quality_failure=true` добавляет в проверяемый набор повтор существующего `post_id`, не меняя PostgreSQL. Это намеренный тест того же правила, которое применяется к реальным строкам ODS:

```bash
docker compose exec airflow-scheduler airflow dags trigger posts_pipeline \
  --run-id quality_failure_demo \
  --conf '{"batch_id":"batch_002","simulate_quality_failure":true}'
```

Ожидается `ValueError: Проверка unique failed`, состояние `quality_check=failed`, `mark_complete=upstream_failed`. Демонстрацию запускайте последней; для полного повтора сценария с нуля используйте `docker compose down -v` и снова выполните шаги запуска. Команда удаляет только volumes этого стенда.

## Evidence

- [`graph.txt`](evidence/graph.txt) — граф и итоговые состояния;
- [`airflow_runs.txt`](evidence/airflow_runs.txt) — запуски Airflow;
- [`batch_001_dbt.log`](evidence/batch_001_dbt.log) — первый dbt build, 8/8 успешно;
- [`batch_001_repeat.log`](evidence/batch_001_repeat.log) — повтор входа с тем же SHA-256;
- [`batch_002_dbt.log`](evidence/batch_002_dbt.log) — два изменённых/новых ключа и SCD2;
- [`batch_002_repeat.log`](evidence/batch_002_repeat.log) — повтор, `INSERT 0 0`;
- [`quality_success.log`](evidence/quality_success.log) — успешные содержательные проверки;
- [`quality_failure.log`](evidence/quality_failure.log) — намеренный дубль и статус `FAILED`;
- [`results.txt`](evidence/results.txt) — количество строк, прогресс, инкремент и SCD2.

## Структура

```text
hw-2/
├── dags/posts_pipeline.py
├── dbt/
│   ├── models/ods/ods_posts.sql
│   ├── models/schema.yml
│   ├── models/sources.yml
│   ├── snapshots/posts_history.sql
│   └── macros/generate_schema_name.sql
├── src/pipeline.py
├── sample_data/batch_001.json
├── sample_data/batch_002.json
├── init/init.sql
├── sql/checks.sql
├── evidence/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── .env.example
```
