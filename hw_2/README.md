# RandomUser Incremental ETL Pipeline

ETL-пайплайн для извлечения пользовательских данных из RandomUser API, их сохранения в RAW, преобразования и загрузки в ODS с использованием Apache Airflow

## Стек

- Python 3.11
- PostgreSQL 15
- Docker Compose
- Apache Airflow 2.10.5
- Requests
- Psycopg2

## Архитектура

RandomUser REST API -> Extract (Python, requests) -> RAW (PostgreSQL, JSONB) -> Transform (Python) -> ODS (PostgreSQL, типизированные данные) -> Quality Checks

Оркестрация ETL-процесса выполняется с помощью Apache Airflow

DAG состоит из трёх последовательных задач:

- `extract_to_raw` — получение данных из API и сохранение исходного JSON в RAW.
- `transform_to_ods` — преобразование данных и загрузка в ODS.
- `quality_checks` — проверка качества загруженных данных.

## Функциональность

Extract
- Получение 100 пользователей из RandomUser API за один пакет
- Передача `batch_id` и соответствующего ему `seed`
- Получение уникальных наборов данных для разных пакетов
- Сохранение исходного JSON в RAW
- Обработка ошибок HTTP и сетевых исключений
- Логирование процесса загрузки

Transform
- Преобразование вложенного JSON в табличную структуру
- Маппинг необходимых полей
- Преобразование дат
- Загрузка данных в ODS
- Проверка уже обработанных пакетов

Load
- Инкрементальная загрузка данных пакетами
- Хранение исходных данных в RAW и преобразованных данных в ODS
- Учёт обработанных пакетов в `etl.processed_batches`
- Идемпотентность через `ON CONFLICT DO NOTHING` и проверку обработанных пакетов

Quality Checks
- Проверка уникальности UUID пользователей
- Проверка обязательных полей
- Завершение задачи с ошибкой при обнаружении нарушений

## Источник данных

[RandomUser API](https://randomuser.me/documentation)

Endpoint:

`GET https://randomuser.me/api/1.4/`

RandomUser API предоставляет сгенерированные профили пользователей, содержащие персональные и географические характеристики

Для получения разных наборов данных используется параметр `seed`, формируемый на основе `batch_id`.

Параметры запроса:

| Параметр | Значение | Описание |
|---|---|---|
| `results` | 100 | Количество пользователей |
| `page` | 1 | Номер страницы |
| `seed` | `dehw1_{batch_id}` | Идентификатор набора данных |
| `inc` | login,name,gender,email,location,dob,registered | Получаемые поля |

## Схема хранения данных

Данные хранятся в PostgreSQL в трёх схемах: `raw`, `ods` и `etl`.

**RAW — исходные данные**

Таблица `raw.api_users`. Хранит исходный JSON пользователей без преобразования структуры

Одна запись на пользователя в рамках пакета загрузки.

| Поле | Тип данных | Ограничения | Описание |
|---|---|---|---|
| `batch_id` | `VARCHAR(100)` | `PRIMARY KEY` | Идентификатор пакета |
| `user_uuid` | `UUID` | `PRIMARY KEY` | Уникальный идентификатор пользователя |
| `payload` | `JSONB` | `NOT NULL` | Исходные данные пользователя |
| `fetched_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT CURRENT_TIMESTAMP` | Время получения данных |

Первичный ключ: (`batch_id`, `user_uuid`)

**ODS — преобразованные данные**

Таблица `ods.users`.

Хранит преобразованные пользовательские данные в типизированном формате.

Гранулярность: одна запись на уникального пользователя.

| Поле | Тип данных | Ограничения | Описание |
|---|---|---|---|
| `id` | `UUID` | `PRIMARY KEY` | Уникальный идентификатор пользователя |
| `first_name` | `VARCHAR` | — | Имя |
| `last_name` | `VARCHAR` | — | Фамилия |
| `gender` | `VARCHAR` | — | Пол |
| `email` | `VARCHAR` | — | Электронная почта |
| `country` | `VARCHAR` | — | Страна |
| `city` | `VARCHAR` | — | Город |
| `birth_date` | `DATE` | — | Дата рождения |
| `registered_at` | `TIMESTAMPTZ` | — | Дата регистрации |
| `batch_id` | `VARCHAR` | — | Идентификатор пакета загрузки |

**ETL — служебные данные**

Таблица `etl.processed_batches`.

Хранит информацию об успешно обработанных пакетах.

| Поле | Тип данных | Описание |
|---|---|---|
| `batch_id` | `VARCHAR` | Идентификатор пакета |
| `processed_at` | `TIMESTAMPTZ` | Время обработки |
| `rows_received` | `INTEGER` | Количество полученных записей |
| `rows_inserted` | `INTEGER` | Количество добавленных записей в ODS |

## Инкрементальная загрузка

Данные загружаются пакетами по 100 пользователей.

Для каждого пакета передаётся уникальный `batch_id`, на основе которого формируется `seed` для RandomUser API.

Примеры пакетов:

| Пакет | Seed |
|---|---|
| `batch_001` | `dehw1_batch_001` |
| `batch_002` | `dehw1_batch_002` |

При загрузке:
- Исходные данные сохраняются в RAW
- В ODS добавляются только новые пользователи
- Повторная обработка уже завершённого пакета пропускается
- Уникальность пользователей обеспечивается UUID

## Запуск

Склонировать репозиторий, перейти в папку `hw_2` и создать `.env` по примеру `.env.example`.

Инициализация Airflow
```bash
docker compose up airflow-init
```

Запуск сервисов
```bash
docker compose up -d
docker compose ps
```

Открыть Airflow
`http://localhost:8080`

Авторизоваться с использованием учётных данных из `.env`.

Запуск ETL через терминал
```bash
docker compose exec airflow-scheduler bash
```

Внутри контейнера выполнить
```bash
airflow dags trigger randomuser_etl --conf '{"batch_id":"batch_001"}'
```

Для запуска следующего пакета
```bash
airflow dags trigger randomuser_etl --conf '{"batch_id":"batch_002"}'
```

Проверка статуса запусков
```bash
airflow dags list-runs -d randomuser_etl
```

## Проверка данных

Проверка количества записей в RAW
```bash
docker compose exec postgres psql -U etl_user -d etl_db -c "SELECT COUNT(*) FROM raw.api_users;"
```

Проверка количества записей в ODS
```bash
docker compose exec postgres psql -U etl_user -d etl_db -c "SELECT COUNT(*) FROM ods.users;"
```

Проверка обработанных пакетов
```bash
docker compose exec postgres psql -U etl_user -d etl_db -c "SELECT * FROM etl.processed_batches ORDER BY processed_at;"
```

## Результат выполнения

Выполнена загрузка двух пакетов по 100 пользователей

| Пакет | Получено записей | Добавлено в ODS |
|---|---:|---:|
| `batch_001` | 100 | 100 |
| `batch_002` | 100 | 100 |
| **Итого** | **200** | **200** |

Итоговое количество записей:
- RAW — 200.
- ODS — 200.
- Дубликаты UUID в ODS — 0.

Дополнительно выполнен повторный запуск `batch_001`. DAG завершился успешно, количество записей в ODS осталось равным 200, повторной загрузки данных не произошло