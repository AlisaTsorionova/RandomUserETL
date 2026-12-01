# RandomUser ETL Pipeline

ETL-пайплайн для извлечения тестовых пользовательских данных из RandomUser API, их преобразования и загрузки в PostgreSQL

## Стек

- Python 3
- PostgreSQL 15
- Docker Compose
- Jupyter Notebook
- Pandas
- Requests
- Psycopg2

## Архитектура

RandomUser REST API -> Extract (Python, requests, пагинация) -> Transform (Pandas) -> Load (Psycopg2) -> PostgreSQL (raw.users)


## Функциональность

Extract
- Получение 1000 пользователей из RandomUser API
- Пагинация - 10 страниц по 100 пользователей
- Повторные запросы при временных ошибках HTTP, обработка ошибок
- Логирование процесса загрузки

Transform
- Преобразование вложенного JSON в табличную структуру
- Маппинг необходимых полей
- Преобразование дат
- Проверка пропущенных значений и дубликатов

Load
- Загрузка пользователей в PostgreSQL
- Идемпотентность через `ON CONFLICT (id) DO NOTHING`

## Источник данных

[RandomUser API](https://randomuser.me/documentation)
(RandomUser API предоставляет сгенерированные профили пользователей, содержащие персональные и географические характеристики)

Пример данных(сокращенный):
```json
{
  "gender": "female",
  "name": {
    "first": "Sheryl",
    "last": "Hendricks"
  },
  "email": "sheryl.hendricks@example.com",
  "login": {
    "uuid": "d4b2717b-cddb-4a9c-a347-1f74711c9cab"
  },
  "location": {
    "country": "Netherlands",
    "city": "Linde Dr"
  },
  "dob": {
    "date": "1995-05-10T12:00:00.000Z"
  },
  "registered": {
    "date": "2020-03-15T10:00:00.000Z"
  }
}
```

## Схема целевой таблицы

Данные загружаются в PostgreSQL, в таблицу `raw.users`.

| Поле | Тип данных | Ограничения | Описание |
|---|---|---|---|
| `id` | `UUID` | `PRIMARY KEY` | Уникальный идентификатор пользователя |
| `first_name` | `VARCHAR(100)` | `NOT NULL` | Имя |
| `last_name` | `VARCHAR(100)` | `NOT NULL` | Фамилия |
| `gender` | `VARCHAR(10)` | — | Пол |
| `email` | `VARCHAR(255)` | — | Электронная почта |
| `country` | `VARCHAR(100)` | — | Страна |
| `city` | `VARCHAR(100)` | — | Город |
| `birth_date` | `DATE` | — | Дата рождения |
| `registered_at` | `TIMESTAMPTZ` | — | Дата регистрации |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT CURRENT_TIMESTAMP` | Дата и время загрузки в БД |

## Запуск

Склонировать репозиторий, создать `.env` в корне по примеру `.env.example`

Запуск PostgreSQL
```bash
docker compose up -d
docker compose ps
```

Создания и активация витруального окружения, установка зависимостей
```bash
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Выполнение ETL

Открыть `notebooks/etl.ipynb`
Выбрать Python-интерпретатор из `.venv` и выполнить все ячейки последовательно

Проверка данных
```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) FROM raw.users;"'
```
Должно получиться 1000 записей

## Результат выполнения

![Результат](files/table.png)
