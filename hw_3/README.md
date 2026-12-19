
# HW3 — Аналитическая витрина и дашборд

## Описание

Используются данные из HW2, чтобы создать
аналитическую витрину и дашборд с информацией о пользователях

Дашборд позволяет посмотреть:
- Общее количество пользователей
- Распределение пользователей по странам
- Количество регистраций по годам

## Данные

Источник - RandomUser API

В HW2 данные загружались через Airflow в PostgreSQL
Для этой работы используется таблица `ods.users`,
содержащая 200 пользователей.

Путь данных:

RandomUser API → RAW → ODS → MART → Metabase

## Витрина

Витрина `mart.user_demographics` создана с помощью SQL VIEW.

Поля:
- country - страна
- gender - пол
- registration_year - год регистрации
- users_count - количество пользователей

Одна строка содержит количество пользователей для
определённой страны, пола и года регистрации

Ключ витрины: country, gender, registration_year

Количество пользователей рассчитывается через COUNT(*)
Год регистрации получается из registered_at

VIEW был выбран, потому что данные обновляются
автоматически при изменении ODS, без отдельной загрузки

## Запуск

Для запуска нужны Docker, Docker Compose и PostgreSQL

Выполнить HW2 по инструкции в
`hw_2/README.md`, чтобы получить данные в `ods.users`

При первом запуске необходимо создать `.env` в корне
проекта на основе `hw_2/.env.example`

Все следующие команды выполняются из корня проекта

Запуск PostgreSQL:

```powershell
docker compose -f .\hw_2\docker-compose.yml up -d postgres
```

Создание витрины:
```powershell
Get-Content -Raw .\hw_3\sql\create_mart.sql |
  docker compose -f .\hw_2\docker-compose.yml exec -T postgres psql -U etl_user -d etl_db -v ON_ERROR_STOP=1
```

Проверка данных:
```sql
SELECT * FROM mart.user_demographics LIMIT 10;
```

Запуск автоматических проверок:
```powershell
Get-Content -Raw .\hw_3\sql\quality_checks.sql |
  docker compose -f .\hw_2\docker-compose.yml exec -T postgres psql -U etl_user -d etl_db -v ON_ERROR_STOP=1
```

## Проверки

В файле `quality_checks.sql` выполняются две проверки:

1. Проверка уникальности ключа и отсутствия NULL
   в ключевых полях.
2. Сравнение количества пользователей в ODS и витрине.

Также проверено повторное создание VIEW.
Количество пользователей не увеличивается.

Сверка с Metabase:
```sql
SELECT SUM(users_count)
FROM mart.user_demographics;
```

Результат - 200 пользователей, как и на дашборде

## Дашборд

Для визуализации используется Metabase.

Запуск:
```powershell
docker compose -f .\hw_2\docker-compose.yml -f .\hw_3\docker-compose.yml up -d metabase
```

Metabase доступен по адресу http://localhost:3000.

Подключение PostgreSQL:
- Host: postgres
- Port: 5432
- Database: etl_db
- User: etl_user
- Password: из настроек HW2

Источник данных: `mart.user_demographics`

Созданы три визуализации:
1. Total Users - сумма users_count
2. Users by Country - сумма users_count по странам
3. Users by Registration Year - сумма users_count по годам

Создан дашборд User Demographics Dashboard

Добавлен фильтр Country, связанный со всеми карточками, при выборе страны показатели пересчитываются

Для воспроизведения дашборда нужно создать эти три
вопроса в Metabase и добавить их на один дашборд

## Результат

Получена аналитическая витрина на основе ODS из HW2. Данные можно анализировать через Metabase

## Проверка результатов

В ODS и витрине получилось 200 пользователей

После повторного создания VIEW количество
пользователей осталось 200

При выборе Germany в Metabase отображается
9 пользователей. SQL-запрос возвращает то же значение

