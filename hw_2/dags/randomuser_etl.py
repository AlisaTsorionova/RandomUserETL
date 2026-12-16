import os
import logging
from datetime import datetime, timezone, date

import requests
import psycopg2

from psycopg2.extras import Json, execute_values

from airflow import DAG
from airflow.operators.python import PythonOperator

API_URL = "https://randomuser.me/api/1.4/"
PAGE_SIZE = 100

logger = logging.getLogger(__name__)


def get_batch_config(context):
    conf = context["dag_run"].conf or {}

    batch_id = conf.get("batch_id", "batch_001")

    return {
        "batch_id": batch_id,
        "seed": conf.get("seed", f"dehw1_{batch_id}"),
    }


def get_connection():
    try:
        return psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            dbname=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            connect_timeout=10,
        )
    except psycopg2.Error:
        logger.exception("Ошибка подключения")
        raise


# Получение пользователей и сохранение исходного JSON в RAW
def extract_to_raw(**context):

    config = get_batch_config(context)
    batch_id = config["batch_id"]
    seed = config["seed"]

    logger.info("Загрузка пакета %s", batch_id)

    try:
        response = requests.get(
            API_URL,
            params={
                "results": PAGE_SIZE,
                "page": 1,
                "seed": seed,
                "inc": "login,name,gender,email,location,dob,registered",
            },
            timeout=30,
        )
        response.raise_for_status()

    except requests.exceptions.RequestException:
        logger.exception("Ошибка запроса")
        raise

    data = response.json()

    if "error" in data:
        raise RuntimeError(f"Ошибка RandomUser API: {data['error']}")

    users = data["results"]

    if len(users) != PAGE_SIZE:
        raise ValueError(f"Ожидалось {PAGE_SIZE} пользователей, получено {len(users)}")

    rows = [
        (
            batch_id,
            user["login"]["uuid"],
            Json(user),
        )
        for user in users
    ]

    conn = get_connection()

    try:
        with conn:
            with conn.cursor() as cursor:
                execute_values(
                    cursor,
                    """
                    INSERT INTO raw.api_users
                        (batch_id, user_uuid, payload)
                    VALUES %s
                    ON CONFLICT (batch_id, user_uuid) DO NOTHING
                    """,
                    rows,
                )

        logger.info(
            "Пакет %s - получено %s пользователей",
            batch_id,
            len(users),
        )

    finally:
        conn.close()


# Преобразование и загрузка ODS
def transform_to_ods(**context):
    config = get_batch_config(context)
    batch_id = config["batch_id"]

    conn = get_connection()

    try:
        with conn:
            with conn.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT 1
                    FROM etl.processed_batches
                    WHERE batch_id = %s
                    """,
                    (batch_id,),
                )

                if cursor.fetchone():
                    logger.info("Пакет %s уже обработан", batch_id)
                    return

                cursor.execute(
                    """
                    SELECT payload
                    FROM raw.api_users
                    WHERE batch_id = %s
                    """,
                    (batch_id,),
                )

                raw_users = cursor.fetchall()

                rows = []

                for (user,) in raw_users:
                    rows.append(
                        (
                            user["login"]["uuid"],
                            user["name"]["first"],
                            user["name"]["last"],
                            user["gender"],
                            user["email"],
                            user["location"]["country"],
                            user["location"]["city"],
                            date.fromisoformat(user["dob"]["date"][:10]),
                            datetime.fromisoformat(
                                user["registered"]["date"].replace("Z", "+00:00")
                            ),
                            batch_id,
                        )
                    )

                if not rows:
                    raise ValueError(f"В RAW нет данных для пакета {batch_id}")

                inserted = execute_values(
                    cursor,
                    """
                    INSERT INTO ods.users (
                        id,
                        first_name,
                        last_name,
                        gender,
                        email,
                        country,
                        city,
                        birth_date,
                        registered_at,
                        batch_id
                    )
                    VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    RETURNING id
                    """,
                    rows,
                    fetch=True,
                )

                cursor.execute(
                    """
                    INSERT INTO etl.processed_batches (
                        batch_id,
                        rows_received,
                        rows_inserted
                    )
                    VALUES (%s, %s, %s)
                    """,
                    (batch_id, len(rows), len(inserted)),
                )

                logger.info(
                    "Пакет %s - получено %s, вставлено %s",
                    batch_id,
                    len(rows),
                    len(inserted),
                )

    finally:
        conn.close()


# Проверки качества
def quality_checks(**context):
    conn = get_connection()

    try:
        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT COUNT(*)
                FROM (
                    SELECT id
                    FROM ods.users
                    GROUP BY id
                    HAVING COUNT(*) > 1
                ) duplicates
                """)

            duplicates = cursor.fetchone()[0]

            if duplicates > 0:
                raise ValueError(f"Найдены дубликаты UUID: {duplicates}")

            logger.info("Проверка уникальности UUID пройдена")

            cursor.execute("""
                SELECT COUNT(*)
                FROM ods.users
                WHERE id IS NULL
                   OR first_name IS NULL
                   OR last_name IS NULL
                """)

            invalid_rows = cursor.fetchone()[0]

            if invalid_rows > 0:
                raise ValueError(
                    f"Найдены записи с пустыми обязательными полями: " f"{invalid_rows}"
                )

            logger.info("Проверка обязательных полей пройдена")

    finally:
        conn.close()


with DAG(
    dag_id="randomuser_etl",
    description="Incremental ETL pipeline: RandomUser API to PostgreSQL",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["randomuser", "etl"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_to_raw",
        python_callable=extract_to_raw,
        retries=2,
    )

    transform_task = PythonOperator(
        task_id="transform_to_ods",
        python_callable=transform_to_ods,
        retries=1,
    )

    quality_task = PythonOperator(
        task_id="quality_checks",
        python_callable=quality_checks,
    )

    extract_task >> transform_task >> quality_task
