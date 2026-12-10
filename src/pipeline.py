import argparse
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values

DATA_DIR = Path(os.getenv("SAMPLE_DATA_DIR", "/opt/airflow/sample_data"))
REQUIRED_FIELDS = {"userId", "id", "title", "body"}


def connect():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=5432,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=10,
    )


def validate_batch(batch_id):
    blob = (DATA_DIR / f"{batch_id}.json").read_bytes()
    document = json.loads(blob)
    if set(document) != {"batch_id", "snapshot_at", "posts"}:
        raise ValueError("Ожидаются только batch_id, snapshot_at и posts")
    if document["batch_id"] != batch_id:
        raise ValueError("batch_id в имени файла и документе не совпадает")
    snapshot_at = datetime.fromisoformat(document["snapshot_at"].replace("Z", "+00:00"))
    if snapshot_at.tzinfo is None:
        raise ValueError("snapshot_at должен содержать часовой пояс")
    posts = document["posts"]
    if not isinstance(posts, list) or not posts:
        raise ValueError("Пакет должен содержать непустой список posts")

    seen = set()
    for position, post in enumerate(posts, start=1):
        if set(post) != REQUIRED_FIELDS:
            raise ValueError(f"Неверная схема записи {position}")
        if type(post["id"]) is not int or type(post["userId"]) is not int:
            raise ValueError(f"Идентификаторы записи {position} должны быть целыми")
        if post["id"] <= 0 or post["userId"] <= 0:
            raise ValueError(f"Идентификаторы записи {position} должны быть положительными")
        if not isinstance(post["title"], str) or not post["title"].strip():
            raise ValueError(f"Пустой title в записи {position}")
        if not isinstance(post["body"], str) or not post["body"].strip():
            raise ValueError(f"Пустой body в записи {position}")
        if post["id"] in seen:
            raise ValueError(f"Повтор id={post['id']} внутри пакета")
        seen.add(post["id"])
    return document, snapshot_at, hashlib.sha256(blob).hexdigest()


def load_batch(batch_id, run_id):
    document, snapshot_at, source_sha256 = validate_batch(batch_id)
    posts = document["posts"]
    conn = connect()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(202602)")
        conn.autocommit = False
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT owner FROM stg.pipeline_state WHERE singleton FOR UPDATE")
                active_owner = cur.fetchone()[0]
                if active_owner is not None and active_owner != run_id:
                    raise RuntimeError(f"Незавершён запуск {active_owner}; повторите его до нового пакета")
                cur.execute("SELECT batch_id FROM stg.current_batch WHERE singleton")
                current = cur.fetchone()
                current_batch_id = current[0] if current else None
                cur.execute(
                    "SELECT source_sha256 FROM stg.batches WHERE batch_id = %s",
                    (batch_id,),
                )
                existing = cur.fetchone()

                if existing:
                    if existing[0] != source_sha256:
                        raise ValueError("Содержимое уже принятого batch_id изменилось")
                    if current_batch_id != batch_id:
                        raise ValueError("Опоздавший пакет нельзя применить поверх более нового среза")
                    cur.execute("UPDATE stg.batches SET built_at = NULL WHERE batch_id = %s", (batch_id,))
                else:
                    if current_batch_id:
                        cur.execute("SELECT built_at FROM stg.batches WHERE batch_id = %s", (current_batch_id,))
                        if cur.fetchone()[0] is None:
                            raise RuntimeError("Сначала завершите текущий пакет")
                    cur.execute("SELECT max(snapshot_at) FROM stg.batches")
                    latest_snapshot = cur.fetchone()[0]
                    if latest_snapshot and snapshot_at <= latest_snapshot:
                        raise ValueError("snapshot_at нового пакета должен быть позже принятых срезов")
                    cur.execute(
                        """
                        INSERT INTO stg.batches (batch_id, snapshot_at, source_sha256, row_count)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (batch_id, snapshot_at, source_sha256, len(posts)),
                    )
                    rows = [
                        (batch_id, str(post["id"]), str(post["userId"]), post["title"], post["body"], Json(post))
                        for post in posts
                    ]
                    execute_values(
                        cur,
                        """
                        INSERT INTO stg.posts_raw
                            (batch_id, post_id, user_id, title, body, raw_record)
                        VALUES %s
                        """,
                        rows,
                        page_size=1000,
                    )

                cur.execute(
                    """
                    INSERT INTO stg.current_batch (singleton, batch_id)
                    VALUES (true, %s)
                    ON CONFLICT (singleton) DO UPDATE SET batch_id = EXCLUDED.batch_id
                    """,
                    (batch_id,),
                )
                cur.execute(
                    """
                    UPDATE stg.pipeline_state
                    SET current_batch_id = %s, owner = %s, started_at = clock_timestamp()
                    WHERE singleton
                    """,
                    (batch_id, run_id),
                )
        print(f"STG: batch_id={batch_id}, rows={len(posts)}, sha256={source_sha256}, repeat={bool(existing)}")
    finally:
        conn.close()


def complete_batch(batch_id):
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT batch_id FROM stg.current_batch WHERE singleton")
                current = cur.fetchone()
                if not current or current[0] != batch_id:
                    raise RuntimeError("Завершаемый пакет не является текущим")
                cur.execute("UPDATE stg.batches SET built_at = clock_timestamp() WHERE batch_id = %s", (batch_id,))
                cur.execute(
                    "UPDATE stg.pipeline_state SET owner = NULL WHERE singleton AND current_batch_id = %s",
                    (batch_id,),
                )
        print(f"Прогресс сохранён: batch_id={batch_id}, built_at=clock_timestamp()")
    finally:
        conn.close()


def check_quality(simulate_failure=False):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT post_id, user_id, title, body FROM ods.posts ORDER BY post_id")
            rows = cur.fetchall()
            if simulate_failure and rows:
                rows.append(rows[0])

            post_ids = [row[0] for row in rows]
            if len(post_ids) != len(set(post_ids)):
                raise ValueError("Проверка unique failed: повторяющийся post_id")
            if any(row[1] is None or row[1] <= 0 for row in rows):
                raise ValueError("Проверка domain failed: user_id должен быть положительным")
            if any(not row[2] or not row[2].strip() or not row[3] or not row[3].strip() for row in rows):
                raise ValueError("Проверка not_null failed: пустой title или body")

            cur.execute(
                """
                SELECT post_id
                FROM dds.posts_history
                WHERE dbt_valid_to IS NULL
                GROUP BY post_id
                HAVING count(*) <> 1
                LIMIT 1
                """
            )
            if cur.fetchone():
                raise ValueError("Проверка SCD2 failed: у post_id не одна актуальная версия")
            cur.execute(
                """
                SELECT a.post_id
                FROM dds.posts_history AS a
                JOIN dds.posts_history AS b
                  ON a.post_id = b.post_id AND a.dbt_scd_id <> b.dbt_scd_id
                 AND a.dbt_valid_from < coalesce(b.dbt_valid_to, 'infinity'::timestamptz)
                 AND b.dbt_valid_from < coalesce(a.dbt_valid_to, 'infinity'::timestamptz)
                LIMIT 1
                """
            )
            if cur.fetchone():
                raise ValueError("Проверка SCD2 failed: пересекаются интервалы версий")
            cur.execute(
                """
                SELECT count(*)
                FROM ods.posts AS ods
                FULL JOIN (
                    SELECT * FROM dds.posts_history WHERE dbt_valid_to IS NULL
                ) AS history ON history.post_id = ods.post_id
                WHERE ods.post_id IS NULL
                   OR history.post_id IS NULL
                   OR ods.business_hash <> history.business_hash
                """
            )
            if cur.fetchone()[0]:
                raise ValueError("Проверка reconcile failed: ODS и актуальная SCD2-версия различаются")
        print(f"Качество: успех; ods_rows={len(rows)}, unique_post_id={len(set(post_ids))}, not_null={len(rows)}")
        print("SCD2: одна актуальная версия на post_id, пересечений интервалов нет, ODS = текущей версии")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    load_parser = subparsers.add_parser("load")
    load_parser.add_argument("batch_id", choices=["batch_001", "batch_002"])
    load_parser.add_argument("--run-id", required=True)
    complete_parser = subparsers.add_parser("complete")
    complete_parser.add_argument("batch_id", choices=["batch_001", "batch_002"])
    quality_parser = subparsers.add_parser("quality")
    quality_parser.add_argument("--simulate-failure", action="store_true")
    args = parser.parse_args()

    if args.command == "load":
        load_batch(args.batch_id, args.run_id)
    elif args.command == "complete":
        complete_batch(args.batch_id)
    else:
        check_quality(args.simulate_failure)


if __name__ == "__main__":
    main()
