import json
import threading
from datetime import datetime
import os
import sqlite3
from db import sqlite_cursor, get_sqlite_connection


STOP_FLAGS = {}
RUNNING_THREADS = {}

def get_job_manager_db_connection():
    """
    SQLite connection для job_manager.
    Единый источник пути к БД — db.get_sqlite_connection() (config.SQLITE_DB_PATH),
    чтобы тесты могли подменить путь на временный файл.
    """

    return get_sqlite_connection()

def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def current_username():
    """Кто запускает — если запуск идёт из веб-запроса вошедшего человека."""
    try:
        from modules.web_auth import current_user
    except Exception:
        return None

    user = current_user()
    return user["username"] if user else None


def create_job(job_type, connection_id, config, created_by=None):
    if config is None:
        config = {}

    if created_by is None:
        created_by = current_username()

    tables = config.get("tables") or []
    total_items = len(tables)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            INSERT INTO jobs (
                job_type,
                status,
                connection_id,
                config_json,
                total_items,
                done_items,
                failed_items,
                skipped_items,
                progress_percent,
                started_at,
                created_by
            )
            VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)
            """,
            (
                job_type,
                "queued",
                connection_id,
                json.dumps(config, ensure_ascii=False),
                total_items,
                now_str(),
                created_by,
            ),
        )

        job_id = cur.lastrowid

        item_action = (
            config.get("action")
            or config.get("item_action")
            or job_type
        )

        item_action = str(item_action).upper().strip()

        for item in tables:
            if isinstance(item, dict):
                schema_name = item.get("schema") or item.get("schema_name")
                table_name = item.get("table") or item.get("table_name")
            else:
                continue

            if not schema_name or not table_name:
                continue

            # у таблицы может быть своя операция (ассистент vacuum:
            # каждой таблице — то, что ей рекомендовано)
            row_action = str(
                item.get("action") or item_action
            ).upper().strip()

            cur.execute(
                """
                INSERT INTO job_items (
                    job_id,
                    schema_name,
                    table_name,
                    action,
                    status
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    schema_name,
                    table_name,
                    row_action,
                    "queued",
                ),
            )

        return job_id


def requeue_interrupted_items(job_id):
    """
    Прерванные рестартом строки — обратно в очередь; done/failed/skipped
    не трогаем. Используется при переподхвате in-process задач.
    """
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = 'queued', error_message = NULL
            WHERE job_id = ?
              AND status IN ('running', 'stopping', 'pending')
            """,
            (job_id,),
        )
        return cur.rowcount


def get_job(job_id):
    with sqlite_cursor() as cur:
        cur.execute(
            """
            SELECT
                id,
                job_type,
                status,
                connection_id,
                config_json,
                total_items,
                done_items,
                failed_items,
                skipped_items,
                progress_percent,
                started_at,
                finished_at,
                error_message,
                log_file,
                created_by
            FROM jobs
            WHERE id = ?
            """,
            (job_id,),
        )
        row = cur.fetchone()

    return dict(row) if row else None


def get_job_items(job_id):
    with sqlite_cursor() as cur:
        cur.execute(
            """
            SELECT
                id,
                job_id,
                schema_name,
                table_name,
                action,
                status,
                worker_id,
                started_at,
                finished_at,
                duration_seconds,
                error_message,
                COALESCE(size_bytes, 0) AS size_bytes,
                COALESCE(bytes_done, 0) AS bytes_done,
                COALESCE(parts_total, 0) AS parts_total,
                COALESCE(parts_done, 0) AS parts_done
            FROM job_items
            WHERE job_id = ?
            ORDER BY id
            """,
            (job_id,),
        )
        return [dict(row) for row in cur.fetchall()]


def mark_job_running(job_id):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'running'
            WHERE id = ?
            """,
            (job_id,),
        )


def mark_job_done(job_id):
    refresh_job_progress(job_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'done',
                finished_at = ?
            WHERE id = ?
              AND status != 'cancelled'
            """,
            (
                now_str(),
                job_id,
            ),
        )


# строки, которые ещё «в работе»: их и надо закрывать вместе с задачей
OPEN_ITEM_STATUSES = ("queued", "running", "stopping", "pending")


def close_open_items(job_id, status, message=None):
    """
    Даёт финальный статус строкам, оборвавшимся вместе с задачей.

    Остановка убивает gpcopy на полуслове, и его объекты так и остаются
    в running: сама задача уже cancelled, а внутри у неё «копируется».
    Уже готовые (done/failed/skipped) не трогаем.
    """
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = ?,
                finished_at = ?,
                error_message =
                    CASE
                        WHEN (error_message IS NULL OR error_message = '')
                             AND ? IS NOT NULL
                        THEN ?
                        ELSE error_message
                    END
            WHERE job_id = ?
              AND status IN ('queued', 'running', 'stopping', 'pending')
            """,
            (
                status,
                now_str(),
                message,
                message,
                job_id,
            ),
        )
        return cur.rowcount


# чем закрывать строки задачи, которая давно завершилась
ORPHAN_ITEM_STATUS = {
    "cancelled": "cancelled",
    "interrupted": "interrupted",
    "failed": "interrupted",
    "done": "done",
}


def close_orphan_items():
    """
    Уборка при старте: задача завершилась, а её строки остались
    в running/queued. Так выглядят все запуски, остановленные до того,
    как статусы стали закрываться. Возвращает число починенных строк.
    """
    with sqlite_cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT j.id AS id, j.status AS status
            FROM jobs j
            JOIN job_items i ON i.job_id = j.id
            WHERE j.status IN ('done', 'failed', 'cancelled', 'interrupted')
              AND i.status IN ('queued', 'running', 'stopping', 'pending')
            """
        )
        rows = [(int(r["id"]), str(r["status"])) for r in cur.fetchall()]

    fixed = 0

    for job_id, status in rows:
        message = None

        if status != "done":
            message = "Задача завершилась ({}) — объект не докопирован".format(
                status
            )

        fixed += close_open_items(
            job_id, ORPHAN_ITEM_STATUS.get(status, "interrupted"), message
        )
        refresh_job_progress(job_id)

    return fixed


def mark_job_failed(job_id, error_message):
    close_open_items(
        job_id, "interrupted", "Задача упала — объект не докопирован"
    )

    refresh_job_progress(job_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'failed',
                finished_at = ?,
                error_message = ?
            WHERE id = ?
            """,
            (
                now_str(),
                str(error_message),
                job_id,
            ),
        )


def mark_job_cancelled(job_id, error_message=None):
    # иначе внутри отменённой задачи объекты навсегда остаются «копируется»
    close_open_items(job_id, "cancelled", "Задача остановлена пользователем")

    refresh_job_progress(job_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'cancelled',
                finished_at = ?,
                error_message = COALESCE(?, error_message)
            WHERE id = ?
            """,
            (
                now_str(),
                str(error_message) if error_message else None,
                job_id,
            ),
        )


def set_stop_flag(job_id):
    STOP_FLAGS[int(job_id)] = True

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'stopping'
            WHERE id = ?
              AND status IN ('queued', 'running')
            """,
            (job_id,),
        )


def is_stop_requested(job_id):
    conn = get_job_manager_db_connection()

    try:
        cur = conn.cursor()

        cur.execute(
            """
            SELECT stop_requested
            FROM jobs
            WHERE id = ?
            """,
            (job_id,)
        )

        row = cur.fetchone()

        if not row:
            return False

        return bool(row["stop_requested"])

    finally:
        conn.close()


def clear_stop_flag(job_id):
    STOP_FLAGS.pop(int(job_id), None)


def mark_item_running(item_id, worker_id=None):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = 'running',
                worker_id = ?,
                started_at = ?
            WHERE id = ?
            """,
            (
                worker_id,
                now_str(),
                item_id,
            ),
        )


def mark_item_done(item_id):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = 'done',
                finished_at = ?,
                duration_seconds =
                    CASE
                        WHEN started_at IS NOT NULL
                        THEN ROUND((julianday(?) - julianday(started_at)) * 86400, 2)
                        ELSE NULL
                    END
            WHERE id = ?
            """,
            (
                now_str(),
                now_str(),
                item_id,
            ),
        )


def mark_item_failed(item_id, error_message):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = 'failed',
                finished_at = ?,
                duration_seconds =
                    CASE
                        WHEN started_at IS NOT NULL
                        THEN ROUND((julianday(?) - julianday(started_at)) * 86400, 2)
                        ELSE NULL
                    END,
                error_message = ?
            WHERE id = ?
            """,
            (
                now_str(),
                now_str(),
                str(error_message),
                item_id,
            ),
        )


def mark_item_skipped(item_id, reason):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = 'skipped',
                finished_at = ?,
                error_message = ?
            WHERE id = ?
            """,
            (
                now_str(),
                reason,
                item_id,
            ),
        )


def _weighted_progress(cur, job_id):
    """
    Прогресс по объёму данных, если у элементов проставлен size_bytes.
    Готовые/пропущенные/упавшие таблицы дают полный вес, текущая — свои
    bytes_done. Возвращает процент или None (тогда считаем по числу таблиц).
    """
    cur.execute(
        """
        SELECT
            SUM(COALESCE(size_bytes, 0)) AS total_bytes,
            SUM(
                CASE
                    WHEN status IN ('done', 'skipped', 'failed', 'interrupted')
                        THEN COALESCE(size_bytes, 0)
                    WHEN status = 'running'
                        THEN MIN(COALESCE(bytes_done, 0), COALESCE(size_bytes, 0))
                    ELSE 0
                END
            ) AS moved_bytes
        FROM job_items
        WHERE job_id = ?
        """,
        (job_id,),
    )

    row = dict(cur.fetchone())
    total_bytes = row.get("total_bytes") or 0

    if not total_bytes:
        return None

    moved = row.get("moved_bytes") or 0
    return round(min(moved / float(total_bytes), 1.0) * 100, 2)


def set_item_size(item_id, size_bytes):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE job_items SET size_bytes = ? WHERE id = ?",
            (int(size_bytes or 0), item_id),
        )


def set_item_bytes(item_id, bytes_done):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE job_items SET bytes_done = ? WHERE id = ?",
            (int(bytes_done or 0), item_id),
        )


def set_item_parts(item_id, parts_done=None, parts_total=None):
    """Счётчики партиций таблицы (live-прогресс gpcopy по одному объекту)."""
    fields = []
    params = []

    if parts_done is not None:
        fields.append("parts_done = ?")
        params.append(int(parts_done))

    if parts_total is not None:
        fields.append("parts_total = ?")
        params.append(int(parts_total))

    if not fields:
        return

    params.append(item_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE job_items SET {} WHERE id = ?".format(", ".join(fields)),
            params,
        )


def update_job_config(job_id, config):
    """Перезаписывает config_json задачи (например, сохранить failed_leaves)."""
    import json as _json

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE jobs SET config_json = ? WHERE id = ?",
            (_json.dumps(config, ensure_ascii=False), job_id),
        )


def set_job_progress(job_id, progress_percent, done_items=None, total_items=None):
    """Прямая установка прогресса (для потоковых раннеров вроде gpcopy)."""
    fields = ["progress_percent = ?"]
    params = [round(float(progress_percent), 2)]

    if done_items is not None:
        fields.append("done_items = ?")
        params.append(int(done_items))

    if total_items is not None:
        fields.append("total_items = ?")
        params.append(int(total_items))

    params.append(job_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE jobs SET {} WHERE id = ?".format(", ".join(fields)),
            params,
        )


def refresh_job_progress(job_id):
    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) AS total_items,
                SUM(CASE WHEN status = 'done' THEN 1 ELSE 0 END) AS done_items,
                SUM(CASE WHEN status IN ('failed', 'interrupted') THEN 1 ELSE 0 END) AS failed_items,
                SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END) AS skipped_items
            FROM job_items
            WHERE job_id = ?
            """,
            (job_id,),
        )

        stats = dict(cur.fetchone())

        total_items = stats.get("total_items") or 0
        done_items = stats.get("done_items") or 0
        failed_items = stats.get("failed_items") or 0
        skipped_items = stats.get("skipped_items") or 0

        finished_items = done_items + failed_items + skipped_items

        # если известны размеры таблиц — считаем по объёму данных,
        # иначе по числу завершённых таблиц (как раньше)
        weighted = _weighted_progress(cur, job_id)

        if weighted is not None:
            progress_percent = weighted
        elif total_items > 0:
            progress_percent = round((finished_items / float(total_items)) * 100, 2)
        else:
            progress_percent = 0

        cur.execute(
            """
            UPDATE jobs
            SET total_items = ?,
                done_items = ?,
                failed_items = ?,
                skipped_items = ?,
                progress_percent = ?
            WHERE id = ?
            """,
            (
                total_items,
                done_items,
                failed_items,
                skipped_items,
                progress_percent,
                job_id,
            ),
        )


def run_background_job(job_id, target_func):
    thread = threading.Thread(
        target=target_func,
        args=(job_id,),
    )
    thread.daemon = True
    thread.start()

    RUNNING_THREADS[int(job_id)] = thread

    return thread


def get_latest_job(job_type=None):
    with sqlite_cursor() as cur:
        if job_type:
            cur.execute(
                """
                SELECT
                    id,
                    job_type,
                    status,
                    connection_id,
                    config_json,
                    total_items,
                    done_items,
                    failed_items,
                    skipped_items,
                    progress_percent,
                    started_at,
                    finished_at,
                    error_message,
                    log_file,
                    created_by
                FROM jobs
                WHERE job_type = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (job_type,),
            )
        else:
            cur.execute(
                """
                SELECT
                    id,
                    job_type,
                    status,
                    connection_id,
                    config_json,
                    total_items,
                    done_items,
                    failed_items,
                    skipped_items,
                    progress_percent,
                    started_at,
                    finished_at,
                    error_message,
                    log_file,
                    created_by
                FROM jobs
                ORDER BY id DESC
                LIMIT 1
                """
            )

        row = cur.fetchone()

    return dict(row) if row else None

def set_job_runtime(job_id, pid=None, log_file=None):
    """PID внешнего процесса и путь к его логу — для переподхвата после рестарта."""
    fields = []
    params = []

    if pid is not None:
        fields.append("pid = ?")
        params.append(int(pid))

    if log_file is not None:
        fields.append("log_file = ?")
        params.append(str(log_file))

    if not fields:
        return

    params.append(job_id)

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            "UPDATE jobs SET {} WHERE id = ?".format(", ".join(fields)),
            params,
        )


def list_unfinished_jobs():
    """Задачи, оставшиеся активными после рестарта приложения."""
    with sqlite_cursor() as cur:
        cur.execute(
            """
            SELECT id, job_type, status, connection_id, config_json,
                   log_file, pid
            FROM jobs
            WHERE status IN ('queued', 'running', 'stopping')
            ORDER BY id
            """
        )
        return [dict(row) for row in cur.fetchall()]


def list_stage_holder_jobs():
    """
    Задачи, которые могут держать промежуточные таблицы gpcopy: идущие
    и сохранившие скопированное для дозагрузки (stage_kept).
    """
    with sqlite_cursor() as cur:
        cur.execute(
            """
            SELECT id, status, config_json
            FROM jobs
            WHERE status IN ('queued', 'pending', 'running', 'stopping')
               OR config_json LIKE '%"stage_kept"%'
            ORDER BY id
            """
        )
        return [dict(row) for row in cur.fetchall()]


def mark_interrupted_jobs_on_startup(exclude_ids=None):
    """
    При старте приложения переводит зависшие jobs в interrupted.
    Нужно на случай, если Flask был перезапущен во время выполнения background thread.
    exclude_ids — задачи, которые удалось переподхватить (не трогаем).
    """

    exclude = set(int(x) for x in (exclude_ids or []))
    interrupted_job_ids = []

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            SELECT id
            FROM jobs
            WHERE status IN ('queued', 'running', 'stopping')
            """
        )

        rows = cur.fetchall()
        interrupted_job_ids = [
            int(row["id"]) for row in rows
            if int(row["id"]) not in exclude
        ]

        if not interrupted_job_ids:
            return []

        for job_id in interrupted_job_ids:
            cur.execute(
                """
                UPDATE jobs
                SET status = 'interrupted',
                    finished_at = ?,
                    error_message =
                        CASE
                            WHEN error_message IS NULL OR error_message = ''
                            THEN 'Application restarted while job was running'
                            ELSE error_message
                        END
                WHERE id = ?
                """,
                (
                    now_str(),
                    job_id,
                ),
            )

            cur.execute(
                """
                UPDATE job_items
                SET status = 'interrupted',
                    finished_at = ?,
                    error_message =
                        CASE
                            WHEN error_message IS NULL OR error_message = ''
                            THEN 'Application restarted while item was running'
                            ELSE error_message
                        END
                WHERE job_id = ?
                  AND status IN ('queued', 'running')
                """,
                (
                    now_str(),
                    job_id,
                ),
            )

    for job_id in interrupted_job_ids:
        refresh_job_progress(job_id)

    return interrupted_job_ids


def get_active_jobs(job_type=None):
    with sqlite_cursor() as cur:
        if job_type:
            cur.execute(
                """
                SELECT
                    id,
                    job_type,
                    status,
                    connection_id,
                    config_json,
                    total_items,
                    done_items,
                    failed_items,
                    skipped_items,
                    progress_percent,
                    started_at,
                    finished_at,
                    error_message,
                    log_file,
                    created_by
                FROM jobs
                WHERE job_type = ?
                  AND status IN ('queued', 'running', 'stopping')
                ORDER BY id DESC
                """,
                (job_type,),
            )
        else:
            cur.execute(
                """
                SELECT
                    id,
                    job_type,
                    status,
                    connection_id,
                    config_json,
                    total_items,
                    done_items,
                    failed_items,
                    skipped_items,
                    progress_percent,
                    started_at,
                    finished_at,
                    error_message,
                    log_file,
                    created_by
                FROM jobs
                WHERE status IN ('queued', 'running', 'stopping')
                ORDER BY id DESC
                """
            )

        return [dict(row) for row in cur.fetchall()]


def list_recent_jobs(job_types=None, limit=20):
    """
    Последние jobs (любых статусов) для ленты запусков.
    job_types — список типов (None = все), новые первыми.
    """
    limit = max(1, min(int(limit or 20), 100))

    sql = """
        SELECT
            id,
            job_type,
            status,
            connection_id,
            total_items,
            done_items,
            failed_items,
            skipped_items,
            progress_percent,
            started_at,
            finished_at,
            error_message,
            config_json,
            created_by
        FROM jobs
    """
    params = []

    if job_types:
        placeholders = ",".join("?" for _ in job_types)
        sql += " WHERE job_type IN ({})".format(placeholders)
        params.extend(job_types)

    sql += " ORDER BY id DESC LIMIT ?"
    params.append(limit)

    with sqlite_cursor() as cur:
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def create_job_items(job_id, items):
    """
    Создаёт job_items для job.
    items пример:
    [
        {
            "schema_name": "dwh",
            "table_name": "table1",
            "action": "REORGANIZE"
        }
    ]
    """

    from db import sqlite_cursor

    with sqlite_cursor(commit=True) as cur:
        for item in items:
            cur.execute(
                """
                INSERT INTO job_items (
                    job_id,
                    schema_name,
                    table_name,
                    action,
                    status
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    item.get("schema_name"),
                    item.get("table_name"),
                    item.get("action", "REORGANIZE"),
                    "queued",
                ),
            )

        cur.execute(
            """
            UPDATE jobs
            SET
                total_items = ?,
                done_items = 0,
                failed_items = 0,
                skipped_items = 0,
                progress_percent = 0
            WHERE id = ?
            """,
            (
                len(items),
                job_id,
            ),
        )

# ============================================================
# Compatibility helpers
# Нужны для старых/новых модулей: vacuum_analyze.py, gpcopy.py
# ============================================================

def update_job_status(job_id, status, error_message=None, log_file=None):
    """
    Универсальное обновление статуса job.
    Поддерживает старый стиль вызова из модулей:
        update_job_status(job_id, "running")
        update_job_status(job_id, "failed", "error text")
        update_job_status(job_id, "done")
    """

    status = str(status).lower()

    if status == "running":
        return mark_job_running(job_id)

    if status == "done":
        return mark_job_done(job_id)

    if status == "failed":
        return mark_job_failed(job_id, error_message or "")

    if status == "cancelled":
        return mark_job_cancelled(job_id)

    if status == "stopping":
        return set_stop_flag(job_id)

    if status == "interrupted":
        close_open_items(
            job_id, "interrupted", "Задача прервана — объект не докопирован"
        )

    # fallback для interrupted / queued / любых других статусов
    with sqlite_cursor(commit=True) as cur:
        if status in ("done", "failed", "cancelled", "interrupted"):
            cur.execute(
                """
                UPDATE jobs
                SET status = ?,
                    finished_at = ?,
                    error_message = COALESCE(?, error_message),
                    log_file = COALESCE(?, log_file)
                WHERE id = ?
                """,
                (
                    status,
                    now_str(),
                    str(error_message) if error_message else None,
                    log_file,
                    job_id,
                ),
            )
        else:
            cur.execute(
                """
                UPDATE jobs
                SET status = ?,
                    error_message = COALESCE(?, error_message),
                    log_file = COALESCE(?, log_file)
                WHERE id = ?
                """,
                (
                    status,
                    str(error_message) if error_message else None,
                    log_file,
                    job_id,
                ),
            )

    refresh_job_progress(job_id)


def request_stop_job(job_id):
    conn = get_job_manager_db_connection()

    try:
        cur = conn.cursor()

        cur.execute(
            """
            UPDATE jobs
            SET stop_requested = 1,
                status = CASE
                    WHEN status IN ('queued', 'running') THEN 'stopping'
                    ELSE status
                END
            WHERE id = ?
            """,
            (job_id,)
        )

        conn.commit()

    finally:
        conn.close()


def update_job_item_status(item_id, status, error_message=None, worker_id=None):
    """
    Универсальное обновление статуса job_items.
    Нужно, если модуль gpcopy.py вызывает update_job_item_status().
    """

    status = str(status).lower()

    if status == "running":
        return mark_item_running(item_id, worker_id=worker_id)

    if status == "done":
        return mark_item_done(item_id)

    if status == "failed":
        return mark_item_failed(item_id, error_message or "")

    if status == "skipped":
        return mark_item_skipped(item_id, error_message or "Skipped")

    with sqlite_cursor(commit=True) as cur:
        cur.execute(
            """
            UPDATE job_items
            SET status = ?,
                finished_at = ?,
                error_message = COALESCE(?, error_message)
            WHERE id = ?
            """,
            (
                status,
                now_str(),
                str(error_message) if error_message else None,
                item_id,
            ),
        )


def get_job_status(job_id):
    """
    Возвращает только статус job.
    """
    job = get_job(job_id)
    if not job:
        return None
    return job.get("status")