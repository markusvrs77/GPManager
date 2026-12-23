from __future__ import print_function

import re
import os
import json
import time
import tempfile
import traceback
import subprocess

import psycopg2
from psycopg2.extras import RealDictCursor

try:
    from job_manager import (
        get_job,
        get_job_items,
        mark_job_running,
        mark_job_done,
        mark_job_failed,
        mark_job_cancelled,
        mark_item_running,
        mark_item_done,
        mark_item_failed,
        mark_item_skipped,
        refresh_job_progress,
        set_job_progress,
        set_item_size,
        set_item_parts,
        set_job_runtime,
        list_unfinished_jobs,
        list_stage_holder_jobs,
        update_job_config,
        is_stop_requested,
        clear_stop_flag,
    )
except ImportError:
    from modules.job_manager import (
        get_job,
        get_job_items,
        mark_job_running,
        mark_job_done,
        mark_job_failed,
        mark_job_cancelled,
        mark_item_running,
        mark_item_done,
        mark_item_failed,
        mark_item_skipped,
        refresh_job_progress,
        set_job_progress,
        set_item_size,
        set_item_parts,
        set_job_runtime,
        list_unfinished_jobs,
        list_stage_holder_jobs,
        update_job_config,
        is_stop_requested,
        clear_stop_flag,
    )

try:
    from connections import get_connection_by_id
except ImportError:
    from modules.connections import get_connection_by_id

try:
    from gpcopy_ip_map import write_dest_mapping_file
except ImportError:
    from modules.gpcopy_ip_map import write_dest_mapping_file

try:
    from gpcopy_ports import pick_rpc_port
except ImportError:
    from modules.gpcopy_ports import pick_rpc_port

try:
    from modules.sync_targets import is_mapped, normalize_targets, target_of
except ImportError:
    from sync_targets import is_mapped, normalize_targets, target_of


DEFAULT_GPCOPY_PATH = "/usr/local/gpdb/greenplum-db/bin/gpcopy"


# ------------------------------------------------------------
# Common helpers
# ------------------------------------------------------------

def conn_get(conn, key, default=None):
    if conn is None:
        return default

    if isinstance(conn, dict):
        return conn.get(key, default)

    try:
        return conn[key]
    except Exception:
        return getattr(conn, key, default)


def get_conn_host(conn):
    return (
        conn_get(conn, "host")
        or conn_get(conn, "hostname")
        or conn_get(conn, "ip")
    )


def get_conn_port(conn):
    return (
        conn_get(conn, "port")
        or conn_get(conn, "db_port")
        or 5432
    )


def get_conn_dbname(conn):
    return (
        conn_get(conn, "database")
        or conn_get(conn, "dbname")
        or conn_get(conn, "db_name")
        or conn_get(conn, "database_name")
        or conn_get(conn, "db")
    )


def get_conn_user(conn):
    return (
        conn_get(conn, "username")
        or conn_get(conn, "user")
        or conn_get(conn, "login")
        or conn_get(conn, "db_user")
        or "gpadmin"
    )


def get_conn_password(conn):
    return (
        conn_get(conn, "password")
        or conn_get(conn, "passwd")
        or conn_get(conn, "db_password")
        or ""
    )


def open_psycopg2_connection_by_cfg(conn_cfg):
    host = get_conn_host(conn_cfg)
    port = get_conn_port(conn_cfg)
    dbname = get_conn_dbname(conn_cfg)
    user = get_conn_user(conn_cfg)
    password = get_conn_password(conn_cfg)

    if not host:
        raise Exception("Connection host is empty")

    if not dbname:
        raise Exception("Connection database/dbname is empty")

    return psycopg2.connect(
        host=host,
        port=int(port),
        dbname=dbname,
        user=user,
        password=password,
    )


def quote_ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def validate_identifier_with_dollar(name):
    """
    Разрешаем обычные имена колонок и имена с $, например date_change$.
    """
    return bool(re.match(r"^[A-Za-z_][A-Za-z0-9_$]*$", name or ""))


# имя, которое gpcopy разберёт без кавычек: только нижний регистр,
# цифры и подчёркивания
_PLAIN_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


def quote_ident_if_needed(name):
    """
    gpcopy читает имена по правилам SQL: без кавычек имя приводится к
    нижнему регистру, а пробел или точка ломают разбор. Поэтому всё, что
    не является простым именем, оборачиваем в двойные кавычки.
    Чистая функция.
    """
    text = "" if name is None else str(name)

    if _PLAIN_IDENT_RE.match(text):
        return text

    return '"' + text.replace('"', '""') + '"'


def gpcopy_full_name(*parts):
    """
    Полное имя для gpcopy: db.schema.table, каждая часть — при
    необходимости в кавычках. Чистая функция.
    """
    return ".".join(
        quote_ident_if_needed(p) for p in parts if p not in (None, "")
    )


def quote_table_for_include(schema_name, table_name):
    """
    gpcopy include-table-file обычно принимает schema.table.
    """
    return gpcopy_full_name(schema_name, table_name)


def get_item_value(item, key, default=None):
    if isinstance(item, dict):
        return item.get(key, default)

    try:
        return item[key]
    except Exception:
        return getattr(item, key, default)


def extract_error_lines(stdout_data, stderr_data, limit=12):
    """
    Строки с ошибками из вывода gpcopy — именно они объясняют падение.
    Лог за несколько часов огромный, поэтому в отчёт кладём выжимку.
    """
    found = []

    for chunk in (stderr_data, stdout_data):
        for line in (chunk or "").splitlines():
            stripped = line.strip()

            if not stripped:
                continue

            upper = stripped.upper()

            if "[ERROR]" in upper or "ERROR:" in upper or upper.startswith("ERROR"):
                if stripped not in found:
                    found.append(stripped)

    return found[-limit:]


_FINISHED_TABLE_RE = re.compile(
    r'Finished copying table\s+"(?P<db>[^"]+)"\."(?P<schema>[^"]+)"\."(?P<table>[^"]+)"'
)

# строка старта копирования таблицы (форматы разных версий gpcopy);
# проверяется только после Finished/Failed, чтобы их не перехватывать
_STARTED_TABLE_RE = re.compile(
    r'(?:Start\w*\s+copy\w*|Copy(?:ing)?)\s+(?:table\s+)?'
    r'"(?P<db>[^"]+)"\."(?P<schema>[^"]+)"\."(?P<table>[^"]+)"',
    re.IGNORECASE,
)

_WORKER_TAG_RE = re.compile(r"\[Worker\s+(?P<worker>\d+)\]")
_ERROR_DETAIL_RE = re.compile(r"ERROR:\s*(?P<err>.+)")


# строки лога, в которых обычно и лежит настоящая причина падения
_CAUSE_RE = re.compile(
    r"(ERROR|FATAL|PANIC|DETAIL|HINT|WARNING)\s*:"
    r"|permission denied"
    r"|does not exist"
    r"|no such file"
    r"|connection refused"
    r"|could not connect"
    r"|authentication failed"
    r"|out of memory"
    r"|disk (?:full|quota)"
    r"|gpcopy_helper"
    r"|failed to",
    re.IGNORECASE,
)

# обёртки gpcopy, которые сами по себе ничего не объясняют
_CAUSE_NOISE = (
    "error detail: command error message",
    "command error message:",
    "error: error detail:",
)

_LOG_PREFIX_RE = re.compile(r"^\d{8}:[\d:]+\s+\S+-\[[A-Z]+\]:-")


def extract_failure_cause(text, limit=6):
    """
    Достаёт из лога gpcopy строки с настоящей причиной падения: сообщения
    сегментов, DETAIL/HINT, отказ доступа и т.п. Пустые обёртки вида
    «Error Detail: command error message:» отбрасываются. Чистая функция.
    """
    found = []
    seen = set()

    for raw in (text or "").splitlines():
        line = raw.strip()

        if not line or not _CAUSE_RE.search(line):
            continue

        low = line.lower()

        if any(n in low for n in _CAUSE_NOISE):
            continue

        cut = _LOG_PREFIX_RE.sub("", line).strip().lstrip(": ").strip()

        if not cut or cut.lower() in seen:
            continue

        seen.add(cut.lower())
        found.append(cut)

    # интереснее всего последние сообщения — они ближе к месту падения
    return found[-limit:]


def parse_failed_table_errors(text):
    """
    Карта (schema, table) -> текст ошибки из лога gpcopy. Формат лога:
      [Worker N] Finished task ... with error:
      : ERROR: value "..." is out of range ... (SQLSTATE 22003)
      [Worker N] ... Failed to copy table "db"."sch"."tbl" => ...
    Детали ошибки идут без тега воркера — привязываем их к последнему
    воркеру, объявившему 'with error'.
    """
    errors = {}
    pending = {}
    last_worker = None

    for line in (text or "").splitlines():
        wm = _WORKER_TAG_RE.search(line)

        if wm and "with error" in line:
            last_worker = wm.group("worker")
            pending[last_worker] = ""
            continue

        failed = _FAILED_TABLE_RE.search(line)

        if failed:
            worker = wm.group("worker") if wm else last_worker
            err = (pending.get(worker) or "").strip()

            if err:
                key = (failed.group("schema"), failed.group("table"))
                errors.setdefault(key, err[:500])
            continue

        if last_worker is not None and not wm:
            em = _ERROR_DETAIL_RE.search(line)

            if em:
                pending[last_worker] = (
                    pending.get(last_worker, "") + " " + em.group("err").strip()
                ).strip()

    return errors


_PROGRESS_COUNTER_RE = re.compile(
    r"Progress:\s*\(\d+/\d+\)\s*DBs,\s*\((?P<done>\d+)/(?P<total>\d+)\)\s*tables done",
    re.IGNORECASE,
)


def parse_progress_counter(line):
    """
    "[Progress: (0/1) DBs, (5/5216) tables done]" -> (5, 5216).

    gpcopy разворачивает выбранные таблицы в тысячи партиций и в каждой
    строке лога сообщает, сколько из них уже готово — это и есть детальный
    live-процент, а не «дождались таблицу — дёрнули бар».
    """
    match = _PROGRESS_COUNTER_RE.search(line or "")

    if not match:
        return None

    return (int(match.group("done")), int(match.group("total")))


def parse_finished_tables(stdout_data):
    """
    {(schema, table)} — таблицы, которые gpcopy успел скопировать.

    Даже при падении команды часть таблиц обычно уже перенесена, а раньше
    мы помечали ошибкой все объекты задачи разом.
    """
    finished = set()

    for match in _FINISHED_TABLE_RE.finditer(stdout_data or ""):
        finished.add((match.group("schema"), match.group("table")))

    return finished


_FAILED_TABLE_RE = re.compile(
    r'Failed to copy table\s+"(?P<db>[^"]+)"\."(?P<schema>[^"]+)"\."(?P<table>[^"]+)"'
)

_SUMMARY_RE = re.compile(
    r"successfully copied\s+(?P<copied>\d+)\s+tables,\s+skipped\s+"
    r"(?P<skipped>\d+)\s+tables,\s+failed\s+(?P<failed>\d+)\s+tables",
    re.IGNORECASE,
)


def parse_failed_leaf_tables(text):
    """[(schema, table)] партиций, которые gpcopy отчитал как Failed to copy."""
    out = []
    seen = set()

    for match in _FAILED_TABLE_RE.finditer(text or ""):
        pair = (match.group("schema"), match.group("table"))
        if pair not in seen:
            seen.add(pair)
            out.append(pair)

    return out


def parse_gpcopy_summary(text):
    """{'copied': N, 'skipped': N, 'failed': N} из финальной сводки gpcopy."""
    match = _SUMMARY_RE.search(text or "")

    if not match:
        return None

    return {
        "copied": int(match.group("copied")),
        "skipped": int(match.group("skipped")),
        "failed": int(match.group("failed")),
    }


def _job_log_path(job_id):
    """Постоянный лог gpcopy-задачи — переживает рестарт приложения."""
    log_dir = os.path.join(tempfile.gettempdir(), "gpmanager_jobs")

    try:
        os.makedirs(log_dir, exist_ok=True)
    except Exception:
        log_dir = tempfile.gettempdir()

    return os.path.join(log_dir, "gpcopy_job_{}.log".format(int(job_id)))


def pid_alive(pid):
    """Жив ли процесс. Кроссплатформенно, без psutil."""
    if not pid:
        return False

    pid = int(pid)

    if os.name == "nt":
        import ctypes

        SYNCHRONIZE = 0x00100000
        handle = ctypes.windll.kernel32.OpenProcess(SYNCHRONIZE, 0, pid)

        if not handle:
            return False

        ctypes.windll.kernel32.CloseHandle(handle)
        return True

    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def terminate_pid(pid):
    """Мягко останавливает внешний процесс по PID."""
    import signal

    try:
        os.kill(int(pid), signal.SIGTERM)
    except Exception:
        pass


def is_gpcopy_success(rc, summary):
    """
    Успех задачи: код возврата 0, либо (после рестарта, когда rc неизвестен)
    финальная сводка gpcopy без упавших таблиц.
    """
    if rc == 0:
        return True

    if rc is None and summary and int(summary.get("failed") or 0) == 0:
        return True

    return False


def find_owner_item(leaf_schema, leaf_table, item_keys):
    """
    id элемента задачи, которому принадлежит партиция из лога gpcopy.
    item_keys: [(item_id, schema, table)]. Точное имя важнее префикса:
    сама таблица без партиций тоже приходит строкой Finished copying.
    """
    prefix_hit = None

    for item_id, schema, table in item_keys:
        if leaf_schema != schema:
            continue

        if leaf_table == table:
            return item_id

        if leaf_table.startswith(table + "_1_") and prefix_hit is None:
            prefix_hit = item_id

    return prefix_hit


def leaf_owner_keys(items, leaf_map):
    """
    Точные ключи атрибуции для партиций, ушедших в корень цели срезами:
    имя партиции источника — к строке корня. Префикс «<таблица>_1_» в
    find_owner_item ловит не всякую схему имён (бывает «_prt_»).
    """
    keys = []

    for item in items or []:
        pair = (get_item_value(item, "schema_name"),
                get_item_value(item, "table_name"))

        for leaf_schema, leaf_table in (leaf_map or {}).get(pair) or []:
            keys.append((get_item_value(item, "id"), leaf_schema, leaf_table))

    return keys


def owner_item_keys(items, targets=None):
    """
    Ключи для атрибуции партиций из лога — без пропущенных строк.

    find_owner_item сначала ищет точное имя. Если отдельная строка
    партиции осталась в списке, её прогресс прилип бы к пропущенной
    строке, а не к корню, через который партиция на самом деле льётся.

    targets — карта «источник -> цель». Строки задачи хранят имя
    источника, а gpcopy может написать в логе имя приёмника, поэтому
    для таблиц с картой добавляется второй ключ — по цели. Ключи
    источника идут первыми: при совпадении имён (обмен a.x <-> a.y)
    выигрывает таблица источника.
    """
    keys = [
        (
            get_item_value(item, "id"),
            get_item_value(item, "schema_name"),
            get_item_value(item, "table_name"),
        )
        for item in items
        if get_item_value(item, "status") != "skipped"
    ]

    if not targets:
        return keys

    dest_keys = []

    for item_id, schema, table in keys:
        if is_mapped(targets, schema, table):
            dst_schema, dst_table = target_of(targets, schema, table)
            dest_keys.append((item_id, dst_schema, dst_table))

    return keys + dest_keys


def item_owns_leaf(leaf_schema, leaf_table, item_schema, item_table,
                   targets=None, source_pairs=()):
    """
    Партиция/таблица из лога относится к строке задачи — по имени
    источника, а для таблицы с картой и по имени цели. Имя цели не
    перехватывает то, что по имени источника принадлежит другой строке
    задачи (source_pairs). Чистая функция.
    """
    if leaf_belongs_to_item(leaf_schema, leaf_table, item_schema, item_table):
        return True

    if not is_mapped(targets, item_schema, item_table):
        return False

    for schema, table in source_pairs or ():
        if (schema, table) == (item_schema, item_table):
            continue

        if leaf_belongs_to_item(leaf_schema, leaf_table, schema, table):
            return False

    dst_schema, dst_table = target_of(targets, item_schema, item_table)
    return leaf_belongs_to_item(leaf_schema, leaf_table, dst_schema, dst_table)


def leaf_source_name(leaf_schema, leaf_table, source_pairs, targets=None):
    """
    Имя из лога -> имя в источнике. Если gpcopy отчитался именем цели
    (или её партиции), возвращает соответствующее имя источника: по нему
    строится дозагрузка упавших. Чистая функция.
    """
    for schema, table in source_pairs or ():
        if leaf_belongs_to_item(leaf_schema, leaf_table, schema, table):
            return (leaf_schema, leaf_table)

    for schema, table in source_pairs or ():
        if not is_mapped(targets, schema, table):
            continue

        dst_schema, dst_table = target_of(targets, schema, table)

        if leaf_belongs_to_item(leaf_schema, leaf_table, dst_schema, dst_table):
            return (schema, table + leaf_table[len(dst_table):])

    return (leaf_schema, leaf_table)


def skip_covered_items(items, source_connection_id):
    """
    Оставляет в задаче только то, что gpcopy должен получить отдельной
    строкой. Партиции, чей корень тоже в задаче, и повторы помечаются
    пропущенными с объяснением.

    -> (оставшиеся items, {(schema, table): (schema, table) предка})
    """
    try:
        from modules.table_catalog import (
            drop_covered_partitions, fetch_partition_pairs,
        )
    except ImportError:
        from table_catalog import drop_covered_partitions, fetch_partition_pairs

    keys = [
        (get_item_value(i, "schema_name"), get_item_value(i, "table_name"))
        for i in items
    ]

    try:
        child_parent = fetch_partition_pairs(int(source_connection_id))
    except Exception as error:
        # без иерархии нельзя поручиться, что партиция не уйдёт дважды
        raise Exception(
            "Не удалось прочитать иерархию партиций источника: {}".format(error))

    kept_keys, covered = drop_covered_partitions(keys, child_parent)
    kept_set = set(kept_keys)
    kept = []
    taken = set()

    for item, key in zip(items, keys):
        if key in kept_set and key not in taken:
            taken.add(key)
            kept.append(item)
            continue

        if key in covered:
            reason = "Входит в {}.{} — копируется вместе с ней".format(
                covered[key][0], covered[key][1])
        else:
            reason = "Повтор в списке — копируется один раз"

        mark_item_skipped(get_item_value(item, "id"), reason)

    return kept, covered


RETRY_EXISTING_MODES = ("truncate", "drop", "skip_existing", "append")


def dedupe_failed_leaves(failed_leaves, finished=None):
    """
    Чистим список для дозагрузки. Чистая функция.

    gpcopy при обрыве отчитывается Failed и по родительской таблице, и по
    её отдельным партициям, а часть партиций к тому времени уже доехала.
    Если отдать список как есть, дозагрузка перельёт таблицы целиком —
    то есть сделает заново всё, что уже скопировано. Поэтому:
      * выкидываем то, что отчиталось как Finished;
      * если у таблицы есть упавшие партиции, льём именно их, а саму
        таблицу из списка убираем — иначе она пойдёт целиком.
    """
    done = set(tuple(p) for p in (finished or []))
    left = [tuple(p) for p in (failed_leaves or []) if tuple(p) not in done]

    def parent_of(schema, table):
        marker = table.find("_1_prt_")

        if marker < 0:
            marker = table.find("_1_def_")

        return (schema, table[:marker]) if marker > 0 else None

    # у каких таблиц есть упавшие партиции
    with_parts = set()

    for schema, table in left:
        parent = parent_of(schema, table)

        if parent:
            with_parts.add(parent)

    return [(schema, table) for schema, table in left
            if (schema, table) not in with_parts]


def build_stage_resume_config(config, kept):
    """
    Дозагрузка таблиц, чьи партиции шли через промежуточные таблицы:
    недоехавшие партиции — в те же промежуточные таблицы (--truncate
    действует только на них), затем перелив всех в цель. Чистая функция.
    """
    if not kept:
        raise ValueError("Сохранённых промежуточных таблиц нет")

    # у синхронизации партиций («Только общие колонки») на одну строку
    # задачи приходится по промежуточной на партицию — строка одна
    items = list(dict.fromkeys(tuple(m["item"]) for m in kept))
    keys = {"{}.{}".format(*pair) for pair in items}

    resume = {
        key: config[key]
        for key in ("source_connection_id", "dest_connection_id",
                    "gpcopy_path", "jobs", "on_segment_threshold",
                    "extra_args")
        if config.get(key) not in (None, "")
    }
    resume["tables"] = [{"schema": s, "table": t} for s, t in items]
    resume["targets"] = {k: v for k, v in (config.get("targets") or {}).items()
                         if k in keys}
    resume["stage_resume"] = kept
    resume["truncate"] = True

    return resume


def build_retry_config(config, failed_leaves, existing_mode="truncate",
                       exclude=None):
    """
    Конфиг новой задачи «дозагрузить упавшие»: перезаливка только
    упавших партиций/таблиц. Режим существующих таблиц выбирается
    пользователем (--truncate по умолчанию). Чистая функция.

    exclude — партиции, которые дозагружаются иначе (через промежуточные
    таблицы, build_stage_resume_config).
    """
    exclude = set(tuple(p) for p in (exclude or []))
    failed_leaves = [tuple(p) for p in failed_leaves or []
                     if tuple(p) not in exclude]

    if not failed_leaves:
        raise ValueError("Список упавших партиций пуст")

    existing_mode = (existing_mode or "truncate").strip()

    if existing_mode not in RETRY_EXISTING_MODES:
        raise ValueError(
            "Неизвестный режим существующих таблиц: {}".format(existing_mode)
        )

    mode = (config.get("mode") or config.get("copy_mode") or "").strip()

    if mode and mode != "full":
        # для date_filter truncate партиции стёр бы данные других дат
        raise ValueError(
            "Дозагрузка упавших доступна только для полного копирования"
        )

    leaves = dedupe_failed_leaves(
        failed_leaves, config.get("finished_leaves"))

    if not leaves:
        raise ValueError(
            "Все упавшие объекты уже скопированы — дозагружать нечего"
        )

    # Партиция таблицы с картой в дозагрузке ушла бы в одноимённую
    # партицию приёмника, а не в цель, — а с --truncate цель пришлось бы
    # чистить целиком. Такие таблицы перезапускаются обычным копированием.
    targets = config.get("targets") or {}
    mapped_roots = []

    for key in sorted(targets):
        src_schema, src_table = key.split(".", 1)

        if any(leaf_belongs_to_item(ls, lt, src_schema, src_table)
               for ls, lt in leaves):
            mapped_roots.append(key)

    if mapped_roots:
        raise ValueError(
            "Дозагрузка упавших недоступна для таблиц, которые грузятся в "
            "другую таблицу ({}) — перезапусти их копирование целиком".format(
                ", ".join(mapped_roots[:5]))
        )

    # Партиции названы не всегда по «_1_prt_» (бывает «_prt_»), и признак
    # выше их не узнаёт. Дозагрузка такой партиции ушла бы в одноимённую
    # таблицу приёмника с --truncate. Поэтому при карте дозагружаем только
    # то, что точно принадлежит таблице без карты.
    if targets:
        plain_items = []

        for t in (config.get("tables") or config.get("selected_tables")
                  or []):
            schema = t.get("schema") or t.get("schema_name")
            table = t.get("table") or t.get("table_name")

            if schema and table and not is_mapped(targets, schema, table):
                plain_items.append((schema, table))

        unknown = [
            "{}.{}".format(ls, lt) for ls, lt in leaves
            if not any(leaf_belongs_to_item(ls, lt, s, t)
                       for s, t in plain_items)
        ]

        if unknown:
            raise ValueError(
                "Не удалось определить, к какой таблице относятся упавшие "
                "партиции ({}) — у задачи есть загрузка в другую таблицу, и "
                "дозагрузка могла бы попасть в одноимённую таблицу приёмника. "
                "Перезапусти копирование целиком".format(
                    ", ".join(unknown[:5])))

    tables = [
        {"schema": schema, "table": table}
        for schema, table in leaves
    ]

    retry = dict(config)
    retry.pop("failed_leaves", None)
    retry.pop("mode", None)
    retry.pop("copy_mode", None)
    # остатки конфига синхронизации партиций: дозагрузка — обычное
    # полное копирование перечисленных партиций
    retry.pop("partitions", None)
    retry.pop("recompute", None)
    retry.pop("count_mode", None)
    # Из tables строки задачи создаёт create_job. У партиционной задачи там
    # лежат корневые таблицы, и дозагрузка получала их вдобавок к упавшим
    # партициям — то есть переливала все таблицы целиком вместо разницы.
    retry.pop("tables", None)
    # ни одна из оставшихся партиций не принадлежит таблице с картой
    retry.pop("targets", None)

    retry["selected_tables"] = tables
    retry["expanded_tables"] = tables

    # режим существующих таблиц — как выбрано в форме
    for flag in RETRY_EXISTING_MODES:
        retry[flag] = flag == existing_mode

    return retry


CONTINUE_STATUSES = ("cancelled", "interrupted", "failed")

# служебное прошлого прогона — продолжению не нужно и мешало бы
_CONTINUE_DROP_KEYS = (
    "failed_leaves", "finished_leaves", "stage_merges", "stage_kept",
    "lock_state", "smart_parent", "retry_of_job_id", "continue_of_job_id",
    "continued_by", "expanded_tables", "include_tables", "dest_tables",
)


def build_continue_config(config, items, finished=None, leaves_of=None):
    """
    «Продолжить с места остановки»: конфиг новой задачи только по тому,
    что не доехало. Готовые (done) строки не трогаем вовсе.

    finished — (schema, table), которые gpcopy отчитал Finished (из лога).
    Таблица, у которой часть партиций уже скопирована, заменяется
    недоехавшими партициями: leaves_of(schema, table) -> [(s, t)]. Не
    дробим таблицы с картой в другую цель и режим drop (он пересоздал бы
    каждую партицию отдельно) — такие идут целиком.

    Возвращает (config, [(schema, table)]); ValueError — продолжать нельзя.
    """
    mode = (config.get("mode") or config.get("copy_mode") or "").strip()

    if mode and mode != "full":
        raise ValueError(
            "Продолжение доступно только для полного копирования")

    if config.get("stage_kept"):
        raise ValueError(
            "У задачи сохранены промежуточные таблицы — используйте "
            "«Дозагрузить упавшие»: она дольёт их без повторного копирования")

    if config.get("stage_resume") or config.get("include_tables"):
        raise ValueError(
            "Эту задачу продолжить нельзя — перезапустите копирование")

    done = set(tuple(p) for p in (finished or []))
    targets = config.get("targets") or {}
    drop = to_bool(config.get("drop"), False)
    plans = []

    for item in items or []:
        if get_item_value(item, "status") == "done":
            continue

        schema = get_item_value(item, "schema_name")
        table = get_item_value(item, "table_name")

        if not schema or not table or (schema, table) in done:
            continue

        parts = None

        # Партиции — по каталогу источника, а не по имени: на GP7 они
        # называются как угодно (dm_stock_lot_prt_20230102), а не
        # <таблица>_1_prt_…, и таблица уходила в gpcopy целиком корнем
        if done and leaves_of is not None \
                and not is_mapped(targets, schema, table):
            try:
                leaves = [tuple(x) for x in leaves_of(schema, table)]
            except Exception:
                leaves = []   # не узнали партиции — таблица целиком

            if (leaves and leaves != [(schema, table)]
                    and any(p in done for p in leaves)):
                parts = leaves

        plans.append(((schema, table), parts))

    # «Пересоздать»: таблица с уже скопированными партициями в приёмнике
    # пересоздана — доливаем её остаток с очисткой, без повторного DROP.
    # Если хоть одна таблица ещё не начата, ей DROP нужен, а флаг у
    # gpcopy один на запуск — тогда всё целиком, как раньше.
    drop_done = bool(drop and plans and all(parts for _key, parts in plans))
    can_split = not drop or drop_done
    left = []

    for key, parts in plans:
        if parts and can_split:
            left.extend(p for p in parts if p not in done)
        else:
            left.append(key)

    left = list(dict.fromkeys(left))

    if not left:
        raise ValueError("Всё уже скопировано — продолжать нечего")

    keys = {"{}.{}".format(s, t) for s, t in left}
    cont = dict(config)

    for key in _CONTINUE_DROP_KEYS:
        cont.pop(key, None)

    tables = [{"schema": s, "table": t} for s, t in left]
    cont["tables"] = tables
    cont["selected_tables"] = tables
    cont["item_action"] = "GPCOPY CONTINUE"

    if drop_done:
        # структура уже пересоздана; недолитые партиции могли залиться
        # наполовину — очищаем их перед заливкой
        cont["drop"] = False
        cont["truncate"] = True

    if targets:
        cont["targets"] = {k: v for k, v in targets.items() if k in keys}

    return cont, left


def build_partition_continue_config(config, items, finished=None):
    """
    «Продолжить» синхронизацию партиций: только таблицы, что не доделаны.
    Есть план прошлого прогона (planned_leaves) — доливаем его остаток без
    пересчёта; нет — расхождение считается заново, но только по ним.
    Возвращает (config, [(schema, table)] корней). Чистая функция.
    """
    done = set(tuple(p) for p in (finished or []))
    roots = []
    done_roots = []

    for item in items or []:
        schema = get_item_value(item, "schema_name")
        table = get_item_value(item, "table_name")

        if not schema or not table:
            continue

        if get_item_value(item, "status") in ("done", "skipped"):
            done_roots.append((schema, table))
        elif (schema, table) not in roots:
            roots.append((schema, table))

    if not roots:
        raise ValueError("Всё уже скопировано — продолжать нечего")

    cont = dict(config)

    for key in _CONTINUE_DROP_KEYS + ("partitions", "planned_leaves",
                                      "continue_copied"):
        cont.pop(key, None)

    cont["tables"] = [{"schema": s, "table": t} for s, t in roots]
    planned = [tuple(p) for p in (config.get("planned_leaves") or [])]

    if planned:
        # партицию готовой таблицы не берём; имя не по «_1_prt_» —
        # лучше перелить, чем потерять
        rest = [p for p in planned
                if p not in done
                and not any(leaf_belongs_to_item(p[0], p[1], s, t)
                            for s, t in done_roots)]

        if not rest:
            raise ValueError("Всё уже скопировано — продолжать нечего")

        cont["partitions"] = [{"schema": s, "table": t} for s, t in rest]
        cont["recompute"] = False
        # для карточки: сколько партиций плана уже скопировано (с учётом
        # прошлых продолжений той же цепочки)
        try:
            before = int(config.get("continue_copied") or 0)
        except (TypeError, ValueError):
            before = 0
        cont["continue_copied"] = before + len(planned) - len(rest)
    else:
        cont["recompute"] = True

    return cont, roots


LIVE_JOB_STATUSES = ("queued", "pending", "running", "stopping")


def create_continue_job(job_id):
    """
    Заводит задачу-продолжение остановленной/упавшей gpcopy и возвращает
    (new_job_id, [(schema, table)]). Запуск — забота вызывающего.
    LookupError — задачи нет; ValueError — продолжать нельзя.
    """
    try:
        from job_manager import create_job
    except ImportError:
        from modules.job_manager import create_job

    job = get_job(int(job_id))

    if not job:
        raise LookupError("Задача не найдена")

    job_type = get_item_value(job, "job_type")

    if job_type not in ("gpcopy", "gpcopy_partition_diff"):
        raise ValueError(
            "Продолжение доступно для полного копирования и синхронизации "
            "партиций")

    status = get_item_value(job, "status")

    if status not in CONTINUE_STATUSES:
        raise ValueError(
            "Продолжить можно остановленную, прерванную или упавшую задачу "
            "(сейчас: {})".format(status))

    config = json.loads(get_item_value(job, "config_json") or "{}")

    # второе нажатие не должно завести параллельную копию того же
    prev = config.get("continued_by")

    if prev:
        prev_job = get_job(int(prev))

        if prev_job and get_item_value(prev_job, "status") in LIVE_JOB_STATUSES:
            raise ValueError(
                "Продолжение уже идёт: #{}".format(int(prev)))

    finished = set(tuple(p) for p in (config.get("finished_leaves") or []))
    finished |= parse_finished_tables(read_job_log(job_id))

    if job_type == "gpcopy_partition_diff":
        cont, left = build_partition_continue_config(
            config, get_job_items(int(job_id)), finished)
        cont["continue_of_job_id"] = int(job_id)
        new_id = create_job(job_type=job_type,
                            connection_id=get_item_value(job, "connection_id"),
                            config=cont)
        config["continued_by"] = new_id
        update_job_config(int(job_id), config)
        return new_id, left

    conn_box = {}

    def leaves_of(schema, table):
        if "conn" not in conn_box:
            source = get_connection_by_id(int(
                config.get("source_connection_id")
                or config.get("connection_id")))
            conn_box["conn"] = open_psycopg2_connection_by_cfg(source)

        try:
            from modules.gpcopy_partition import list_leaf_partitions
        except ImportError:
            from gpcopy_partition import list_leaf_partitions

        return list_leaf_partitions(conn_box["conn"], schema, table)

    try:
        cont, left = build_continue_config(
            config, get_job_items(int(job_id)), finished, leaves_of)
    finally:
        if conn_box.get("conn") is not None:
            try:
                conn_box["conn"].close()
            except Exception:
                pass

    cont["continue_of_job_id"] = int(job_id)
    new_id = create_job(job_type="gpcopy",
                        connection_id=get_item_value(job, "connection_id"),
                        config=cont)

    config["continued_by"] = new_id
    update_job_config(int(job_id), config)

    return new_id, left


def read_job_log(job_id):
    """Текст постоянного лога gpcopy-задачи ('' — нет файла)."""
    try:
        with open(_job_log_path(job_id), "r", encoding="utf-8",
                  errors="replace") as fh:
            return fh.read()
    except (OSError, IOError, ValueError):
        return ""


def leaf_belongs_to_item(leaf_schema, leaf_table, item_schema, item_table):
    """
    Партиция принадлежит выбранной таблице, если та же схема и имя —
    либо совпадает, либо это её партиция (<родитель>_1_prt…/_1_def…).
    """
    if leaf_schema != item_schema:
        return False

    if leaf_table == item_table:
        return True

    return leaf_table.startswith(item_table + "_1_")


def build_failure_report(command_text, rc, stdout_data, stderr_data,
                         stdout_tail_chars=6000, stderr_chars=4000):
    """
    Отчёт о падении gpcopy: сначала STDERR и строки с ошибками, затем ХВОСТ
    STDOUT. Раньше STDOUT шёл первым и на длинных логах вытеснял STDERR —
    настоящая причина падения не доходила до интерфейса.
    """
    stdout_data = stdout_data or ""
    stderr_data = stderr_data or ""

    stderr_text = stderr_data[-stderr_chars:] if stderr_data else "(пусто)"

    if len(stderr_data) > stderr_chars:
        stderr_text = "…\n" + stderr_text

    parts = [
        "Command:\n{}".format(command_text),
        "Return code: {}".format(rc),
        "STDERR:\n{}".format(stderr_text),
    ]

    error_lines = extract_error_lines(stdout_data, stderr_data)

    if error_lines:
        parts.append("Ошибки из лога:\n{}".format("\n".join(error_lines)))

    if stdout_data:
        tail = stdout_data[-stdout_tail_chars:]

        if len(stdout_data) > stdout_tail_chars:
            tail = "…\n" + tail

        parts.append("STDOUT (последние строки):\n{}".format(tail))

    return "\n\n".join(parts)


def safe_mark_job_failed(job_id, error_message):
    try:
        mark_job_failed(job_id, error_message)
    except TypeError:
        mark_job_failed(job_id)


def safe_mark_job_cancelled(job_id, error_message=None):
    try:
        mark_job_cancelled(job_id, error_message)
    except TypeError:
        mark_job_cancelled(job_id)


def safe_mark_item_failed(item_id, error_message=None, duration_seconds=None):
    try:
        mark_item_failed(
            item_id,
            error_message=error_message,
            duration_seconds=duration_seconds,
        )
    except TypeError:
        try:
            mark_item_failed(item_id, error_message)
        except TypeError:
            mark_item_failed(item_id)


def safe_mark_item_done(item_id, duration_seconds=None):
    try:
        mark_item_done(item_id, duration_seconds=duration_seconds)
    except TypeError:
        mark_item_done(item_id)


# ------------------------------------------------------------
# Date columns API
# ------------------------------------------------------------

def get_date_columns_for_table(connection_id, schema_name, table_name):
    connection = get_connection_by_id(int(connection_id))

    if not connection:
        raise Exception("Connection not found: {}".format(connection_id))

    sql = """
        SELECT
            column_name,
            data_type
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
          AND (
                data_type IN (
                    'date',
                    'timestamp without time zone',
                    'timestamp with time zone'
                )
                OR udt_name IN ('date', 'timestamp', 'timestamptz')
          )
        ORDER BY ordinal_position
    """

    conn = open_psycopg2_connection_by_cfg(connection)

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, (schema_name, table_name))
            rows = cur.fetchall()
    finally:
        conn.close()

    return [dict(row) for row in rows]


# ------------------------------------------------------------
# Include file for normal gpcopy
# ------------------------------------------------------------

def make_include_table_file(items, dbname=None):
    fd, path = tempfile.mkstemp(
        prefix="gpcopy_include_",
        suffix=".txt",
        text=True,
    )

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            for item in items:
                schema_name = (
                    get_item_value(item, "schema_name")
                    or get_item_value(item, "schema")
                )

                table_name = (
                    get_item_value(item, "table_name")
                    or get_item_value(item, "table")
                )

                if not schema_name or not table_name:
                    continue

                if dbname:
                    full_name = gpcopy_full_name(
                        dbname, schema_name, table_name)
                else:
                    full_name = gpcopy_full_name(schema_name, table_name)

                f.write(full_name + "\n")

        return path

    except Exception:
        try:
            os.remove(path)
        except Exception:
            pass
        raise


def build_full_include_json(items, source_db, dest_db, targets=None,
                            leaf_map=None):
    """
    include-table-json полного копирования: [{source, dest}] без "sql" —
    gpcopy копирует таблицу целиком. Нужен, когда хоть одна таблица задачи
    грузится в другую таблицу (карта targets): include-table-file имени
    приёмника не задаёт. Таблицы без карты идут в одноимённую.

    leaf_map — {(schema, table): [(leaf_schema, leaf_table)]} для
    секционированных таблиц с картой. Корень под другим именем gpcopy
    льёт партиция-в-партицию и сам выводит имена партиций цели — их может
    не быть: цель нарезана иначе (по дням вместо недель) или её партиции
    названы по-старому. Поэтому каждая партиция источника уходит срезом
    SELECT * прямо в корень цели, и строки раскладывает сама цель.
    Чистая функция.
    """
    entries = []
    leaf_map = leaf_map or {}

    for item in items:
        schema_name = (
            get_item_value(item, "schema_name")
            or get_item_value(item, "schema")
        )
        table_name = (
            get_item_value(item, "table_name")
            or get_item_value(item, "table")
        )

        if not schema_name or not table_name:
            continue

        leaves = leaf_map.get((schema_name, table_name))

        dst_schema, dst_table = target_of(targets, schema_name, table_name)

        if leaves:
            for leaf_schema, leaf_table in leaves:
                entries.append({
                    "source": gpcopy_full_name(source_db, leaf_schema,
                                               leaf_table),
                    "dest": gpcopy_full_name(dest_db, dst_schema, dst_table),
                    "sql": "SELECT * FROM {}.{}".format(
                        quote_ident(leaf_schema), quote_ident(leaf_table)),
                })
            continue

        entries.append({
            "source": gpcopy_full_name(source_db, schema_name, table_name),
            "dest": gpcopy_full_name(dest_db, dst_schema, dst_table),
        })

    if not entries:
        raise ValueError("Нет таблиц для gpcopy include-table-json")

    return entries


def make_include_table_json_file(items, source_db, dest_db, targets=None,
                                 leaf_map=None):
    entries = build_full_include_json(items, source_db, dest_db, targets,
                                      leaf_map)

    fd, path = tempfile.mkstemp(
        prefix="gpcopy_include_full_",
        suffix=".json",
        text=True,
    )

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(entries, f, ensure_ascii=False, indent=2)
    except Exception:
        try:
            os.remove(path)
        except Exception:
            pass
        raise

    return path


def _config_table_pair(tc):
    """(schema, table) источника из table_config задачи по датам."""
    src = tc.get("source") or ""
    parts = [p for p in str(src).split(".") if p]
    schema_name = (tc.get("schema") or tc.get("schema_name")
                   or (parts[-2] if len(parts) >= 2 else None))
    table_name = (tc.get("table") or tc.get("table_name")
                  or (parts[-1] if parts else None))

    return schema_name, table_name


def job_targets(config, pairs):
    """
    Карта targets задачи, проверенная заново на выборе этой задачи.
    Маршрут уже проверял её, но задачу может завести и расписание с
    сохранённым конфигом: имя цели уходит в DDL и аргументы gpcopy.
    ValueError — карта не годится.
    """
    raw = config.get("targets")

    if not raw:
        return {}

    return normalize_targets(
        raw,
        ["{}.{}".format(s, t) for s, t in pairs if s and t],
    )


def missing_dest_tables(dest_connection_id, pairs):
    """
    Каких (schema, table) нет в приёмнике. Только чтение каталога —
    превью окна для цели, которую задача ещё только создаст.
    """
    pairs = list(dict.fromkeys(pairs or []))

    if not pairs:
        return set()

    connection = get_connection_by_id(int(dest_connection_id))

    if not connection:
        raise Exception("Connection not found: {}".format(dest_connection_id))

    conn = open_psycopg2_connection_by_cfg(connection)
    missing = set()

    try:
        with conn.cursor() as cur:
            for schema_name, table_name in pairs:
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = %s AND c.relname = %s
                    """,
                    (schema_name, table_name),
                )

                if cur.fetchone() is None:
                    missing.add((schema_name, table_name))
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()

    return missing


def check_mapped_flags(config, targets):
    """
    Режим существующих таблиц для задачи gpcopy с картой targets.

    Цель с картой раннер создаёт заранее (пустой), поэтому для gpcopy она
    всегда «существует»:
      * --skip-existing пропустил бы её — gpcopy вернул бы 0, и строка
        задачи стала бы done без единой строки данных;
      * без truncate/drop/append gpcopy упал бы на существующей таблице.
    ValueError с текстом для человека; без карты — ничего не проверяет.
    """
    if not targets:
        return

    if (to_bool(config.get("skip_existing"), False)
            or "--skip-existing" in str(config.get("extra_args") or "")):
        raise ValueError(
            "Загрузка в другую таблицу несовместима с «пропускать "
            "существующие» (skip-existing): цель создаётся заранее, и gpcopy "
            "пропустил бы её без данных. Выбери truncate, drop или append")

    if not any(to_bool(config.get(flag), False)
               for flag in ("truncate", "drop", "append")):
        raise ValueError(
            "Для загрузки в другую таблицу выбери, что делать с "
            "существующей целью: truncate, drop или append")


def mapped_source_leaves(source_connection, targets, pairs):
    """
    Партиции источника у таблиц с картой: {(schema, table): [(schema,
    leaf)]} — только для секционированных. Только чтение источника.
    """
    mapped = [p for p in dict.fromkeys(pairs or []) if is_mapped(targets, *p)]

    if not mapped:
        return {}

    try:
        from modules.gpcopy_partition import list_leaf_partitions
    except ImportError:
        from gpcopy_partition import list_leaf_partitions

    conn = open_psycopg2_connection_by_cfg(source_connection)
    leaves = {}

    try:
        try:
            conn.set_session(readonly=True, autocommit=True)
        except Exception:
            pass

        for pair in mapped:
            found = list_leaf_partitions(conn, *pair)

            if found and found != [pair]:
                leaves[pair] = found
    finally:
        conn.close()

    return leaves


_ACTIVE_JOB_STATUSES = ("queued", "pending", "running", "stopping")


def _job_is_active(job_id):
    """
    Промежуточные таблицы задачи трогать нельзя: она идёт или сохранила
    скопированное для «Дозагрузить упавшие» (stage_kept).
    """
    try:
        job = get_job(int(job_id))
    except Exception:
        return True                   # не знаем — не трогаем

    if not job:
        return False

    if get_item_value(job, "status") in _ACTIVE_JOB_STATUSES:
        return True

    try:
        config = json.loads(get_item_value(job, "config_json") or "{}")
    except Exception:
        return True

    return bool(config.get("stage_kept"))


def stage_partitioned_targets(job_id, include_json_file, leaf_map, targets,
                              dest_db, truncate, source_connection,
                              dest_connection, create=True,
                              common_columns=False):
    """
    Переписывает include JSON: записи, идущие в корень цели секционированной
    таблицы, получают по своей промежуточной таблице (modules/gpcopy_stage).
    Ключи leaf_map — таблицы источника; так же через промежуточную идёт и
    обычная таблица, если она есть среди ключей («Только общие колонки»).
    create — сразу создать их в приёмнике. common_columns — в цель
    переливаются только общие колонки. -> merges для finalize.
    """
    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    roots = {}

    for pair in leaf_map:
        target = target_of(targets, *pair)
        roots[gpcopy_full_name(dest_db, *target)] = {
            "item": list(pair), "target": list(target), "truncate": truncate,
        }

        if common_columns:
            roots[gpcopy_full_name(dest_db, *target)]["common_columns"] = True

    with open(include_json_file, encoding="utf-8") as f:
        entries = json.load(f)

    entries, merges = gpcopy_stage.plan_stages(
        entries, roots, job_id,
        lambda schema, table: gpcopy_full_name(dest_db, schema, table))

    with open(include_json_file, "w", encoding="utf-8") as f:
        json.dump(entries, f, ensure_ascii=False, indent=2)

    if create and merges:
        create_job_stages(job_id, merges, source_connection, dest_connection)

    return merges


def create_job_stages(job_id, merges, source_connection, dest_connection):
    """
    Создать в приёмнике промежуточные таблицы задачи (и убрать остатки
    завершённых задач). Ошибка — созданное удаляется, исключение дальше.
    """
    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    src_conn = open_psycopg2_connection_by_cfg(source_connection)
    dst_conn = open_psycopg2_connection_by_cfg(dest_connection)

    try:
        try:
            src_conn.set_session(readonly=True, autocommit=True)
        except Exception:
            pass

        dst_conn.autocommit = True

        # остатки задач, чей процесс убили между копированием и
        # уборкой: идущие задачи (и эту) не трогаем, как и таблицы,
        # с которыми работает идущая дозагрузка (они j<исходная>_N)
        try:
            gpcopy_stage.sweep_stale_stages(
                dst_conn, _job_is_active, current_job_id=int(job_id),
                busy=gpcopy_stage.busy_stage_names(
                    list_stage_holder_jobs(), job_id))
        except Exception as e:
            print("[gpcopy_stage] уборка остатков не удалась: {}".format(e))

        gpcopy_stage.create_stages(src_conn, dst_conn, merges)
    except Exception:
        try:
            gpcopy_stage.drop_stages(dst_conn, merges)
        except Exception:
            pass
        raise
    finally:
        src_conn.close()
        dst_conn.close()


def common_columns_diff(source_connection, dest_connection, pairs):
    """
    «Только общие колонки»: какие пары (src_schema, src_table, dst_schema,
    dst_table) различаются набором колонок (modules/gpcopy_columns).
    Источник открывается только на чтение.
    """
    try:
        from modules.gpcopy_columns import differing_tables
    except ImportError:
        from gpcopy_columns import differing_tables

    if not pairs:
        return []

    src_conn = open_psycopg2_connection_by_cfg(source_connection)

    try:
        try:
            src_conn.set_session(readonly=True, autocommit=True)
        except Exception:
            pass

        dst_conn = open_psycopg2_connection_by_cfg(dest_connection)

        try:
            return differing_tables(src_conn, dst_conn, pairs)
        finally:
            try:
                dst_conn.rollback()
            except Exception:
                pass
            dst_conn.close()
    finally:
        src_conn.close()


def _route_common_columns_items(job_id, items, targets, leaf_map,
                                common_plain, source_connection,
                                dest_connection):
    """
    Полное копирование, «Только общие колонки»: сравнить колонки каждой
    таблицы с её целью. Отличающиеся секционированные — в leaf_map,
    обычные — в common_plain (оба меняются на месте). Таблица, которую
    так грузить нельзя (NOT NULL без DEFAULT только в цели, нет общих
    колонок), падает сразу без копирования. -> оставшиеся items.
    """
    try:
        from modules.gpcopy_columns import describe
        from modules.gpcopy_partition import list_leaf_partitions
    except ImportError:
        from gpcopy_columns import describe
        from gpcopy_partition import list_leaf_partitions

    pairs = [(get_item_value(i, "schema_name"), get_item_value(i, "table_name"))
             for i in items]
    diffs = common_columns_diff(
        source_connection, dest_connection,
        [pair + tuple(target_of(targets, *pair)) for pair in pairs])

    for diff in diffs:
        print("[gpcopy] колонки различаются, через промежуточную таблицу: "
              + describe(diff))

    conn_box = {}

    def leaves_of(schema, table):
        if (schema, table) in leaf_map:
            return leaf_map[(schema, table)]

        if "conn" not in conn_box:
            conn_box["conn"] = open_psycopg2_connection_by_cfg(
                source_connection)

            try:
                conn_box["conn"].set_session(readonly=True, autocommit=True)
            except Exception:
                pass

        return list_leaf_partitions(conn_box["conn"], schema, table)

    try:
        leaves, plain, errors = route_common_columns(diffs, leaves_of)
    finally:
        if conn_box.get("conn") is not None:
            try:
                conn_box["conn"].close()
            except Exception:
                pass

    leaf_map.update(leaves)
    common_plain.extend(p for p in plain if p not in common_plain)

    if not errors:
        return items

    kept = []

    for item in items:
        pair = (get_item_value(item, "schema_name"),
                get_item_value(item, "table_name"))

        if pair in errors:
            leaf_map.pop(pair, None)
            safe_mark_item_failed(get_item_value(item, "id"),
                                  error_message=errors[pair][:2000])
        else:
            kept.append(item)

    refresh_job_progress(job_id)

    if not kept:
        raise Exception("Ни одну таблицу нельзя загрузить только общими "
                        "колонками:\n{}".format("\n".join(errors.values())))

    return kept


def common_columns_enabled(config, mode, drop, skip_existing, dry_run):
    """
    Включена ли «Только общие колонки» для полного копирования. drop
    пересоздаёт цель по источнику, skip-existing её не трогает — им
    промежуточные таблицы не нужны. Чистая функция.
    """
    if not to_bool(config.get("common_columns"), False):
        return False

    if mode not in ("", "full") or config.get("stage_resume") or dry_run:
        return False

    extra = str(config.get("extra_args") or "")

    return not (drop or skip_existing or "--drop" in extra
                or "--skip-existing" in extra)


def route_common_columns(diffs, leaves_of):
    """
    Полное копирование, «Только общие колонки»: как пойдёт каждая таблица
    с отличающимися колонками. Чистая функция.

    diffs — из common_columns_diff; leaves_of(schema, table) -> партиции
    источника (или [сама таблица]).
    -> ({(s, t): [партиции]} секционированные — каждая партиция в свою
        промежуточную, перелив в корень цели;
        [(s, t)] обычные (и партиции, переданные строкой задачи) — одна
        промежуточная, перелив в цель;
        {(s, t): текст} — таблицы, которые копировать нельзя)
    """
    try:
        from modules.gpcopy_columns import refuse_reason
    except ImportError:
        from gpcopy_columns import refuse_reason

    leaves, plain, errors = {}, [], {}

    for diff in diffs or []:
        pair = tuple(diff["source"])
        reason = refuse_reason(diff)

        if reason:
            errors[pair] = reason
            continue

        found = [tuple(p) for p in (leaves_of(*pair) or [])]

        if found and found != [pair]:
            leaves[pair] = found
        else:
            plain.append(pair)

    return leaves, plain, errors


def drop_stages_quietly(config):
    """Остановка или авария: промежуточные таблицы задачи — удалить."""
    if not config or not config.get("stage_merges"):
        return

    try:
        finish_stage_merges(config, apply=False)
    except Exception:
        pass


def prepare_stage_resume(job_id, config, dest_connection):
    """
    Задача-дозагрузка: промежуточные таблицы должны быть на месте; в
    config["stage_merges"] — полный план перелива, gpcopy получает только
    недоехавшие партиции. -> путь include JSON или None, если gpcopy не
    нужен (всё доехало, осталось перелить).
    """
    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    merges, entries = gpcopy_stage.resume_plan(config.get("stage_resume"))

    conn = open_psycopg2_connection_by_cfg(dest_connection)

    try:
        missing = gpcopy_stage.missing_stage_tables(conn, merges)
    finally:
        conn.close()

    if missing:
        raise Exception(
            "Сохранённых промежуточных таблиц уже нет в приёмнике ({}) — "
            "перезапусти копирование целиком".format(
                ", ".join("{}.{}".format(*m) for m in missing[:3])))

    config["stage_merges"] = merges
    config.pop("stage_resume", None)
    update_job_config(job_id, config)

    if not entries:
        return None

    fd, path = tempfile.mkstemp(prefix="gpcopy_include_resume_",
                                suffix=".json", text=True)

    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(entries, f, ensure_ascii=False, indent=2)

    return path


def drop_kept_stages(config):
    """«Удалить промежуточные»: сохранённое для дозагрузки — удалить."""
    kept = config.get("stage_kept") or []

    if kept:
        finish_stage_merges(config, apply=False, merges=kept)

    config.pop("stage_kept", None)
    return len(kept)


def drop_job_stage_tables(job_id, config, holder_jobs):
    """
    «Удалить промежуточные» у завершённой задачи: в приёмнике удаляются
    её промежуточные таблицы (по номеру в имени и по её планам), кроме
    тех, что держат другие задачи (holder_jobs — идущие и сохранившие
    скопированное). Планы перелива из config убираются.
    -> (удалено, пропущено как занятые другими задачами, [ошибки]).
    """
    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    own = gpcopy_stage.stage_names_in_config(config)
    busy = gpcopy_stage.busy_stage_names(holder_jobs, job_id)

    dest_cfg = get_connection_by_id(int(
        config.get("dest_connection_id")
        or config.get("destination_connection_id")))
    conn = open_psycopg2_connection_by_cfg(dest_cfg)

    try:
        conn.autocommit = True
        existing = gpcopy_stage.list_stage_tables(conn)
        names = gpcopy_stage.job_stage_tables(existing, job_id, own, busy)
        skipped = len(gpcopy_stage.job_stage_tables(
            existing, job_id, own, set())) - len(names)
        dropped, errors = gpcopy_stage.drop_tables(conn, names)
    finally:
        conn.close()

    if not errors:
        for key in ("stage_kept", "stage_merges", "stage_resume"):
            config.pop(key, None)

    return dropped, skipped, errors


def keep_stages_after_failure(config, stdout_data):
    """
    gpcopy упал. Доехавшее не выбрасываем: у целей, где скопирована хоть
    одна партиция, промежуточные таблицы сохраняются (config["stage_kept"])
    и «Дозагрузить упавшие» догрузит только недоехавшие. Остальные
    удаляются. -> {(schema, table) источника: текст для строки задачи}.
    """
    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    merges = config.get("stage_merges") or []
    kept, dropped = gpcopy_stage.kept_after_failure(
        merges, parse_finished_tables(stdout_data))

    try:
        finish_stage_merges(config, apply=False, merges=dropped)
    except Exception:
        pass

    errors = {}

    for merge in dropped:
        errors[tuple(merge["item"])] = (
            "gpcopy завершился с ошибкой — данные в цель не перенесены, "
            "цель не изменена")

    for merge in kept:
        pending = merge["pending"]
        names = ", ".join(e["leaf"][1] or "?" for e in pending[:5])

        if len(pending) > 5:
            names += " …ещё {}".format(len(pending) - 5)

        errors[tuple(merge["item"])] = (
            "В промежуточные таблицы скопировано {} из {} партиций, не "
            "удалось {}: {}. В цель {}.{} ничего не перенесено, она не "
            "изменена. Скопированное сохранено: «Дозагрузить упавшие» "
            "догрузит только эти партиции и перельёт всё в цель; не нужно — "
            "«Удалить промежуточные».".format(
                len(merge["entries"]) - len(pending), len(merge["entries"]),
                len(pending), names, merge["target"][0], merge["target"][1]))

    if kept:
        config["stage_kept"] = kept
    else:
        config.pop("stage_kept", None)

    return errors


def finish_stage_merges(config, apply, merges=None):
    """
    Промежуточные таблицы задачи: apply=True — перелить в цели, затем
    удалить; False — только удалить (gpcopy упал или задачу остановили).
    merges — какие именно (по умолчанию все из config["stage_merges"]).
    -> {(schema, table) источника: ошибка}.
    """
    if merges is None:
        merges = config.get("stage_merges") or []

    if not merges:
        return {}

    try:
        from modules import gpcopy_stage
    except ImportError:
        import gpcopy_stage

    dest_cfg = get_connection_by_id(int(
        config.get("dest_connection_id")
        or config.get("destination_connection_id")))
    conn = open_psycopg2_connection_by_cfg(dest_cfg)
    errors = {}

    try:
        if apply:
            errors = gpcopy_stage.apply_merges(conn, merges)
    finally:
        try:
            gpcopy_stage.drop_stages(conn, merges)
        finally:
            conn.close()

    return errors


def prepare_mapped_targets(source_connection_id, dest_connection_id,
                           targets, pairs):
    """
    Для таблиц с картой цель должна быть в приёмнике до gpcopy: нет —
    создаём по структуре источника. -> {(schema, table): ошибка}.
    """
    if not targets:
        return {}

    try:
        from modules.ddl_check import ensure_mapped_targets
    except ImportError:
        from ddl_check import ensure_mapped_targets

    return ensure_mapped_targets(
        source_connection_id, dest_connection_id, targets, pairs)


# ------------------------------------------------------------
# Include JSON for gpcopy by date
# ------------------------------------------------------------

# Границы окна попадают в SQL строкой: gpcopy принимает срез только
# готовым текстом запроса, связать их параметрами там негде. Поэтому
# формат проверяем до склейки.
_WINDOW_BOUND_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2})?)?$"
)


def validate_window_bound(value, label="date"):
    """
    Граница окна: YYYY-MM-DD или YYYY-MM-DD HH:MM[:SS]. Ровно эти два
    формата отдаёт resolve_date_window, их же даёт <input type="date">.
    Чистая функция.
    """
    text = "" if value is None else str(value).strip()

    if not _WINDOW_BOUND_RE.match(text):
        raise ValueError(
            "Некорректная граница окна {}: {!r} — "
            "ожидается YYYY-MM-DD или YYYY-MM-DD HH:MM:SS".format(label, value)
        )

    return text


def build_date_slice_sql(schema_name, table_name, date_column, date_from, date_to):
    """SELECT-срез по дате для одной таблицы (идентификаторы экранируем)."""
    column = quote_ident(date_column)

    return (
        "SELECT * FROM {table} WHERE {column} >= '{date_from}' "
        "AND {column} < '{date_to}'"
    ).format(
        table="{}.{}".format(quote_ident(schema_name), quote_ident(table_name)),
        column=column,
        date_from=validate_window_bound(date_from, "date_from"),
        date_to=validate_window_bound(date_to, "date_to"),
    )


# ------------------------------------------------------------
# Окно с очисткой: DELETE диапазона в приёмнике перед вставкой
# ------------------------------------------------------------

def build_window_where(date_column):
    """
    Условие окна с плейсхолдерами. Полуинтервал [from, to) — тот же, что
    у среза источника: иначе строка на границе либо потеряется, либо
    задвоится. Чистая функция.
    """
    if not validate_identifier_with_dollar(date_column):
        raise ValueError("Некорректная колонка даты: {}".format(date_column))

    column = quote_ident(date_column)
    return "{col} >= %s AND {col} < %s".format(col=column)


def build_window_delete_sql(schema_name, table_name, date_column):
    """
    DELETE диапазона в приёмнике. В отличие от среза источника, здесь
    границы уходят параметрами — этот запрос выполняем мы сами, склеивать
    их в текст незачем. Чистая функция.
    """
    return "DELETE FROM {}.{} WHERE {}".format(
        quote_ident(schema_name),
        quote_ident(table_name),
        build_window_where(date_column),
    )


def build_window_count_sql(schema_name, table_name, date_column):
    """Сколько строк попадёт под очистку — для превью. Чистая функция."""
    return "SELECT count(*) FROM {}.{} WHERE {}".format(
        quote_ident(schema_name),
        quote_ident(table_name),
        build_window_where(date_column),
    )


def window_targets(table_configs):
    """
    (схема, таблица, колонка) приёмника для каждой таблицы задания.

    Чистим именно приёмник, поэтому имя берём из dest, если оно задано:
    перенос может идти в другую схему. Чистая функция.
    """
    out = []

    for item in table_configs or []:
        date_column = item.get("date_column")

        if not date_column:
            raise ValueError(
                "Нет колонки даты для {}".format(
                    item.get("source") or item.get("table") or "?")
            )

        dest = item.get("dest") or item.get("source") or ""
        parts = [p for p in str(dest).split(".") if p]

        if len(parts) >= 2:
            schema_name, table_name = parts[-2], parts[-1]
        else:
            schema_name = item.get("schema")
            table_name = item.get("table")

        if not schema_name or not table_name:
            raise ValueError("Не разобрано имя приёмника: {!r}".format(dest))

        out.append((schema_name, table_name, date_column))

    return out


def clear_window_in_dest(dest_connection_id, table_configs,
                         date_from, date_to, dry_run=False):
    """
    Удаляет диапазон дат в приёмнике перед загрузкой того же диапазона.

    Это то, чем стратегия «окно с очисткой» гарантирует отсутствие дублей:
    повторный запуск сначала снимает ранее загруженное окно, а потом
    вставляет его заново, поэтому даёт тот же результат, что и первый.

    Все таблицы чистятся ОДНОЙ транзакцией: иначе падение на пятой из
    десяти оставило бы четыре таблицы с дырой в данных и шесть нетронутыми,
    то есть приёмник в состоянии, которого не бывает ни до, ни после
    задания. Возвращает [(схема, таблица, сколько строк)].

    dry_run считает строки и откатывается — ничего не удаляя.
    """
    targets = window_targets(table_configs)

    if not targets:
        raise ValueError("Список таблиц для очистки окна пуст")

    bounds = (
        validate_window_bound(date_from, "date_from"),
        validate_window_bound(date_to, "date_to"),
    )

    if bounds[0] >= bounds[1]:
        raise ValueError(
            "Пустое окно: from={} >= to={}".format(*bounds)
        )

    connection = get_connection_by_id(int(dest_connection_id))

    if not connection:
        raise Exception("Connection not found: {}".format(dest_connection_id))

    conn = open_psycopg2_connection_by_cfg(connection)
    conn.autocommit = False

    report = []

    try:
        with conn.cursor() as cur:
            for schema_name, table_name, date_column in targets:
                if dry_run:
                    cur.execute(
                        build_window_count_sql(
                            schema_name, table_name, date_column),
                        bounds,
                    )
                    affected = int((cur.fetchone() or [0])[0])
                else:
                    cur.execute(
                        build_window_delete_sql(
                            schema_name, table_name, date_column),
                        bounds,
                    )
                    affected = int(cur.rowcount or 0)

                report.append((schema_name, table_name, affected))

        if dry_run:
            conn.rollback()
        else:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return report


def expand_date_entries_to_leaves(entries, leaves_by_key, date_from, date_to):
    """
    Разворачивает партиционированные таблицы в leaf-партиции.

    gpcopy отказывается применять SQL-выражение к родительской
    партиционированной таблице ("Don't support partition table ... with SQL
    statement"), поэтому для каждой leaf-партиции отдаём отдельный срез —
    leaf это обычная таблица, ограничение на неё не распространяется.

    entries: [{schema, table, dest_schema, dest_table, date_column, sql}]
    leaves_by_key: {(schema, table): [(leaf_schema, leaf_table), ...]}

    Таблица с картой targets (entry["dest_is_root"]) грузится в цель под
    другим именем: одноимённых партиций там нет, цель создаётся обычной
    таблицей. Поэтому срез каждой партиции источника идёт в корень цели,
    а не в партицию с именем источника.
    """
    expanded = []

    for entry in entries:
        key = (entry["schema"], entry["table"])
        leaves = [tuple(leaf) for leaf in (leaves_by_key.get(key) or [])]

        # непартиционированная таблица: leaf-запрос возвращает её саму
        # (или мы просто не знаем структуру) — оставляем как есть
        if not leaves or leaves == [key]:
            expanded.append(entry)
            continue

        if not entry.get("date_column"):
            raise ValueError(
                "Таблица {}.{} партиционирована: для среза по датам нужна "
                "колонка даты, чтобы построить запрос по каждой партиции".format(
                    entry["schema"], entry["table"]
                )
            )

        for leaf_schema, leaf_table in leaves:
            if entry.get("dest_is_root"):
                dest_schema = entry["dest_schema"]
                dest_table = entry["dest_table"]
            else:
                # партиции живут в той же схеме, что и родитель
                dest_schema = (
                    entry["dest_schema"]
                    if leaf_schema == entry["schema"]
                    else leaf_schema
                )
                dest_table = leaf_table

            leaf_entry = {
                "schema": leaf_schema,
                "table": leaf_table,
                "dest_schema": dest_schema,
                "dest_table": dest_table,
                "date_column": entry["date_column"],
                "sql": build_date_slice_sql(
                    leaf_schema, leaf_table,
                    entry["date_column"], date_from, date_to,
                ),
            }

            if entry.get("dest_is_root"):
                leaf_entry["dest_is_root"] = True

            expanded.append(leaf_entry)

    return expanded


def check_shared_dest(entries, config):
    """
    Несколько срезов в одну цель (партиции таблицы с картой) — это
    нормально для append: каждый дописывает своё. С --truncate/--drop
    каждый срез очистил бы цель заново и оставил только последний.
    Чистая функция; ValueError — такую задачу запускать нельзя.
    """
    if not (to_bool(config.get("truncate"), False)
            or to_bool(config.get("drop"), False)):
        return

    seen = {}

    for entry in entries:
        # без карты срезы идут в одноимённые партиции — как и раньше
        if not entry.get("dest_is_root"):
            continue

        key = (entry["dest_schema"], entry["dest_table"])
        seen[key] = seen.get(key, 0) + 1

    shared = sorted(k for k, n in seen.items() if n > 1)

    if shared:
        raise ValueError(
            "Партиции {} грузятся в одну цель — с truncate/drop каждая "
            "очистила бы её заново. Для таблиц с другой целью выбери "
            "append или окно с очисткой".format(
                ", ".join("{}.{}".format(*k) for k in shared[:5]))
        )


_RANGE_BOUND_RE = re.compile(
    r"FOR\s+VALUES\s+FROM\s+\((?P<lo>.+?)\)\s+TO\s+\((?P<hi>.+?)\)\s*$",
    re.IGNORECASE | re.DOTALL,
)


def parse_range_bound(bound_text):
    """
    "FOR VALUES FROM ('2025-01-02') TO ('2025-01-03')" -> ('2025-01-02', '2025-01-03').

    None — если это DEFAULT-партиция, составной ключ или незнакомый формат:
    такие партиции при отсечении оставляем (безопасный вариант).
    """
    text = (bound_text or "").strip()

    if not text or text.upper() == "DEFAULT":
        return None

    match = _RANGE_BOUND_RE.search(text)

    if not match:
        return None

    def one_value(raw):
        raw = raw.strip()

        # составной ключ партиционирования — не наш случай
        if "," in raw:
            return None

        if raw.upper() == "MINVALUE":
            return ""          # меньше любой строки
        if raw.upper() == "MAXVALUE":
            return None        # бесконечность — обрабатываем отдельно

        if len(raw) >= 2 and raw[0] == "'" and raw[-1] == "'":
            return raw[1:-1].replace("''", "'")

        return None

    lo = one_value(match.group("lo"))
    hi_raw = match.group("hi").strip()
    hi = one_value(hi_raw)

    if lo is None and match.group("lo").strip().upper() != "MINVALUE":
        return None

    if hi is None and hi_raw.upper() != "MAXVALUE":
        return None

    return (lo, hi)


def range_overlaps(part_from, part_to, date_from, date_to):
    """
    Пересекается ли [part_from, part_to) с запрошенным [date_from, date_to).
    part_to=None означает MAXVALUE. Даты в ISO — сравниваем как строки.
    """
    if part_to is not None and part_to <= date_from:
        return False

    if part_from is not None and part_from >= date_to:
        return False

    return True


def select_partitions_by_bounds(children, date_from, date_to):
    """
    children: [(name, bound_text)] — прямые партиции таблицы.
    Возвращает имена партиций, попадающих в диапазон (DEFAULT и партиции
    с непонятной границей оставляем всегда).
    """
    keep = []

    for name, bound_text in children:
        bounds = parse_range_bound(bound_text)

        if bounds is None:
            keep.append(name)
            continue

        part_from, part_to = bounds

        if range_overlaps(part_from, part_to, date_from, date_to):
            keep.append(name)

    return keep


def prune_leaves_by_bounds(conn, schema_name, table_name, date_column,
                           date_from, date_to):
    """
    Leaf-партиции, попадающие в диапазон дат, по границам из каталога.
    None — если отсечь нельзя (не RANGE по этой колонке / нет партиций):
    тогда вызывающий берёт все leaf-партиции.

    Планировщик GP7 здесь не помогает: он использует Dynamic Seq Scan и
    отбирает партиции во время выполнения, поэтому в плане стоит родитель.
    """
    try:
        from modules.gpcopy_partition import list_leaf_partitions
    except ImportError:
        from gpcopy_partition import list_leaf_partitions

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_get_partkeydef(c.oid)
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relname = %s
                """,
                (schema_name, table_name),
            )
            row = cur.fetchone()
            keydef = (row[0] if row else "") or ""

            # отсекаем только RANGE по одной колонке — той же, что в фильтре
            match = re.match(r"^RANGE\s+\((.+)\)$", keydef.strip(), re.IGNORECASE)

            if not match:
                return None

            key_column = match.group(1).strip().strip('"')

            if key_column.lower() != str(date_column).strip().strip('"').lower():
                return None

            cur.execute(
                """
                SELECT c.relname, n.nspname, pg_get_expr(c.relpartbound, c.oid)
                FROM pg_class c
                JOIN pg_inherits i ON i.inhrelid = c.oid
                JOIN pg_class p ON p.oid = i.inhparent
                JOIN pg_namespace pn ON pn.oid = p.relnamespace
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE pn.nspname = %s AND p.relname = %s
                """,
                (schema_name, table_name),
            )
            rows = cur.fetchall()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return None

    if not rows:
        return None

    schema_by_name = {r[0]: r[1] for r in rows}
    keep = select_partitions_by_bounds([(r[0], r[2]) for r in rows], date_from, date_to)

    if not keep:
        return None

    # партиция может быть сама партиционирована (подпартиции) — разворачиваем
    leaves = []

    for name in keep:
        leaves.extend(list_leaf_partitions(conn, schema_by_name[name], name))

    return leaves or None


def fetch_leaves_by_key(source_connection, entries, date_from="", date_to=""):
    """{(schema, table): [(leaf_schema, leaf_table), ...]} для списка entries."""
    try:
        from modules.gpcopy_partition import list_leaf_partitions
    except ImportError:
        from gpcopy_partition import list_leaf_partitions

    leaves_by_key = {}
    conn = open_psycopg2_connection_by_cfg(source_connection)

    try:
        for entry in entries:
            key = (entry["schema"], entry["table"])

            if key in leaves_by_key:
                continue

            leaves = list_leaf_partitions(conn, key[0], key[1])

            # для партиционированной таблицы отсекаем партиции вне
            # диапазона дат — иначе gpcopy прочитал бы их все
            if entry.get("date_column") and date_from and date_to \
                    and leaves and leaves != [key]:
                pruned = prune_leaves_by_bounds(
                    conn, key[0], key[1], entry["date_column"],
                    date_from, date_to,
                )
                if pruned:
                    leaves = pruned

            leaves_by_key[key] = leaves
    finally:
        try:
            conn.close()
        except Exception:
            pass

    return leaves_by_key


def build_gpcopy_date_include_json_preview(config):
    source_connection_id = (
        config.get("source_connection_id")
        or config.get("connection_id")
    )

    dest_connection_id = (
        config.get("dest_connection_id")
        or config.get("destination_connection_id")
    )

    if not source_connection_id:
        raise ValueError("source_connection_id is required")

    if not dest_connection_id:
        raise ValueError("dest_connection_id/destination_connection_id is required")

    source_connection = get_connection_by_id(int(source_connection_id))
    dest_connection = get_connection_by_id(int(dest_connection_id))

    if not source_connection:
        raise ValueError("Source connection not found: {}".format(source_connection_id))

    if not dest_connection:
        raise ValueError("Destination connection not found: {}".format(dest_connection_id))

    source_dbname = get_conn_dbname(source_connection)
    dest_dbname = get_conn_dbname(dest_connection)

    if not source_dbname:
        raise ValueError("Source database/dbname is empty")

    if not dest_dbname:
        raise ValueError("Destination database/dbname is empty")

    # Готовые пер-табличные срезы (конвейер /gpcopy: у каждой таблицы своя
    # date-колонка и свой SQL) — используем их как есть, только дополняем
    # имена до трёхчастных db.schema.table.
    table_configs = config.get("table_configs") or []

    # карта «источник -> цель» (modules/sync_targets.py); без неё всё как
    # раньше. Превью зовут и с сырой картой из запроса — проверяем здесь же.
    sliced = bool(table_configs) and any(tc.get("sql") for tc in table_configs)
    targets = {}

    if config.get("targets"):
        if sliced:
            selection = [
                "{}.{}".format(*pair)
                for pair in (_config_table_pair(tc) for tc in table_configs)
                if pair[0] and pair[1]
            ]
        else:
            selection = config.get("selected_tables") or []

        targets = normalize_targets(config.get("targets"), selection)

    if sliced:
        entries = []

        for tc in table_configs:
            if not tc.get("sql"):
                continue

            src = tc.get("source") or ""
            schema_name = tc.get("schema") or tc.get("schema_name") or src.split(".")[0]
            table_name = tc.get("table") or tc.get("table_name") or src.split(".")[-1]

            dest = tc.get("dest") or tc.get("target") or ""
            dest_schema = dest.split(".")[0] if "." in dest else schema_name
            dest_table = dest.split(".")[-1] if dest else table_name

            entry = {
                "schema": schema_name,
                "table": table_name,
                "dest_schema": dest_schema,
                "dest_table": dest_table,
                "date_column": tc.get("date_column"),
                "sql": tc["sql"],
            }

            if is_mapped(targets, schema_name, table_name):
                entry["dest_schema"], entry["dest_table"] = target_of(
                    targets, schema_name, table_name)
                entry["dest_is_root"] = True

            entries.append(entry)

        if not entries:
            raise ValueError("table_configs без SQL — нечего копировать")

        # Партиционированные таблицы разворачиваем в leaf-партиции:
        # gpcopy не принимает SQL-срез для родительской таблицы.
        cfg_date_from = (config.get("date_from") or "").strip()
        cfg_date_to = (config.get("date_to") or "").strip()

        entries = expand_date_entries_to_leaves(
            entries,
            fetch_leaves_by_key(
                source_connection, entries, cfg_date_from, cfg_date_to
            ),
            cfg_date_from,
            cfg_date_to,
        )

        check_shared_dest(entries, config)

        return [
            {
                "source": gpcopy_full_name(
                    source_dbname, entry["schema"], entry["table"]
                ),
                "dest": gpcopy_full_name(
                    dest_dbname, entry["dest_schema"], entry["dest_table"]
                ),
                "sql": entry["sql"],
            }
            for entry in entries
        ]

    selected_tables = config.get("selected_tables") or []
    target_schema = (config.get("target_schema") or "").strip()

    date_filter_column = (config.get("date_filter_column") or "").strip()
    date_from = (config.get("date_from") or "").strip()
    date_to = (config.get("date_to") or "").strip()

    if not selected_tables:
        raise ValueError("Не выбраны таблицы")

    if not date_filter_column:
        raise ValueError("date_filter_column обязателен")

    if not validate_identifier_with_dollar(date_filter_column):
        raise ValueError("Некорректная колонка даты: {}".format(date_filter_column))

    if not date_from or not date_to:
        raise ValueError("date_from и date_to обязательны")

    entries = []
    seen = set()

    for table_item in selected_tables:
        schema_name = (
            table_item.get("schema")
            or table_item.get("schema_name")
        )
        table_name = (
            table_item.get("table")
            or table_item.get("table_name")
        )

        if not schema_name or not table_name:
            continue

        key = (schema_name, table_name)

        if key in seen:
            continue

        seen.add(key)

        entry = {
            "schema": schema_name,
            "table": table_name,
            "dest_schema": target_schema or schema_name,
            "dest_table": table_name,
            "date_column": date_filter_column,
            "sql": build_date_slice_sql(
                schema_name, table_name, date_filter_column, date_from, date_to
            ),
        }

        if is_mapped(targets, schema_name, table_name):
            entry["dest_schema"], entry["dest_table"] = target_of(
                targets, schema_name, table_name)
            entry["dest_is_root"] = True

        entries.append(entry)

    if not entries:
        raise ValueError("Нет таблиц для gpcopy include-table-json")

    # партиционированные таблицы — по одному срезу на leaf-партицию
    entries = expand_date_entries_to_leaves(
        entries,
        fetch_leaves_by_key(source_connection, entries, date_from, date_to),
        date_from,
        date_to,
    )

    check_shared_dest(entries, config)

    # Формат, который у тебя уже сработал:
    # source: adb.schema.table
    # dest:   adb.schema.table
    return [
        {
            "source": gpcopy_full_name(
                source_dbname, entry["schema"], entry["table"]
            ),
            "dest": gpcopy_full_name(
                dest_dbname, entry["dest_schema"], entry["dest_table"]
            ),
            "sql": entry["sql"],
        }
        for entry in entries
    ]


def build_gpcopy_date_include_json_file(config):
    items = build_gpcopy_date_include_json_preview(config)

    fd, path = tempfile.mkstemp(
        prefix="gpcopy_include_date_",
        suffix=".json",
        text=True,
    )

    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False, indent=2)

    return path


# ------------------------------------------------------------
# Command builder
# ------------------------------------------------------------

def build_gpcopy_command(
    gpcopy_path,
    source_host,
    dest_host,
    source_port=None,
    dest_port=None,
    source_user=None,
    dest_user=None,
    include_json_file=None,
    include_tables_file=None,
    include_tables=None,
    dest_tables=None,
    jobs=4,
    on_segment_threshold=-1,
    append=False,
    truncate=False,
    drop=False,
    skip_existing=False,
    no_ownership=True,
    analyze=False,
    dry_run=False,
    extra_args=None,
    dest_mapping_file=None,
    rpc_port=None,
):
    cmd = [
        gpcopy_path,
        "--source-host",
        str(source_host),
        "--dest-host",
        str(dest_host),
    ]

    if source_port:
        cmd.extend(["--source-port", str(source_port)])

    if dest_port:
        cmd.extend(["--dest-port", str(dest_port)])

    # В твоей версии gpcopy есть --dest-user, но source-user может отсутствовать.
    # Поэтому source_user не добавляем, чтобы не получить unknown flag.
    if dest_user:
        cmd.extend(["--dest-user", str(dest_user)])

    # сегменты приёмника по основным IP, а не по адресам интерконнекта
    # (modules/gpcopy_ip_map.py). Если флаг уже задан в доп. аргументах
    # вручную, второй раз его не добавляем.
    if dest_mapping_file and "--dest-mapping-file" not in str(extra_args or ""):
        cmd.extend(["--dest-mapping-file", str(dest_mapping_file)])

    # свой RPC-порт на каждый запуск: два gpcopy на одном хосте иначе
    # дерутся за 7667 (modules/gpcopy_ports.py). Заданный руками в доп.
    # аргументах — главнее
    if rpc_port and "--rpc-port" not in str(extra_args or ""):
        cmd.extend(["--rpc-port", str(int(rpc_port))])

    copy_mode_count = 0

    if include_json_file:
        cmd.extend(["--include-table-json", str(include_json_file)])
        copy_mode_count += 1

    if include_tables_file:
        cmd.extend(["--include-table-file", str(include_tables_file)])
        copy_mode_count += 1

    if include_tables:
        if isinstance(include_tables, list):
            include_tables_value = ",".join(include_tables)
        else:
            include_tables_value = str(include_tables)

        cmd.extend(["--include-table", include_tables_value])
        copy_mode_count += 1

    if copy_mode_count == 0:
        raise Exception("No gpcopy copy mode selected: include_json_file/include_tables_file/include_tables is empty")

    if copy_mode_count > 1:
        raise Exception("Only one gpcopy copy mode is allowed")

    if dest_tables:
        if isinstance(dest_tables, list):
            dest_tables_value = ",".join(dest_tables)
        else:
            dest_tables_value = str(dest_tables)

        cmd.extend(["--dest-table", dest_tables_value])

    if jobs:
        cmd.extend(["--jobs", str(jobs)])

    if on_segment_threshold is not None:
        cmd.extend(["--on-segment-threshold", str(on_segment_threshold)])

    if append:
        cmd.append("--append")

    if truncate:
        cmd.append("--truncate")

    if drop:
        cmd.append("--drop")

    if skip_existing:
        cmd.append("--skip-existing")

    if no_ownership:
        cmd.append("--no-ownership")

    if analyze:
        cmd.append("--analyze")

    if dry_run:
        cmd.append("--dry-run")

    if extra_args:
        if isinstance(extra_args, list):
            cmd.extend(extra_args)
        else:
            cmd.extend(str(extra_args).split())

    return cmd


# ------------------------------------------------------------
# Main job runner
# ------------------------------------------------------------
def sql_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'

def to_bool(value, default=False):
    if value is None:
        return default

    if isinstance(value, bool):
        return value

    if isinstance(value, int):
        return value != 0

    value = str(value).strip().lower()

    if value in ("1", "true", "yes", "y", "on"):
        return True

    if value in ("0", "false", "no", "n", "off", ""):
        return False

    return default

def build_include_json_for_date(source_db, dest_db, table_configs):
    result = []

    for item in table_configs:
        source_schema = item["source_schema"]
        source_table = item["source_table"]
        target_schema = item.get("target_schema") or source_schema
        target_table = item.get("target_table") or source_table

        date_column = item["date_column"]
        date_from = item["date_from"]
        date_to = item["date_to"]

        source_full = f"{source_db}.{source_schema}.{source_table}"
        dest_full = f"{dest_db}.{target_schema}.{target_table}"

        sql = (
            f"SELECT * FROM {quote_ident(source_schema)}.{quote_ident(source_table)} "
            f"WHERE {quote_ident(date_column)} >= {sql_literal(date_from)} "
            f"AND {quote_ident(date_column)} < {sql_literal(date_to)}"
        )

        result.append(
            {
                "source": source_full,
                "dest": dest_full,
                "sql": sql,
            }
        )

    return result


def _watch_gpcopy_log(job_id, log_path, item_keys, process=None, pid=None,
                      start_offset=0):
    """
    Следит за лог-файлом gpcopy: live-процент, пер-табличные счётчики,
    остановка по кнопке. Работает и для только что запущенного процесса,
    и для переподхваченного после рестарта (по PID). Возвращает текст лога.
    """
    if process is not None and pid is None:
        pid = process.pid

    collected = []
    state = {"last_pct": -1, "last_stop": 0.0, "flush_ts": 0.0}

    parts_done_by_item = {}
    finished_by_item = {}      # только успешные партиции
    failed_leaf_items = set()  # таблицы, у которых была упавшая партиция
    marked_done = set()
    started_items = set()      # таблицы, чьё копирование реально началось
    dirty_items = set()

    def mark_started(owner):
        if owner in started_items or owner in marked_done:
            return
        started_items.add(owner)
        try:
            mark_item_running(owner)
        except Exception:
            pass

    # сколько партиций у каждой таблицы — чтобы переводить строку в done
    # сразу, как только все её партиции перелиты (не дожидаясь финала)
    parts_total_by_item = {}

    if item_keys:
        try:
            for _it in get_job_items(job_id):
                parts_total_by_item[get_item_value(_it, "id")] = int(
                    get_item_value(_it, "parts_total") or 0
                )
        except Exception:
            pass

    def flush_parts(force=False):
        now_ts = time.time()

        if not force and now_ts - state["flush_ts"] < 2:
            return

        for _iid in list(dirty_items):
            try:
                set_item_parts(_iid, parts_done=parts_done_by_item[_iid])
            except Exception:
                pass

        dirty_items.clear()
        state["flush_ts"] = now_ts

    def handle_line(line):
        counter = parse_progress_counter(line)

        if counter:
            done_n, total_n = counter

            if total_n > 0:
                pct = round(done_n / float(total_n) * 100, 2)

                if pct != state["last_pct"]:
                    set_job_progress(job_id, pct, done_items=done_n,
                                     total_items=total_n)
                    state["last_pct"] = pct

        finished_m = _FINISHED_TABLE_RE.search(line)
        leaf = finished_m or _FAILED_TABLE_RE.search(line)

        if leaf:
            owner = find_owner_item(
                leaf.group("schema"), leaf.group("table"), item_keys
            )

            if owner is not None:
                parts_done_by_item[owner] = parts_done_by_item.get(owner, 0) + 1
                dirty_items.add(owner)
                # партиция дошла — таблица точно в работе (fallback,
                # если стартовые строки этой версии gpcopy не распознались)
                mark_started(owner)

                if finished_m:
                    finished_by_item[owner] = finished_by_item.get(owner, 0) + 1
                else:
                    failed_leaf_items.add(owner)

                # все партиции таблицы успешно перелиты -> строка done сразу
                total = parts_total_by_item.get(owner) or 0

                if (owner not in marked_done
                        and owner not in failed_leaf_items
                        and total > 0
                        and finished_by_item.get(owner, 0) >= total):
                    try:
                        safe_mark_item_done(owner)
                        marked_done.add(owner)
                    except Exception:
                        pass

                flush_parts()

            return

        # старт копирования таблицы -> строка переходит queued -> running
        started = _STARTED_TABLE_RE.search(line)

        if started:
            owner = find_owner_item(
                started.group("schema"), started.group("table"), item_keys
            )

            if owner is not None:
                mark_started(owner)

    # файл мог ещё не появиться (первая запись gpcopy)
    for _ in range(20):
        if os.path.exists(log_path):
            break
        time.sleep(0.25)

    try:
        lf = open(log_path, "r", encoding="utf-8", errors="replace")
    except Exception:
        lf = None

    if lf is None:
        if process is not None:
            process.wait()
        else:
            while pid_alive(pid):
                time.sleep(1)
        return ""

    with lf:
        # догрузка отложенного дописывает тот же лог — читаем только её часть
        if start_offset:
            lf.seek(start_offset)

        while True:
            line = lf.readline()

            if line:
                collected.append(line)
                handle_line(line)
                continue

            alive = (
                process.poll() is None
                if process is not None
                else pid_alive(pid)
            )

            if not alive:
                rest = lf.read()

                if rest:
                    collected.append(rest)

                    for tail_line in rest.splitlines():
                        handle_line(tail_line)
                break

            now = time.time()

            if now - state["last_stop"] > 3:
                state["last_stop"] = now

                if is_stop_requested(job_id):
                    if process is not None:
                        try:
                            process.terminate()
                        except Exception:
                            pass
                    elif pid:
                        terminate_pid(pid)

            time.sleep(0.5)

    if process is not None:
        process.wait()

    flush_parts(force=True)
    return "".join(collected)


def finalize_gpcopy_job(job_id, items, rc, stdout_data, stderr_data,
                        command_text, duration, config):
    """
    Итоговые статусы задачи и объектов по логу gpcopy.
    Общая точка для обычного запуска и переподхвата после рестарта
    (там rc неизвестен — ориентируемся на финальную сводку gpcopy).
    """
    # задача с догрузкой отложенного из-за блокировок: несколько прогонов
    # gpcopy в одном логе — догруженное больше не упавшее, сводка общая
    if LOCK_ROUND_MARK in (stdout_data or ""):
        stdout_data, complete = reconcile_round_logs(
            stdout_data, _lock_leaf_roots(config))

        if complete:
            rc = None   # судим по общей сводке всех прогонов

    summary = parse_gpcopy_summary(stdout_data)
    ok = is_gpcopy_success(rc, summary)

    # секционированные таблицы с картой: gpcopy залил промежуточные
    # таблицы — в цель их переливаем только после его успеха. Таблица
    # done лишь тогда, когда данные реально в цели
    staged = {tuple(m["item"]) for m in config.get("stage_merges") or []}
    stage_errors = {}

    if staged:
        if ok:
            try:
                stage_errors = finish_stage_merges(config, apply=True)
            except Exception as e:
                stage_errors = {
                    pair: "Промежуточные таблицы: {}".format(str(e)[:600])
                    for pair in staged
                }
        else:
            stage_errors = keep_stages_after_failure(config, stdout_data)

        # перелито или удалено (сохранённое — уже в stage_kept): повторно,
        # при переподхвате, не трогаем
        config.pop("stage_merges", None)

        try:
            update_job_config(job_id, config)
        except Exception:
            pass

    if ok:
        for item in items:
            item_id = get_item_value(item, "id")
            pair = (get_item_value(item, "schema_name"),
                    get_item_value(item, "table_name"))

            if pair in stage_errors:
                safe_mark_item_failed(item_id,
                                      error_message=stage_errors[pair][:2000],
                                      duration_seconds=duration)
            else:
                safe_mark_item_done(item_id, duration_seconds=duration)

        refresh_job_progress(job_id)

        if stage_errors:
            safe_mark_job_failed(job_id, "\n".join(stage_errors.values())[:12000])
        else:
            mark_job_done(job_id)
        return

    if stage_errors:
        for item in items:
            pair = (get_item_value(item, "schema_name"),
                    get_item_value(item, "table_name"))

            if pair in stage_errors:
                safe_mark_item_failed(get_item_value(item, "id"),
                                      error_message=stage_errors[pair][:2000],
                                      duration_seconds=duration)

        items = [i for i in items
                 if (get_item_value(i, "schema_name"),
                     get_item_value(i, "table_name")) not in stage_errors]

    # по таблицам показываем выжимку строк с ошибками: слепой срез
    # начала stderr обрывал сообщение на полуслове
    error_lines = extract_error_lines(stdout_data, stderr_data, limit=5)

    error_text = (
        "\n".join(error_lines)
        or stderr_data
        or stdout_data
        or "gpcopy failed with rc={}".format(rc)
    )

    full_error = build_failure_report(
        command_text, rc, stdout_data, stderr_data
    )

    # авторитетная сводка самого gpcopy — в шапку отчёта
    if summary:
        full_error = (
            "gpcopy: скопировано {copied}, пропущено {skipped}, "
            "не удалось {failed} таблиц(ы).\n\n{rest}".format(
                copied=summary["copied"],
                skipped=summary["skipped"],
                failed=summary["failed"],
                rest=full_error,
            )
        )

    # gpcopy разворачивает выбранную таблицу в тысячи партиций;
    # относим готовые/упавшие партиции к её родителю, чтобы не красить
    # таблицу целиком, когда упало 2 партиции из 2131
    finished = parse_finished_tables(stdout_data)
    failed_leaves = parse_failed_leaf_tables(
        stdout_data + "\n" + (stderr_data or "")
    )
    # конкретная причина по каждой упавшей таблице (SQLSTATE и текст)
    failed_errors = parse_failed_table_errors(
        stdout_data + "\n" + (stderr_data or "")
    )

    # карта «источник -> цель»: gpcopy мог отчитаться именем цели
    targets = config.get("targets") or {}
    source_pairs = [
        (get_item_value(i, "schema_name"), get_item_value(i, "table_name"))
        for i in items
    ]

    # точный список упавших — в конфиг задачи: по нему кнопка
    # «Дозагрузить упавшие» перельёт только эти партиции
    if failed_leaves:
        try:
            config["failed_leaves"] = [
                list(leaf_source_name(ls, lt, source_pairs, targets))
                for ls, lt in failed_leaves
            ]
            # успешные тоже: по ним дозагрузка отсеет уже доехавшее
            config["finished_leaves"] = [
                list(leaf_source_name(ls, lt, source_pairs, targets))
                for ls, lt in finished
            ]
            update_job_config(job_id, config)
        except Exception:
            pass

    for item in items:
        item_id = get_item_value(item, "id")
        ischema = get_item_value(item, "schema_name")
        itable = get_item_value(item, "table_name")

        my_failed = [
            (ls, lt) for (ls, lt) in failed_leaves
            if item_owns_leaf(ls, lt, ischema, itable, targets, source_pairs)
        ]
        my_done = [
            lt for (ls, lt) in finished
            if item_owns_leaf(ls, lt, ischema, itable, targets, source_pairs)
        ]

        if my_failed:
            my_error = ""

            for pair in my_failed:
                if failed_errors.get(pair):
                    my_error = failed_errors[pair]
                    break

            if len(my_failed) == 1 and my_failed[0] in (
                    (ischema, itable), target_of(targets, ischema, itable)):
                # обычная таблица (не партиции) — сразу реальная причина
                msg = "Ошибка: {}".format(my_error or error_text[:400])
            else:
                names = ", ".join(lt for (_, lt) in my_failed[:5])

                if len(my_failed) > 5:
                    names += " …ещё {}".format(len(my_failed) - 5)

                msg = "Скопировано {} партиций, не удалось {}: {}".format(
                    len(my_done), len(my_failed), names
                )

                if my_error:
                    msg += " · причина: {}".format(my_error)

            safe_mark_item_failed(
                item_id, error_message=msg[:2000],
                duration_seconds=duration,
            )
        elif my_done:
            # все партиции этой таблицы перенеслись
            safe_mark_item_done(item_id, duration_seconds=duration)
        else:
            safe_mark_item_failed(
                item_id, error_message=error_text[:2000],
                duration_seconds=duration,
            )

    refresh_job_progress(job_id)
    safe_mark_job_failed(job_id, full_error[:12000])


def _resume_watch(job_id, log_path, pid, items, item_keys, config):
    started = time.time()

    # зависшие с прошлого запуска running -> queued; реальные running
    # и done проставит replay лога ниже
    try:
        from job_manager import requeue_interrupted_items
        requeue_interrupted_items(job_id)
    except Exception:
        pass

    log_text = _watch_gpcopy_log(job_id, log_path, item_keys, pid=pid)

    if is_stop_requested(job_id):
        drop_stages_quietly(config)
        safe_mark_job_cancelled(job_id, "Stop requested")
        refresh_job_progress(job_id)
        return

    finalize_gpcopy_job(
        job_id, items, None, log_text, "",
        "gpcopy (переподхвачен после рестарта GPManager)",
        time.time() - started, config,
    )


def resume_unfinished_gpcopy_jobs():
    """
    Переподхват gpcopy-задач после рестарта приложения: процесс gpcopy —
    отдельный бинарь и рестарт GPManager его не убивает. Если процесс жив,
    продолжаем следить за его логом; если уже завершился — дочитываем лог
    и ставим реальные статусы вместо слепого interrupted.
    Возвращает список job_id, которые НЕ надо помечать interrupted.
    """
    import threading

    handled = []

    try:
        unfinished = list_unfinished_jobs()
    except Exception:
        return handled

    for job in unfinished:
        # partition_diff и increment пишут тот же лог gpcopy - переподхват
        # общий (increment нельзя перезапускать поверх живого gpcopy:
        # два append задвоят строки)
        if job.get("job_type") not in ("gpcopy", "gpcopy_partition_diff",
                                       "gpcopy_increment"):
            continue

        log_path = job.get("log_file")
        pid = job.get("pid")
        job_id = int(job["id"])

        # старые задачи без лога — обычный interrupted
        if not log_path or not os.path.exists(log_path):
            continue

        try:
            items = get_job_items(job_id)
            config = json.loads(job.get("config_json") or "{}")
            item_keys = owner_item_keys(items, config.get("targets"))
        except Exception:
            continue

        handled.append(job_id)

        if pid and pid_alive(pid):
            threading.Thread(
                target=_resume_watch,
                args=(job_id, log_path, pid, items, item_keys, config),
                daemon=True,
            ).start()
        else:
            try:
                with open(log_path, "r", encoding="utf-8",
                          errors="replace") as f:
                    log_text = f.read()
            except Exception:
                log_text = ""

            finalize_gpcopy_job(
                job_id, items, None, log_text, "",
                "gpcopy (завершился, пока GPManager был перезапущен)",
                0, config,
            )

    return handled


# ------------------------------------------------------------------
# Блокировки: не ждать чужие, не мешать приоритетному ETL
# ------------------------------------------------------------------

LOCK_ROUND_MARK = "==== Opsentri: догрузка отложенного из-за блокировок"
LOCK_SIDE_SOURCE = "источник"
LOCK_SIDE_DEST = "приёмник"


def _lock_guard_module():
    try:
        from modules import lock_guard
    except ImportError:
        import lock_guard
    return lock_guard


def lock_guard_skip_reason(mode, targets, dry_run, stage_resume, truncate, drop):
    """
    Почему сторож блокировок не включается (None — включается). Отложенное
    догружается повторным gpcopy с --truncate по партициям — это безопасно
    только для полной замены без карты целей. Чистая функция.
    """
    if dry_run:
        return "пробный запуск"
    if mode and mode != "full":
        return "режим «{}»: догрузка партиций по окну дат не поддерживается".format(mode)
    if targets:
        return "есть загрузка в другую таблицу"
    if stage_resume:
        return "дозагрузка через промежуточные таблицы"
    if not (truncate or drop):
        return ("режим без очистки (append / skip-existing): повторная загрузка "
                "дала бы дубли или пропуск")
    return None


def _lock_parent_guess(schema, table):
    marker = table.find("_1_prt_")

    if marker < 0:
        marker = table.find("_1_def_")

    return (schema, table[:marker]) if marker > 0 else None


def reconcile_round_logs(text, leaf_roots=None):
    """
    Лог задачи с догрузкой отложенного (несколько прогонов gpcopy подряд):
    партиция, догруженная следующим прогоном, больше не упавшая, сводка —
    общая. -> (текст, все_прогоны_дошли_до_сводки). Если какой-то прогон
    оборвался без сводки, свою сводку не подставляем. Чистая функция.
    """
    if LOCK_ROUND_MARK not in (text or ""):
        return text, None

    leaf_roots = leaf_roots or {}
    parts = re.split(r"(?m)^" + re.escape(LOCK_ROUND_MARK) + r".*$", text)
    summaries = [parse_gpcopy_summary(part) for part in parts]
    complete = all(summaries)

    finished = parse_finished_tables(text)
    remaining = [p for p in parse_failed_leaf_tables(text) if p not in finished]

    def parent(pair):
        return leaf_roots.get(pair) or _lock_parent_guess(*pair)

    open_parents = {parent(p) for p in remaining if parent(p)}
    done_parents = {parent(p) for p in finished if parent(p)}
    # корень отчитался Failed из-за своих партиций, а они догружены
    remaining = [p for p in remaining
                 if not (p in done_parents and p not in open_parents)]
    left = set(remaining)

    out = []

    for line in text.splitlines(True):
        failed = _FAILED_TABLE_RE.search(line)

        if failed and (failed.group("schema"), failed.group("table")) not in left:
            line = line.replace("Failed to copy table", "Догружено позже:")
        elif complete and _SUMMARY_RE.search(line):
            line = re.sub(r"(?i)successfully copied", "прогон: скопировано", line)

        out.append(line)

    if complete:
        skipped = sum(int(sm.get("skipped") or 0) for sm in summaries)

        if out and not out[-1].endswith("\n"):
            out.append("\n")

        out.append("Opsentri, итог с догрузкой: successfully copied {} tables, "
                   "skipped {} tables, failed {} tables\n".format(
                       len(finished), skipped, len(remaining)))

    return "".join(out), complete


def _lock_leaf_roots(config):
    """{(schema, партиция): (schema, корень)} отложенного — из конфига задачи."""
    out = {}

    for leaf, root in (config.get("lock_state") or {}).get("leaf_roots") or []:
        out[tuple(leaf)] = tuple(root)

    return out


def lock_retry_leaves(round_text, round_roots, root_of, finished_all):
    """
    Что догружать после прогона: упавшее в нём по таблицам, где сторож
    отменял запросы, минус доехавшее. Корень с упавшими партициями сам не
    льётся (иначе --truncate перелил бы таблицу целиком). Чистая функция.
    """
    roots = set(round_roots)

    def root(pair):
        return root_of(*pair) or pair

    failed = [p for p in parse_failed_leaf_tables(round_text) if root(p) in roots]
    with_leaves = {root(p) for p in failed if root(p) != p}
    failed = [p for p in failed if p not in with_leaves]

    return dedupe_failed_leaves(failed, finished_all)


def start_lock_guard(job_id, config, settings, source_connection,
                     dest_connection, pairs):
    """Сторож на обе базы; None — не подключился (причина в lock_state)."""
    lg = _lock_guard_module()
    state = config.setdefault("lock_state", {})
    state.update({"enabled": True, "phase": "copy", "attempt": 0,
                  "attempts": int(settings["attempts"]),
                  "wait_seconds": int(settings["wait_seconds"])})

    def save(guard=None):
        if guard is not None:
            state.update(guard.summary())

            with guard.lock:
                state["leaf_roots"] = [
                    [list(leaf), list(root)]
                    for root, v in guard.deferred.items()
                    for leaf in v["leaves"]
                    if root and leaf and leaf != root
                ][:5000]

        try:
            update_job_config(job_id, config)
        except Exception:
            pass

    def connector(cfg):
        return lambda: open_psycopg2_connection_by_cfg(cfg)

    guard = lg.LockGuard(
        [lg.Side(LOCK_SIDE_SOURCE, connector(source_connection), pairs),
         lg.Side(LOCK_SIDE_DEST, connector(dest_connection), pairs)],
        settings, on_change=save)

    guard.open()
    guard.save = save

    if not guard.sides:
        state.update({"enabled": False, "warnings": guard.warnings})
        save()
        return None

    save(guard)
    return guard


def _launch_gpcopy(job_id, cmd, log_path, item_keys, guard=None, header=None):
    """
    Один прогон gpcopy с логом в файл задачи (header — следующий прогон
    дописывается в тот же лог). -> (rc, лог этого прогона).

    Лог пишется в постоянный файл, процесс отвязан от родителя: рестарт
    GPManager не убивает gpcopy, а при старте приложение переподхватывает
    задачу по PID и лог-файлу.
    """
    if header:
        with open(log_path, "a", encoding="utf-8", errors="replace") as f:
            f.write("\n" + header + "\n")
        start_offset = os.path.getsize(log_path)
        log_handle = open(log_path, "a", encoding="utf-8", errors="replace")
    else:
        start_offset = 0
        log_handle = open(log_path, "w", encoding="utf-8", errors="replace")

    popen_kwargs = {
        "stdout": log_handle,
        "stderr": subprocess.STDOUT,
        "universal_newlines": True,
    }

    if os.name == "posix":
        popen_kwargs["start_new_session"] = True
    else:
        popen_kwargs["creationflags"] = 0x00000200  # CREATE_NEW_PROCESS_GROUP

    if guard is not None:
        guard.new_round()   # сессии, открытые до старта, — не наши

    try:
        process = subprocess.Popen(cmd, **popen_kwargs)
    finally:
        try:
            log_handle.close()
        except Exception:
            pass

    set_job_runtime(job_id, pid=process.pid, log_file=log_path)

    if guard is not None:
        guard.start_watch()

    try:
        text = _watch_gpcopy_log(job_id, log_path, item_keys, process=process,
                                 start_offset=start_offset)
    finally:
        if guard is not None:
            guard.stop_watch()
            guard.save(guard)

    return process.returncode, text


def _run_lock_rounds(job_id, config, guard, settings, cmd_kwargs, source_db,
                     log_path, item_keys, first):
    """
    Догрузка отложенного в конце задачи: пауза, ожидание, пока таблицы
    освободятся, и gpcopy только по отложенным партициям (--truncate) — не
    больше attempts раз. -> (rc, общий лог) или None — задачу остановили.
    """
    from datetime import datetime, timedelta

    lg = _lock_guard_module()
    state = config["lock_state"]
    rc, text = first
    texts = [text]
    attempts = int(settings["attempts"])
    retry_seconds = int(settings["retry_minutes"]) * 60
    need = {LOCK_SIDE_SOURCE: "AccessShareLock", LOCK_SIDE_DEST: "AccessExclusiveLock"}

    def should_stop():
        return is_stop_requested(job_id)

    def pending():
        finished = set()

        for t in texts:
            finished |= parse_finished_tables(t)

        return lock_retry_leaves(texts[-1], guard.round_roots,
                                 guard.root_of_name, finished)

    leaves = pending()
    attempt = 0

    while leaves and attempt < attempts:
        attempt += 1
        roots = sorted({guard.root_of_name(*p) or p for p in leaves})
        state.update({
            "phase": "waiting", "attempt": attempt, "left": len(leaves),
            "next_at": (datetime.now() + timedelta(seconds=retry_seconds))
            .strftime("%Y-%m-%d %H:%M:%S"),
            "busy": [],
        })
        guard.save(guard)

        if not lg.sleep_unless_stopped(retry_seconds, should_stop):
            return None

        def on_wait(busy):
            state["busy"] = ["{}.{} — {}".format(r[0], r[1], why)
                             for r, why in sorted(busy.items())][:20]
            guard.save(guard)

        state.update({"phase": "waiting_free", "next_at": None})
        guard.save(guard)

        busy = lg.wait_until_free(guard, roots, need,
                                  int(settings["max_wait_minutes"]) * 60,
                                  should_stop, on_wait=on_wait)

        if busy is None:
            return None

        state.update({"phase": "retry", "busy": []})
        guard.save(guard)

        include = make_include_table_file(
            [{"schema_name": s, "table_name": t} for s, t in leaves], source_db)

        try:
            cmd = build_gpcopy_command(**dict(
                cmd_kwargs, include_tables_file=include, include_json_file=None,
                include_tables=None, dest_tables=None, truncate=True, drop=False,
                append=False, skip_existing=False, rpc_port=pick_rpc_port()))
            header = "{} {}/{}: {} объектов ({})".format(
                LOCK_ROUND_MARK, attempt, attempts, len(leaves),
                datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
            print("[gpcopy] " + header)
            rc, text = _launch_gpcopy(job_id, cmd, log_path, item_keys,
                                      guard=guard, header=header)
        finally:
            try:
                os.remove(include)
            except Exception:
                pass

        texts.append(header + "\n" + text)

        if should_stop():
            return None

        leaves = pending()

    state.update({"phase": "done", "next_at": None, "left": len(leaves),
                  "left_leaves": [list(p) for p in leaves][:5000]})
    guard.save(guard)

    return rc, "\n".join(texts)


def _lock_note_items(job_id, config):
    """Таблицы, которые так и не догрузились из-за блокировок, — с причиной."""
    state = config.get("lock_state") or {}
    left = [tuple(p) for p in state.get("left_leaves") or []]

    if not left:
        return

    reasons = {d["table"]: d.get("reason") or "" for d in state.get("deferred") or []}
    leaf_roots = _lock_leaf_roots(config)

    for item in get_job_items(job_id):
        if get_item_value(item, "status") != "failed":
            continue

        ischema = get_item_value(item, "schema_name")
        itable = get_item_value(item, "table_name")
        mine = [p for p in left
                if p == (ischema, itable)
                or leaf_roots.get(p) == (ischema, itable)
                or leaf_belongs_to_item(p[0], p[1], ischema, itable)]

        if not mine:
            continue

        msg = "Не догружено из-за блокировок (попыток: {}): {} объектов".format(
            state.get("attempts", 0), len(mine))
        why = reasons.get("{}.{}".format(ischema, itable))

        if why:
            msg += " · " + why

        safe_mark_item_failed(get_item_value(item, "id"), error_message=msg[:2000])


def run_gpcopy_job(job_id):
    include_file = None
    include_json_file = None
    started = time.time()

    try:
        job = get_job(job_id)

        if not job:
            raise Exception("Job not found: {}".format(job_id))

        config_json = get_item_value(job, "config_json")
        config = json.loads(config_json or "{}")

        mode = config.get("mode") or config.get("copy_mode") or ""

        selected_tables = (
                config.get("selected_tables")
                or config.get("tables")
                or []
        )

        table_configs = (
                config.get("table_configs")
                or config.get("date_table_configs")
                or []
        )

        source_connection_id = (
                config.get("source_connection_id")
                or config.get("connection_id")
        )

        dest_connection_id = (
            config.get("dest_connection_id")
            or config.get("destination_connection_id")
        )

        if not source_connection_id:
            raise Exception("source_connection_id is required")

        if not dest_connection_id:
            raise Exception("dest_connection_id/destination_connection_id is required")

        source_connection = get_connection_by_id(int(source_connection_id))
        dest_connection = get_connection_by_id(int(dest_connection_id))

        if not source_connection:
            raise Exception("Source connection not found: {}".format(source_connection_id))

        if not dest_connection:
            raise Exception("Destination connection not found: {}".format(dest_connection_id))

        items = get_job_items(job_id)

        if not items:
            raise Exception("No job items found")

        clear_stop_flag(job_id)
        mark_job_running(job_id)

        # ------------------------------------------------------------
        # Build gpcopy runtime options
        # ------------------------------------------------------------

        gpcopy_path = (
                config.get("gpcopy_path")
                or os.environ.get("GPCOPY_PATH")
                or DEFAULT_GPCOPY_PATH
        )

        source_host = get_conn_host(source_connection)
        dest_host = get_conn_host(dest_connection)

        source_db = (
                config.get("source_db")
                or config.get("source_dbname")
                or get_conn_dbname(source_connection)
        )

        dest_db = (
                config.get("dest_db")
                or config.get("dest_dbname")
                or get_conn_dbname(dest_connection)
        )

        dest_user = (
                config.get("dest_user")
                or get_conn_user(dest_connection)
        )

        jobs = int(config.get("jobs") or 4)

        on_segment_threshold = int(
            config.get("on_segment_threshold")
            if config.get("on_segment_threshold") is not None
            else -1
        )

        append = to_bool(config.get("append"), False)
        truncate = to_bool(config.get("truncate"), False)
        drop = to_bool(config.get("drop"), False)
        skip_existing = to_bool(config.get("skip_existing"), False)
        analyze = to_bool(config.get("analyze"), False)
        dry_run = to_bool(config.get("dry_run"), False)
        validate_count = to_bool(config.get("validate_count"), False)

        no_ownership = config.get("no_ownership")
        if no_ownership is None:
            no_ownership = True
        else:
            no_ownership = bool(no_ownership)

        extra_args = config.get("extra_args") or []

        if not gpcopy_path:
            raise Exception("gpcopy_path is empty")

        if not source_host:
            raise Exception("Source host is empty")

        if not dest_host:
            raise Exception("Destination host is empty")

        if not source_db:
            raise Exception("Source database/dbname is empty")

        if not dest_db:
            raise Exception("Destination database/dbname is empty")

        # карта «источник -> цель»: проверяем заново на выборе задачи —
        # конфиг мог прийти из расписания, минуя маршрут
        if mode == "date_filter":
            selection_pairs = [
                _config_table_pair(tc)
                for tc in (table_configs or selected_tables)
                if isinstance(tc, dict)
            ]
        else:
            selection_pairs = [
                (get_item_value(i, "schema_name"),
                 get_item_value(i, "table_name"))
                for i in items
            ]

        targets = job_targets(config, selection_pairs)

        # цель создаётся заранее: skip-existing / отсутствие режима дали
        # бы done без данных или падение — отказываем до gpcopy
        check_mapped_flags(config, targets)

        if targets:
            config["targets"] = targets

            # очистка окна (window_targets) берёт имя приёмника из dest:
            # у таблицы с картой это цель, даже если конфиг собирали не
            # через маршрут
            if mode == "date_filter":
                table_configs = [dict(tc) for tc in table_configs]

                for tc in table_configs:
                    pair = _config_table_pair(tc)

                    if is_mapped(targets, *pair):
                        tc["dest"] = "{}.{}".format(*target_of(targets, *pair))

                config["table_configs"] = table_configs
                config.pop("date_table_configs", None)

        # партиция, выбранная вместе с корнем, иначе ушла бы в gpcopy дважды
        items, covered = skip_covered_items(items, source_connection_id)

        # партиции секционированных таблиц с картой (полная замена)
        leaf_map = {}

        # «Только общие колонки» (полное копирование): обычные таблицы,
        # которые идут через промежуточную таблицу; секционированные — в
        # leaf_map
        common_on = common_columns_enabled(config, mode, drop, skip_existing,
                                           dry_run)
        common_plain = []

        if mode == "date_filter" and covered:
            table_configs = [
                tc for tc in table_configs
                if (tc.get("schema") or tc.get("schema_name"),
                    tc.get("table") or tc.get("table_name")) not in covered
            ]
            config["table_configs"] = table_configs
            config.pop("date_table_configs", None)

        # цель с картой должна быть в приёмнике до gpcopy (и до очистки
        # окна): нет — создаём по структуре источника. Не вышло — таблица
        # падает без загрузки, остальные идут дальше. В dry-run приёмник
        # не трогаем.
        if targets and not dry_run:
            if mode == "date_filter":
                prepare_pairs = [_config_table_pair(tc) for tc in table_configs]
            else:
                prepare_pairs = [
                    (get_item_value(i, "schema_name"),
                     get_item_value(i, "table_name"))
                    for i in items
                ]

            target_errors = prepare_mapped_targets(
                source_connection_id, dest_connection_id, targets,
                prepare_pairs)

            if target_errors:
                kept_items = []

                for item in items:
                    pair = (get_item_value(item, "schema_name"),
                            get_item_value(item, "table_name"))

                    if pair in target_errors:
                        safe_mark_item_failed(
                            get_item_value(item, "id"),
                            error_message=target_errors[pair][:2000],
                        )
                    else:
                        kept_items.append(item)

                items = kept_items

                if mode == "date_filter":
                    table_configs = [
                        tc for tc in table_configs
                        if _config_table_pair(tc) not in target_errors
                    ]
                    config["table_configs"] = table_configs
                    config.pop("date_table_configs", None)

                refresh_job_progress(job_id)

                if not items or (mode == "date_filter" and not table_configs):
                    raise Exception(
                        "Не удалось подготовить цели в приёмнике:\n{}".format(
                            "\n".join(target_errors.values())))

        if config.get("stage_resume"):
            # дозагрузка через сохранённые промежуточные таблицы
            include_json_file = prepare_stage_resume(
                job_id, config, dest_connection)

            if include_json_file is None:
                # доехало всё, осталось только перелить
                finalize_gpcopy_job(
                    job_id, items, 0, "", "",
                    "перелив сохранённых промежуточных таблиц (без gpcopy)",
                    time.time() - started, config,
                )
                return
        elif mode == "date_filter":
            if not table_configs:
                raise Exception("table_configs is empty")

            # карта — только по оставшимся таблицам (пропущенные партиции и
            # таблицы с неудавшейся целью из table_configs уже убраны)
            if targets:
                left = {"{}.{}".format(*_config_table_pair(tc))
                        for tc in table_configs}
                config["targets"] = {k: v for k, v in targets.items()
                                     if k in left}

            include_json_file = build_gpcopy_date_include_json_file(config)
        else:
            if not selected_tables and not items:
                raise Exception("selected_tables is empty")

            has_mapped = any(is_mapped(targets,
                                       get_item_value(i, "schema_name"),
                                       get_item_value(i, "table_name"))
                             for i in items)

            if has_mapped:
                leaf_map = mapped_source_leaves(
                    source_connection, targets,
                    [(get_item_value(i, "schema_name"),
                      get_item_value(i, "table_name")) for i in items])
                leaf_errors = {}

                # партиции идут через промежуточные таблицы и переливаются
                # в цель INSERT'ом — пересоздавать цель (drop) некому
                if leaf_map and drop:
                    for pair in list(leaf_map):
                        leaf_errors[pair] = (
                            "Секционированная таблица в другую цель грузится "
                            "через промежуточные таблицы — drop для неё не "
                            "поддерживается, выбери truncate или append")
                        leaf_map.pop(pair)

                if leaf_errors:
                    kept_items = []

                    for item in items:
                        pair = (get_item_value(item, "schema_name"),
                                get_item_value(item, "table_name"))

                        if pair in leaf_errors:
                            safe_mark_item_failed(
                                get_item_value(item, "id"),
                                error_message=leaf_errors[pair][:2000],
                            )
                        else:
                            kept_items.append(item)

                    items = kept_items
                    refresh_job_progress(job_id)

                    if not items:
                        raise Exception(
                            "Не удалось подготовить цели в приёмнике:\n{}".format(
                                "\n".join(leaf_errors.values())))

            # «Только общие колонки»: таблицы, у которых колонки цели и
            # источника различаются, идут через промежуточные таблицы
            if common_on:
                items = _route_common_columns_items(
                    job_id, items, targets, leaf_map, common_plain,
                    source_connection, dest_connection)

            if has_mapped or common_plain or leaf_map:
                # include-table-file не умеет имя приёмника — для задачи,
                # где хоть одна таблица идёт в другую, весь список уходит
                # include-table-json с dest
                include_json_file = make_include_table_json_file(
                    items, source_db, dest_db, targets, leaf_map)
            else:
                include_file = make_include_table_file(items, source_db)

        # секционированные таблицы с картой: gpcopy не пишет несколько
        # таблиц источника в одну цель — каждая партиция идёт в свою
        # промежуточную таблицу, в цель их переливает finalize_gpcopy_job
        # «Только общие колонки» — так же: в цель переливаются общие колонки
        if (targets or common_plain or leaf_map) and include_json_file:
            if mode == "date_filter":
                leaf_map = mapped_source_leaves(
                    source_connection, targets,
                    [_config_table_pair(tc) for tc in table_configs])

            stage_map = dict(leaf_map)

            for pair in common_plain:
                stage_map[pair] = None

            if stage_map:
                stage_merges = stage_partitioned_targets(
                    job_id, include_json_file, stage_map, targets, dest_db,
                    truncate=truncate and mode != "date_filter",
                    source_connection=source_connection,
                    dest_connection=dest_connection,
                    create=not dry_run,
                    common_columns=common_on,
                )

                if not dry_run:
                    config["stage_merges"] = stage_merges
                    update_job_config(job_id, config)

        source_host = (
                source_connection.get("host")
                or source_connection.get("hostname")
                or source_connection.get("server")
        )

        dest_host = (
                dest_connection.get("host")
                or dest_connection.get("hostname")
                or dest_connection.get("server")
        )

        source_port = (
                source_connection.get("port")
                or source_connection.get("db_port")
                or 5432
        )

        dest_port = (
                dest_connection.get("port")
                or dest_connection.get("db_port")
                or 5432
        )

        source_user = (
                source_connection.get("username")
                or source_connection.get("user")
                or source_connection.get("login")
                or "gpadmin"
        )

        dest_user = (
                dest_connection.get("username")
                or dest_connection.get("user")
                or dest_connection.get("login")
                or "gpadmin"
        )

        include_tables = config.get("include_tables")
        dest_tables = config.get("dest_tables")

        if mode == "date_filter":
            include_tables_file = None
        else:
            include_tables_file = include_file

        # Стратегия «окно с очисткой»: снимаем диапазон в приёмнике и тут же
        # грузим его заново. Порядок именно такой — иначе новые строки было
        # бы не отличить от старых и очистка снесла бы и их.
        #
        # Между DELETE и загрузкой окно в приёмнике пусто: если gpcopy
        # упадёт, диапазон останется снятым до повторного запуска. Это цена
        # идемпотентности, и поэтому очистка включается явным флагом.
        if mode == "date_filter" and to_bool(
                config.get("window_cleanup"), False):
            window_from = (config.get("date_from") or "").strip()
            window_to = (config.get("date_to") or "").strip()

            print(
                "[gpcopy] очистка окна {} .. {} в приёмнике: {} таблиц".format(
                    window_from, window_to, len(table_configs))
            )

            cleared = clear_window_in_dest(
                dest_connection_id, table_configs, window_from, window_to,
            )

            for schema_name, table_name, rows in cleared:
                print(
                    "[gpcopy] очищено {}.{}: {} строк".format(
                        schema_name, table_name, rows)
                )

        cmd_kwargs = dict(
            gpcopy_path=gpcopy_path,
            source_host=source_host,
            dest_host=dest_host,
            source_port=source_port,
            dest_port=dest_port,
            source_user=source_user,
            dest_user=dest_user,
            include_json_file=include_json_file,
            include_tables_file=include_tables_file,
            include_tables=include_tables,
            dest_tables=dest_tables,
            jobs=jobs,
            on_segment_threshold=on_segment_threshold,
            append=append,
            truncate=truncate,
            drop=drop,
            skip_existing=skip_existing,
            no_ownership=no_ownership,
            analyze=analyze,
            dry_run=dry_run,
            extra_args=extra_args,
            dest_mapping_file=write_dest_mapping_file(dest_connection),
        )

        cmd = build_gpcopy_command(rpc_port=pick_rpc_port(), **cmd_kwargs)

        command_text = " ".join(cmd)

        # строки остаются queued: running получают только таблицы,
        # чьё копирование gpcopy реально начал (видно по строкам лога) —
        # иначе вся очередь выглядит как «копируется»
        refresh_job_progress(job_id)

        # ключи для атрибуции партиций из лога к таблицам задачи
        # (для таблиц с картой — и по имени цели)
        item_keys = owner_item_keys(items, targets)
        item_keys += leaf_owner_keys(items, leaf_map)

        # сколько партиций у каждой таблицы — для пер-табличного индикатора
        try:
            try:
                from modules.gpcopy_partition import list_leaf_partitions
            except ImportError:
                from gpcopy_partition import list_leaf_partitions

            _cnt_conn = open_psycopg2_connection_by_cfg(source_connection)
            try:
                # партиции считаем в источнике — только по его именам
                for item_id, ischema, itable in owner_item_keys(items):
                    leaves = list_leaf_partitions(_cnt_conn, ischema, itable)
                    set_item_parts(item_id, parts_total=max(len(leaves), 1))
            finally:
                try:
                    _cnt_conn.close()
                except Exception:
                    pass
        except Exception:
            pass  # без totals покажем просто счётчик готовых

        if is_stop_requested(job_id):
            drop_stages_quietly(config)
            safe_mark_job_cancelled(job_id, "Stop requested before gpcopy start")
            refresh_job_progress(job_id)
            return

        log_path = _job_log_path(job_id)

        # блокировки: заблокированное не ждём, приоритетному ETL не мешаем —
        # отложенное догружается в конце этой же задачи
        guard = None
        lock_settings = _lock_guard_module().load_settings()

        if lock_settings["enabled"]:
            skip = lock_guard_skip_reason(
                mode, targets, dry_run, config.get("stage_resume"),
                truncate, drop)

            # догрузка отложенного шла бы мимо промежуточных таблиц прямо
            # в цель — а колонки у неё другие
            if not skip and common_on and config.get("stage_merges"):
                skip = ("часть таблиц идёт через промежуточные таблицы "
                        "(только общие колонки)")

            if skip:
                config["lock_state"] = {
                    "enabled": False,
                    "warnings": ["Блокировки не отслеживаются: " + skip],
                }
                try:
                    update_job_config(job_id, config)
                except Exception:
                    pass
            else:
                guard = start_lock_guard(
                    job_id, config, lock_settings, source_connection,
                    dest_connection,
                    [(get_item_value(i, "schema_name"),
                      get_item_value(i, "table_name")) for i in items])

        try:
            rc, stdout_data = _launch_gpcopy(
                job_id, cmd, log_path, item_keys, guard=guard)

            if guard is not None and not is_stop_requested(job_id):
                rounds = _run_lock_rounds(
                    job_id, config, guard, lock_settings, cmd_kwargs,
                    source_db, log_path, item_keys, (rc, stdout_data))

                if rounds is not None:
                    rc, stdout_data = rounds
        finally:
            if guard is not None:
                guard.close()

        stderr_data = ""  # stderr слит в общий лог-файл

        duration = time.time() - started

        if is_stop_requested(job_id):
            drop_stages_quietly(config)
            safe_mark_job_cancelled(job_id, "Stop requested")
            refresh_job_progress(job_id)
            return

        finalize_gpcopy_job(
            job_id, items, rc, stdout_data, stderr_data,
            command_text, duration, config,
        )

        if guard is not None:
            _lock_note_items(job_id, config)

    except Exception as e:
        err = "{}\n{}".format(str(e), traceback.format_exc())

        try:
            drop_stages_quietly(config)
        except Exception:
            pass

        try:
            safe_mark_job_failed(job_id, err[:4000])
        except Exception:
            pass

        try:
            items = get_job_items(job_id)

            for item in items:
                item_id = get_item_value(item, "id")
                status = get_item_value(item, "status")

                if status in ("queued", "running"):
                    safe_mark_item_failed(
                        item_id,
                        error_message=str(e),
                    )

            refresh_job_progress(job_id)

        except Exception:
            pass

    finally:
        if include_file and os.path.exists(include_file):
            try:
                os.remove(include_file)
            except Exception:
                pass

        if include_json_file and os.path.exists(include_json_file):
            try:
                os.remove(include_json_file)
            except Exception:
                pass

def get_gpcopy_date_columns(connection_id, schema_name, table_name):
    import psycopg2
    from psycopg2.extras import RealDictCursor

    try:
        from connections import get_connection_by_id
    except ImportError:
        from modules.connections import get_connection_by_id

    cfg = get_connection_by_id(int(connection_id))

    if not cfg:
        raise Exception("Connection not found")

    # SQLite Row / dict / object -> normal dict
    try:
        cfg = dict(cfg)
    except Exception:
        pass

    def cfg_get(*names):
        for name in names:
            try:
                if isinstance(cfg, dict) and cfg.get(name) not in (None, ""):
                    return cfg.get(name)
            except Exception:
                pass

            try:
                value = getattr(cfg, name)
                if value not in (None, ""):
                    return value
            except Exception:
                pass

        return None

    host = cfg_get(
        "host",
        "hostname",
        "server",
        "ip",
    )

    port = cfg_get(
        "port",
        "db_port",
    ) or 5432

    dbname = cfg_get(
        "database_name",
        "database",
        "dbname",
        "db_name",
        "name",
    )

    user = cfg_get(
        "username",
        "user",
        "login",
        "db_user",
    )

    password = cfg_get(
        "password",
        "passwd",
        "db_password",
    ) or ""

    if not host:
        raise Exception("Connection host is empty. cfg keys: {}".format(list(cfg.keys()) if isinstance(cfg, dict) else type(cfg)))

    if not dbname:
        raise Exception("Connection database/dbname is empty. cfg keys: {}".format(list(cfg.keys()) if isinstance(cfg, dict) else type(cfg)))

    if not user:
        raise Exception("Connection username/user is empty. cfg keys: {}".format(list(cfg.keys()) if isinstance(cfg, dict) else type(cfg)))

    conn = psycopg2.connect(
        host=host,
        port=int(port),
        dbname=dbname,
        user=user,
        password=password,
    )

    sql = """
        SELECT
            column_name,
            data_type,
            udt_name,
            ordinal_position
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
          AND (
                data_type IN (
                    'date',
                    'timestamp without time zone',
                    'timestamp with time zone'
                )
                OR udt_name IN ('date', 'timestamp', 'timestamptz')
                OR lower(column_name) LIKE '%%date%%'
                OR lower(column_name) LIKE '%%time%%'
                OR lower(column_name) LIKE '%%created%%'
                OR lower(column_name) LIKE '%%insert%%'
                OR lower(column_name) LIKE '%%change%%'
          )
        ORDER BY ordinal_position
    """

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, (schema_name, table_name))
            rows = cur.fetchall()

        columns = []

        for row in rows:
            columns.append({
                "column_name": row["column_name"],
                "data_type": row["data_type"],
                "udt_name": row["udt_name"],
                "ordinal_position": row["ordinal_position"],
            })

        return columns

    finally:
        conn.close()