from flask import Flask, render_template, request, redirect, url_for, jsonify
import threading
import config
from config import APP_HOST, APP_PORT, APP_DEBUG
from db import init_db
from modules.connections import (
    list_connections,
    create_connection,
    delete_connection,
    test_gp_connection,
    open_gp_connection,
)
from modules.gpcopy_ip_map import get_ip_map, save_ip_map, list_segment_hosts

from modules.gpcopy_sync import (
    preview_gpcopy_sync,
    run_gpcopy_sync_job,
)

import io
import os
import sqlite3
from flask import send_file
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from modules.vacuum_analyze import run_vacuum_analyze_job
from job_manager import (
    update_job_config,
    create_job,
    create_job_items,
    get_active_jobs,
    get_job,
    get_job_items,
    get_latest_job,
    list_recent_jobs,
    list_stage_holder_jobs,
    mark_interrupted_jobs_on_startup,
    close_orphan_items,
    request_stop_job,
    set_stop_flag,
)
from modules.skew_analyzer import (
    analyze_tables_skew,
    get_last_skew_results,
    run_skew_job,
    get_skew_results_by_job,
    get_skew_summary_by_job,
    get_skew_result_segments,
    get_latest_problem_skew_results,
)
from modules.object_tree import get_object_tree

from modules.reorganize import (
    get_reorganize_targets,
    run_reorganize_job,
    get_distribution_recommendation,
    apply_distribution_and_reorganize,
)


from modules.gpcopy_stage import staged_source_leaves
from modules.gpcopy import (
    run_gpcopy_job,
    build_gpcopy_date_include_json_preview,
    build_retry_config,
    build_stage_resume_config,
    create_continue_job,
    drop_job_stage_tables,
    clear_window_in_dest,
    get_date_columns_for_table,
    get_gpcopy_date_columns,
    validate_window_bound,
)

from modules.dashboard import get_session_limits_stats

import json as _json
from datetime import datetime as _datetime

import scheduler as gpm_scheduler
import scheduler_store
from modules.date_window import resolve_date_window

# Реестр раннеров для планировщика (spec §5): job_type -> существующая функция.
gpm_scheduler.register_runner("gpcopy", run_gpcopy_job)
gpm_scheduler.register_runner("gpcopy_date", run_gpcopy_job)
gpm_scheduler.register_runner("vacuum", run_vacuum_analyze_job)
gpm_scheduler.register_runner("skew", run_skew_job)
gpm_scheduler.register_runner("reorganize", run_reorganize_job)

from modules.gpcopy_increment import (
    run_gpcopy_increment_job,
    get_dest_watermark,
    build_increment_items,
)
from modules.gpcopy_partition import (
    run_gpcopy_partition_diff_job,
    diff_partitions,
)

gpm_scheduler.register_runner("gpcopy_increment", run_gpcopy_increment_job)
gpm_scheduler.register_runner("gpcopy_partition_diff", run_gpcopy_partition_diff_job)
gpm_scheduler.register_runner("gpcopy_sync", run_gpcopy_sync_job)

from modules.sync_transport import pick_transport, run_copy_pipe_job

gpm_scheduler.register_runner("copy_pipe", run_copy_pipe_job)

from modules.gpbackup import (
    list_backups as list_backup_records,
    run_gpbackup_job,
    run_gprestore_job,
)

gpm_scheduler.register_runner("gpbackup", run_gpbackup_job)
gpm_scheduler.register_runner("gprestore", run_gprestore_job)

from modules.pg_backup import run_pg_dump_job, run_pg_restore_job

gpm_scheduler.register_runner("pg_dump", run_pg_dump_job)
gpm_scheduler.register_runner("pg_restore", run_pg_restore_job)

from modules.smart_sync import run_smart_sync_job

gpm_scheduler.register_runner("smart_sync", run_smart_sync_job)


app = Flask(__name__)

# вкладка Kafka живёт отдельным Blueprint: app.py и так слишком большой
from kafka_routes import kafka_bp  # noqa: E402
from auth_routes import auth_bp  # noqa: E402
from users_routes import users_bp  # noqa: E402

app.register_blueprint(kafka_bp)
app.register_blueprint(auth_bp)
app.register_blueprint(users_bp)

from modules.web_auth import (  # noqa: E402
    in_scope, install_auth, job_in_scope, schedule_in_scope, scope_connections,
)

install_auth(app)


# Все четырнадцать мест в app.py читают список кластеров через это имя.
# Фильтр здесь, в одной точке, надёжнее четырнадцати правок: новый
# маршрут получит его даром, а забыть его будет уже негде.
_all_connections = list_connections


def list_connections():  # noqa: F811
    return scope_connections(_all_connections())


def _skew_results_in_scope(results):
    """Результаты анализа перекоса только по выданным кластерам."""
    return [
        r for r in results
        if in_scope([r["connection_id"]] if r.get("connection_id") else [])
    ]


def _latest_skew_job_in_scope():
    """Последний анализ перекоса, который пользователю можно видеть."""
    job = get_latest_job("skew")

    if job is None or job_in_scope(job):
        return job

    for candidate in list_recent_jobs(["skew"], 100):
        if job_in_scope(candidate):
            return get_job(candidate["id"])

    return None


@app.route("/")
@app.route("/dashboard")
def dashboard_page():
    connections = list_connections()
    last_results = _skew_results_in_scope(get_last_skew_results(limit=1000))
    latest_skew_job = _latest_skew_job_in_scope()

    skew_summary = build_skew_dashboard_summary(last_results)

    return render_template(
        "dashboard.html",
        connections=connections,
        last_results=last_results,
        latest_skew_job=latest_skew_job,
        skew_summary=skew_summary,
    )


@app.route("/connections")
def connections_page():
    # у каждого тулкита свои подключения: pg - только PostgreSQL,
    # gp (по умолчанию) - все остальные
    toolkit = (request.args.get("toolkit") or "gp").strip().lower()

    if toolkit not in ("gp", "pg"):
        toolkit = "gp"

    connections = [
        c for c in list_connections()
        if ((c.get("db_type") or "greenplum") == "postgres") == (toolkit == "pg")
    ]

    return render_template(
        "connections.html",
        connections=connections,
        toolkit=toolkit,
    )


@app.route("/connections/add", methods=["POST"])
def add_connection():
    data = request.form.to_dict()
    # возвращаемся на страницу того тулкита, откуда добавляли
    toolkit = (data.pop("toolkit", "") or "gp").strip().lower()

    if toolkit not in ("gp", "pg"):
        toolkit = "gp"

    if toolkit == "pg":
        data["db_type"] = "postgres"

    try:
        create_connection(data)
        return redirect(url_for("connections_page", toolkit=toolkit))
    except Exception as e:
        connections = [
            c for c in list_connections()
            if ((c.get("db_type") or "greenplum") == "postgres")
            == (toolkit == "pg")
        ]
        return render_template(
            "connections.html",
            connections=connections,
            toolkit=toolkit,
            error=str(e),
        )


@app.route("/connections/delete/<int:connection_id>", methods=["POST"])
def remove_connection(connection_id):
    toolkit = (request.form.get("toolkit") or "gp").strip().lower()
    delete_connection(connection_id)
    return redirect(url_for("connections_page",
                            toolkit=toolkit if toolkit == "pg" else None))


@app.route("/objects")
def objects_page():
    connections = list_connections()
    return render_template(
        "objects.html",
        connections=connections,
    )


@app.route("/api/connections")
def api_connections():
    return jsonify(
        {
            "ok": True,
            "connections": list_connections(),
        }
    )


@app.route("/api/connections/<int:connection_id>/test", methods=["POST"])
def api_test_connection(connection_id):
    result = test_gp_connection(connection_id)
    return jsonify(result)


# Карта «хост сегмента -> основной IP» для gpcopy, когда этот кластер —
# приёмник (modules/gpcopy_ip_map.py).
@app.route("/api/connections/<int:connection_id>/segment-ip-map",
           methods=["GET", "POST"])
def api_segment_ip_map(connection_id):
    if request.method == "GET":
        return jsonify({"ok": True, "entries": get_ip_map(connection_id)})

    data = request.get_json(silent=True) or {}

    try:
        entries = save_ip_map(connection_id, data.get("entries") or [])
    except LookupError as e:
        return jsonify({"ok": False, "message": str(e)}), 404
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "entries": entries})


@app.route("/api/connections/<int:connection_id>/segment-hosts")
def api_segment_hosts(connection_id):
    """Хосты сегментов из gp_segment_configuration — только чтение."""
    try:
        conn = open_gp_connection(connection_id)
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    try:
        conn.set_session(readonly=True, autocommit=True)
        hosts = list_segment_hosts(conn)
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    finally:
        conn.close()

    return jsonify({"ok": True, "hosts": hosts})


@app.route("/api/objects/tree")
def api_objects_tree():
    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify(
            {
                "ok": False,
                "message": "connection_id обязателен",
            }
        ), 400

    try:
        tree = get_object_tree(connection_id)
        return jsonify(
            {
                "ok": True,
                "tree": tree,
            }
        )
    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/skew")
def skew_page():
    return redirect(url_for("maintenance_page"))


@app.route("/api/skew/analyze", methods=["POST"])
def api_skew_analyze():
    data = request.get_json(silent=True) or {}

    connection_id = data.get("connection_id")
    tables = data.get("tables") or []

    if not connection_id:
        return jsonify(
            {
                "ok": False,
                "message": "connection_id обязателен",
            }
        ), 400

    if not tables:
        return jsonify(
            {
                "ok": False,
                "message": "Не выбраны таблицы",
            }
        ), 400

    try:
        results = analyze_tables_skew(
            connection_id=int(connection_id),
            tables=tables,
        )

        return jsonify(
            {
                "ok": True,
                "results": results,
            }
        )

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/api/skew/results")
def api_skew_results():
    limit = request.args.get("limit", 100, type=int)

    return jsonify(
        {
            "ok": True,
            "results": _skew_results_in_scope(get_last_skew_results(limit)),
        }
    )

@app.route("/api/skew/start", methods=["POST"])
def api_skew_start():
    data = request.get_json(silent=True) or {}

    connection_id = (
        data.get("connection_id")
        or data.get("source_connection_id")
        or data.get("connectionId")
    )

    tables = data.get("tables") or data.get("selected_tables") or []

    if not connection_id:
        return jsonify({
            "ok": False,
            "message": "connection_id is required",
        }), 400

    if not tables:
        return jsonify({
            "ok": False,
            "message": "tables is empty",
        }), 400

    try:
        # items создаёт сам create_job из config.tables (action = SKEW);
        # раньше здесь был второй create_job_items - каждая таблица
        # попадала в задачу дважды и анализировалась повторно
        job_id = create_job(
            job_type="skew",
            connection_id=int(connection_id),
            config={
                "connection_id": int(connection_id),
                "action": "SKEW",
                "tables": tables,
            },
        )

        import threading

        threading.Thread(
            target=run_skew_job,
            args=(job_id,),
            daemon=True,
        ).start()

        return jsonify({
            "ok": True,
            "job_id": job_id,
            "message": "Skew job started",
        })

    except Exception as e:
        import traceback

        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500

@app.route("/api/jobs/<int:job_id>")
def api_get_job(job_id):
    job = get_job(job_id)

    if not job:
        return jsonify(
            {
                "ok": False,
                "message": "Job not found",
            }
        ), 404

    return jsonify(
        {
            "ok": True,
            "job": job,
        }
    )

def _gpcopy_targets(raw, selected):
    """
    Карта «таблица источника -> таблица приёмника» из запроса (поле
    targets), проверенная на выборе именно этого запроса. Пустая — {}.
    ValueError с текстом для человека — маршрут отвечает 400.
    """
    from modules.sync_targets import normalize_targets

    return normalize_targets(raw, selected)


def _gpcopy_ddl_targets(data, tables):
    """targets для подготовки приёмника: {} без карты, иначе — по tables."""
    return _gpcopy_targets(data.get("targets"), tables)


@app.route("/api/gpcopy/precheck", methods=["POST"])
def api_gpcopy_precheck():
    """Предпроверка DDL: сравнение колонок источника и приёмника."""
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if not data.get("source_connection_id") or not data.get("dest_connection_id"):
        return jsonify({"ok": False,
                        "message": "source и dest подключения обязательны"}), 400

    if not tables:
        return jsonify({"ok": False, "message": "Не выбраны таблицы"}), 400

    try:
        from modules.ddl_check import precheck_tables

        targets = _gpcopy_ddl_targets(data, tables)
        result = precheck_tables(
            data["source_connection_id"], data["dest_connection_id"], tables,
            **({"targets": targets} if targets else {})
        )
        return jsonify({"ok": True, **result})
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/add-columns", methods=["POST"])
def api_gpcopy_add_columns():
    """Досоздать в приёмнике колонки, которых не хватает до источника."""
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if not data.get("dest_connection_id") or not tables:
        return jsonify({"ok": False,
                        "message": "dest_connection_id и tables обязательны"}), 400

    try:
        from modules.ddl_check import add_missing_columns

        targets = _gpcopy_ddl_targets(data, tables)
        results = add_missing_columns(
            data["dest_connection_id"], tables,
            **({"targets": targets} if targets else {})
        )
        return jsonify({
            "ok": True,
            "results": results,
            "added": sum(r["added"] for r in results),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/create-tables", methods=["POST"])
def api_gpcopy_create_tables():
    """Создать в приёмнике объекты, которых там нет (по DDL источника)."""
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if (not data.get("source_connection_id")
            or not data.get("dest_connection_id") or not tables):
        return jsonify({"ok": False,
                        "message": "source, dest и tables обязательны"}), 400

    try:
        from modules.ddl_check import create_missing_objects

        targets = _gpcopy_ddl_targets(data, tables)
        results = create_missing_objects(
            data["source_connection_id"], data["dest_connection_id"], tables,
            **({"targets": targets} if targets else {})
        )
        return jsonify({
            "ok": True,
            "results": results,
            "created": sum(1 for r in results
                           if r["ok"] and not r.get("skipped")),
            # партиции, которые создал их корень, — не отдельные объекты
            "covered": sum(1 for r in results if r.get("skipped")),
            "statements": sum(r["statements"] for r in results),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/create-partitions", methods=["POST"])
def api_gpcopy_create_partitions():
    """
    Досоздать в приёмнике партиции, которых не хватает до источника.
    С job_id — по упавшим строкам запуска: там сами партиции, не корни.
    """
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []
    job_id = data.get("job_id")

    if job_id:
        from modules.sync_targets import is_mapped

        job = get_job(int(job_id))

        if not job or not job_in_scope(job):
            return jsonify({"ok": False, "message": "Задача не найдена"}), 404

        config = _json.loads(job.get("config_json") or "{}")
        targets = config.get("targets") or {}
        data["source_connection_id"] = config.get("source_connection_id")
        data["dest_connection_id"] = config.get("dest_connection_id")
        # таблицы, которые грузятся в другую таблицу, готовятся отдельно
        tables = [
            {"schema": i["schema_name"], "table": i["table_name"]}
            for i in get_job_items(int(job_id))
            if i["status"] == "failed"
            and not is_mapped(targets, i["schema_name"], i["table_name"])
        ]

    if (not data.get("source_connection_id")
            or not data.get("dest_connection_id") or not tables):
        return jsonify({"ok": False,
                        "message": "source, dest и tables обязательны"}), 400

    try:
        from modules.ddl_check import create_missing_partitions

        res = create_missing_partitions(
            data["source_connection_id"], data["dest_connection_id"], tables,
            limit=int(data.get("limit") or 0),
            offset=int(data.get("offset") or 0),
            **({"from_leaves": True} if job_id else {}))
        results = res["results"]
        return jsonify({
            "ok": True,
            "results": results,
            "remaining": res["remaining"],
            "created": sum(1 for r in results if r["ok"]),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/rename-columns", methods=["POST"])
def api_gpcopy_rename_columns():
    """Привести имена колонок приёмника к именам источника."""
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if not data.get("dest_connection_id") or not tables:
        return jsonify({"ok": False,
                        "message": "dest_connection_id и tables обязательны"}), 400

    try:
        from modules.ddl_check import apply_column_renames

        targets = _gpcopy_ddl_targets(data, tables)
        results = apply_column_renames(
            data["dest_connection_id"], tables,
            **({"targets": targets} if targets else {})
        )
        return jsonify({
            "ok": True,
            "results": results,
            "renamed": sum(r["renamed"] for r in results),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/recreate-tables", methods=["POST"])
def api_gpcopy_recreate_tables():
    """
    Пересоздать таблицы в приёмнике по DDL источника (DROP + CREATE).
    Разрушает данные в приёмнике — вызывается только по явной команде
    пользователя из интерфейса.
    """
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if (not data.get("source_connection_id")
            or not data.get("dest_connection_id") or not tables):
        return jsonify({"ok": False,
                        "message": "source, dest и tables обязательны"}), 400

    try:
        from modules.ddl_check import recreate_tables

        targets = _gpcopy_ddl_targets(data, tables)
        results = recreate_tables(
            data["source_connection_id"], data["dest_connection_id"], tables,
            **({"targets": targets} if targets else {})
        )
        return jsonify({
            "ok": True,
            "results": results,
            "created": sum(1 for r in results if r["ok"]),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/fix-deps", methods=["POST"])
def api_gpcopy_fix_deps():
    """Досоздать в приёмнике зависимости: расширения, функции, sequences."""
    data = request.get_json(silent=True) or {}
    tables = data.get("tables") or []

    if (not data.get("source_connection_id")
            or not data.get("dest_connection_id") or not tables):
        return jsonify({"ok": False,
                        "message": "source, dest и tables обязательны"}), 400

    try:
        from modules.ddl_check import apply_dependency_fixes

        results = apply_dependency_fixes(
            data["source_connection_id"], data["dest_connection_id"], tables,
        )
        return jsonify({
            "ok": True,
            "results": results,
            "created": sum(1 for r in results if r["ok"]),
            "failed": sum(1 for r in results if not r["ok"]),
        })
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/retry-failed", methods=["POST"])
def api_gpcopy_retry_failed():
    """Новая задача только по упавшим партициям исходной gpcopy-задачи."""
    data = request.get_json(silent=True) or {}
    job_id = data.get("job_id")

    if not job_id:
        return jsonify({"ok": False, "message": "job_id обязателен"}), 400

    job = get_job(int(job_id))

    if not job:
        return jsonify({"ok": False, "message": "Задача не найдена"}), 404

    # партиционная задача падает так же и хранит тот же список упавших
    if job.get("job_type") not in ("gpcopy", "gpcopy_partition_diff"):
        return jsonify({
            "ok": False,
            "message": "Дозагрузка упавших доступна для полного копирования "
                       "и синхронизации партиций",
        }), 400

    config = _json.loads(job.get("config_json") or "{}")
    failed_leaves = [tuple(p) for p in (config.get("failed_leaves") or [])]

    # партиции, шедшие через промежуточные таблицы, дозагружаются в них же,
    # а потом всё переливается в цель
    kept = config.get("stage_kept") or []

    if kept:
        staged = staged_source_leaves(kept)
        others = [p for p in failed_leaves if p not in staged]
        started = []

        resume_id = create_job(
            job_type="gpcopy",
            connection_id=job.get("connection_id"),
            config=dict(build_stage_resume_config(config, kept),
                        retry_of_job_id=int(job_id)),
        )
        started.append(resume_id)

        # промежуточные таблицы теперь принадлежат дозагрузке
        config.pop("stage_kept", None)
        update_job_config(int(job_id), config)

        threading.Thread(target=run_gpcopy_job, args=(resume_id,),
                         daemon=True).start()

        message = ("Дозагрузка через сохранённые промежуточные таблицы "
                   "запущена: #{}".format(resume_id))

        if others:
            try:
                retry_config = build_retry_config(
                    config, others,
                    existing_mode=data.get("existing_mode") or "truncate",
                )
                retry_config["retry_of_job_id"] = int(job_id)
                other_id = create_job(job_type="gpcopy",
                                      connection_id=job.get("connection_id"),
                                      config=retry_config)
                create_job_items(job_id=other_id, items=[
                    {"schema_name": t["schema"], "table_name": t["table"],
                     "action": "GPCOPY RETRY"}
                    for t in retry_config.get("selected_tables") or []
                ])
                threading.Thread(target=run_gpcopy_job, args=(other_id,),
                                 daemon=True).start()
                started.append(other_id)
                message += "; остальные упавшие — #{}".format(other_id)
            except ValueError as e:
                message += "; остальные упавшие не дозагружены: {}".format(e)

        return jsonify({"ok": True, "job_id": resume_id,
                        "job_ids": started,
                        "total_items": len(kept), "message": message})

    if not failed_leaves:
        return jsonify({
            "ok": False,
            "message": "У задачи нет сохранённого списка упавших партиций "
                       "(она запускалась до этой версии или упала целиком) — "
                       "перезапусти копирование обычным способом",
        }), 400

    try:
        retry_config = build_retry_config(
            config, failed_leaves,
            existing_mode=data.get("existing_mode") or "truncate",
        )
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    retry_config["retry_of_job_id"] = int(job_id)

    new_job_id = create_job(
        job_type="gpcopy",
        connection_id=job.get("connection_id"),
        config=retry_config,
    )

    # льём ровно то, что осталось после отсева готового и родителей
    retry_tables = retry_config.get("selected_tables") or []

    create_job_items(
        job_id=new_job_id,
        items=[
            {
                "schema_name": t["schema"],
                "table_name": t["table"],
                "action": "GPCOPY RETRY",
            }
            for t in retry_tables
        ],
    )

    threading.Thread(
        target=run_gpcopy_job,
        args=(new_job_id,),
        daemon=True,
    ).start()

    return jsonify({
        "ok": True,
        "job_id": new_job_id,
        "total_items": len(retry_tables),
        "message": "Дозагрузка {} объектов запущена (из {} упавших записей "
                   "в логе)".format(len(retry_tables), len(failed_leaves)),
    })


@app.route("/api/gpcopy/continue", methods=["POST"])
def api_gpcopy_continue():
    """Продолжить остановленную/упавшую gpcopy: только то, что не доехало."""
    data = request.get_json(silent=True) or {}

    try:
        job_id = int(data.get("job_id") or 0)
    except (TypeError, ValueError):
        job_id = 0

    if not job_id:
        return jsonify({"ok": False, "message": "job_id обязателен"}), 400

    job = get_job(job_id)

    if not job or not job_in_scope(job):
        return jsonify({"ok": False, "message": "Задача не найдена"}), 404

    try:
        new_id, left = create_continue_job(job_id)
    except LookupError as e:
        return jsonify({"ok": False, "message": str(e)}), 404
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 409

    runner = (run_gpcopy_partition_diff_job
              if job.get("job_type") == "gpcopy_partition_diff"
              else run_gpcopy_job)
    threading.Thread(target=runner, args=(new_id,), daemon=True).start()

    return jsonify({
        "ok": True, "job_id": new_id, "total_items": len(left),
        "message": "Продолжение #{}: осталось {} объектов".format(
            new_id, len(left)),
    })


# ------------------------------------------------------------------
# Умная синхронизация: планы, анализ «что изменилось», запуск, расписание
# ------------------------------------------------------------------

def _smart_plan_or_404(plan_id):
    from modules import smart_sync

    plan = smart_sync.get_plan(plan_id)

    if not plan:
        return None, (jsonify({"ok": False, "message": "План не найден"}), 404)

    if not in_scope([plan["source_connection_id"], plan["dest_connection_id"]]):
        return None, (jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403)

    return plan, None


def _smart_plan_view(plan):
    from modules import smart_sync

    out = dict(plan)
    out["schedules"] = {
        str(w): {"id": s["id"], "cron": s["cron_expr"], "enabled": bool(s["enabled"]),
                 "next_run_at": s.get("next_run_at"), "last_status": s.get("last_status"),
                 "last_job_id": s.get("last_job_id")}
        for w, s in smart_sync.plan_schedules(plan["id"]).items()
    }
    return out


@app.route("/smart-sync")
def smart_sync_page():
    return render_template("smart_sync.html", connections=list_connections())


@app.route("/api/smart-sync/plans", methods=["GET", "POST"])
def api_smart_sync_plans():
    from job_manager import current_username
    from modules import smart_sync

    if request.method == "GET":
        plans = [p for p in smart_sync.list_plans()
                 if in_scope([p["source_connection_id"], p["dest_connection_id"]])]
        return jsonify({"ok": True, "plans": [_smart_plan_view(p) for p in plans],
                        "defaults": smart_sync.DEFAULT_SETTINGS})

    data = request.get_json(silent=True) or {}

    if not in_scope([data.get("source_connection_id"), data.get("dest_connection_id")]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        plan_id = smart_sync.save_plan(data, user=current_username())
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "plan": _smart_plan_view(smart_sync.get_plan(plan_id))})


@app.route("/api/smart-sync/plans/<int:plan_id>", methods=["PUT", "DELETE"])
def api_smart_sync_plan(plan_id):
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    if request.method == "DELETE":
        smart_sync.drop_schedules(plan_id)
        smart_sync.delete_plan(plan_id)
        return jsonify({"ok": True})

    data = request.get_json(silent=True) or {}

    if not in_scope([data.get("source_connection_id"), data.get("dest_connection_id")]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        smart_sync.save_plan(data, plan_id=plan_id)
        plan = smart_sync.get_plan(plan_id)

        # расписание уже стоит — время волн могло поменяться
        if smart_sync.plan_schedules(plan_id):
            smart_sync.apply_schedules(plan)
    except (ValueError, LookupError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "plan": _smart_plan_view(plan)})


@app.route("/api/smart-sync/plans/<int:plan_id>/analyze", methods=["POST"])
def api_smart_sync_analyze(plan_id):
    """Что изменилось на проде с прошлой синхронизации — только чтение."""
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    data = request.get_json(silent=True) or {}

    # идёт в фоне: результат сохраняется и переживает перезагрузку страницы
    analysis = smart_sync.start_analysis(plan, full=bool(data.get("full")))
    return jsonify({"ok": True, "analysis": analysis})


@app.route("/api/smart-sync/plans/<int:plan_id>/analysis")
def api_smart_sync_analysis(plan_id):
    """Последняя проверка плана (идёт / готова / ошибка)."""
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    return jsonify({"ok": True, "analysis": smart_sync.get_analysis(plan_id),
                    "plan_updated_at": plan.get("updated_at")})


@app.route("/api/smart-sync/plans/<int:plan_id>/progress")
def api_smart_sync_progress(plan_id):
    """Ход последних запусков волн плана: что уже засинхронизировано, на лету."""
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    return jsonify({"ok": True, "waves": smart_sync.run_progress(plan_id)})


@app.route("/api/smart-sync/plans/<int:plan_id>/run", methods=["POST"])
def api_smart_sync_run(plan_id):
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    data = request.get_json(silent=True) or {}

    try:
        wave = int(data.get("wave") or 0)
    except (TypeError, ValueError):
        wave = -1

    if not 0 <= wave < len(plan["settings"]["waves"]):
        return jsonify({"ok": False, "message": "Нет такой волны"}), 400

    twin = smart_sync._live_twin(plan_id, wave)

    if twin:
        return jsonify({"ok": False, "message": "Эта волна уже идёт: задача #{}".format(twin)}), 409

    config = {"plan_id": plan_id, "wave": wave,
              "source_connection_id": plan["source_connection_id"],
              "dest_connection_id": plan["dest_connection_id"]}

    if data.get("full"):
        config["full"] = True

    job_id = create_job("smart_sync", plan["source_connection_id"], config)
    threading.Thread(target=smart_sync.run_smart_sync_job, args=(job_id,),
                     daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id})


@app.route("/api/smart-sync/jobs/<int:job_id>/continue", methods=["POST"])
def api_smart_sync_continue(job_id):
    """Продолжить прерванный/остановленный запуск волны с оставшихся таблиц."""
    from job_manager import get_job
    from modules import smart_sync

    job = get_job(job_id)

    if not job or job.get("job_type") != "smart_sync":
        return jsonify({"ok": False, "message": "Запуск не найден"}), 404

    try:
        cfg = _json.loads(job.get("config_json") or "{}")
    except ValueError:
        cfg = {}

    plan, err = _smart_plan_or_404(int(cfg.get("plan_id") or 0))

    if err:
        return err

    try:
        smart_sync.continue_job(job_id)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 409

    threading.Thread(target=smart_sync.run_smart_sync_job, args=(job_id,),
                     daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id})


@app.route("/api/smart-sync/plans/<int:plan_id>/schedule", methods=["POST", "DELETE"])
def api_smart_sync_schedule(plan_id):
    from modules import smart_sync

    plan, err = _smart_plan_or_404(plan_id)

    if err:
        return err

    if request.method == "DELETE":
        smart_sync.drop_schedules(plan_id)
        return jsonify({"ok": True, "plan": _smart_plan_view(plan)})

    data = request.get_json(silent=True) or {}

    try:
        made = smart_sync.apply_schedules(plan, days=data.get("days") or "*",
                                          enabled=data.get("enabled", True))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "schedules": made, "plan": _smart_plan_view(plan)})


@app.route("/api/sync/lock-settings", methods=["GET", "POST"])
def api_sync_lock_settings():
    """
    Сторож блокировок синхронизации (GPCOPY, по ключу): сколько ждать чужую
    блокировку, сколько раз догружать отложенное, чей ETL в приоритете.
    """
    from modules import lock_guard
    from job_manager import current_username

    if request.method == "POST":
        try:
            settings = lock_guard.save_settings(
                request.get_json(silent=True) or {}, user=current_username())
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400
    else:
        settings = lock_guard.load_settings()

    return jsonify({
        "ok": True,
        "settings": settings,
        "priority_text": "\n".join(
            lock_guard.rule_label(r) for r in settings["priority"]),
    })


@app.route("/api/gpcopy/jobs/<int:job_id>/drop-stages", methods=["POST"])
def api_gpcopy_drop_stages(job_id):
    """
    «Удалить промежуточные»: у завершённой задачи удалить в приёмнике её
    промежуточные таблицы (сохранённые для дозагрузки и брошенные). Таблицы,
    которые держат другие задачи (идущая дозагрузка), не трогаются.
    """
    job = get_job(job_id)

    if not job or not job_in_scope(job):
        return jsonify({"ok": False, "message": "Задача не найдена"}), 404

    if job.get("status") in ("queued", "pending", "running", "stopping"):
        return jsonify({"ok": False, "message":
                        "Задача ещё идёт — её промежуточные таблицы нужны ей. "
                        "Останови её или дождись конца"}), 409

    config = _json.loads(job.get("config_json") or "{}")

    try:
        dropped, skipped, errors = drop_job_stage_tables(
            job_id, config, list_stage_holder_jobs())
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500

    if errors:
        return jsonify({"ok": False, "message":
                        "Удалено {}, не удалось {}: {}".format(
                            dropped, len(errors), "; ".join(errors[:3]))}), 500

    update_job_config(job_id, config)

    if dropped:
        message = "Удалено промежуточных таблиц: {}".format(dropped)
    else:
        message = "Промежуточных таблиц этой задачи в приёмнике нет"

    if skipped:
        message += ("; {} не тронуто — их держит дозагрузка, удаляй "
                    "из её карточки".format(skipped))

    return jsonify({"ok": True, "dropped": dropped, "skipped": skipped,
                    "message": message})


@app.route("/api/jobs/<int:job_id>/status")
def api_job_status(job_id):
    job = get_job(job_id)

    if not job:
        return jsonify(
            {
                "ok": False,
                "message": "Job not found",
            }
        ), 404

    items = get_job_items(job_id)

    total = len(items)
    done = len([i for i in items if i.get("status") == "done"])
    failed = len([i for i in items if i.get("status") == "failed"])
    skipped = len([i for i in items if i.get("status") == "skipped"])
    running = len([i for i in items if i.get("status") == "running"])

    finished = done + failed + skipped

    percent = 0

    if total > 0:
        percent = round((finished * 100.0) / total, 2)

    return jsonify(
        {
            "ok": True,
            "job": job,
            "items": items,
            "summary": {
                "total": total,
                "done": done,
                "failed": failed,
                "skipped": skipped,
                "running": running,
                "finished": finished,
                "percent": percent,
            },
        }
    )

@app.route("/api/jobs/<int:job_id>/items")
def api_get_job_items(job_id):
    return jsonify(
        {
            "ok": True,
            "items": get_job_items(job_id),
        }
    )


@app.route("/api/jobs/<int:job_id>/stop", methods=["POST"])
def api_stop_job(job_id):
    try:
        job = get_job(job_id)

        if not job:
            return jsonify({
                "ok": False,
                "message": "Job not found",
            }), 404

        # get_job() всегда отдаёт dict (job_manager.get_job)
        status = job.get("status")

        if status in ("done", "failed", "cancelled", "interrupted"):
            return jsonify({
                "ok": True,
                "message": "Job already finished",
                "job_id": job_id,
                "status": status,
            })

        # Важно: ставим stop flag, а не убиваем Flask/thread напрямую
        request_stop_job(job_id)

        return jsonify({
            "ok": True,
            "job_id": job_id,
            "message": "Stop requested",
        })

    except Exception as e:
        import traceback

        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500


def _read_job_log(job_id, tail_bytes=200000):
    """Хвост файла лога задачи: (текст, путь, размер) или (None, путь, 0)."""
    job = get_job(job_id)

    if not job:
        return None, None, 0

    path = job.get("log_file")

    if not path or not os.path.exists(path):
        return None, path, 0

    size = os.path.getsize(path)

    with open(path, "rb") as fh:
        if tail_bytes and size > tail_bytes:
            fh.seek(size - tail_bytes)
            # первая строка после seek почти наверняка обрезана
            fh.readline()

        data = fh.read()

    return data.decode("utf-8", "replace"), path, size


@app.route("/api/jobs/<int:job_id>/log")
def api_job_log(job_id):
    """Полный лог внешнего инструмента (gpcopy / gpbackup / pg_dump)."""
    full = request.args.get("full") == "1"
    text, path, size = _read_job_log(job_id, 0 if full else 200000)

    if text is None:
        return jsonify({
            "ok": False,
            "path": path,
            "message": ("Файл лога недоступен: " + str(path)) if path
                       else "Лог не найден — задача его не оставила",
        }), 404

    from modules.gpcopy import extract_failure_cause

    return jsonify({
        "ok": True,
        "path": path,
        "size": size,
        "truncated": (not full) and size > 200000,
        "text": text,
        "cause": extract_failure_cause(text),
    })


@app.route("/api/jobs/<int:job_id>/log.txt")
def api_job_log_download(job_id):
    """Скачать лог целиком — чтобы приложить к тикету."""
    text, _path, _size = _read_job_log(job_id, 0)

    if text is None:
        return jsonify({"ok": False, "message": "Лог не найден"}), 404

    return app.response_class(
        text,
        mimetype="text/plain; charset=utf-8",
        headers={
            "Content-Disposition":
                'attachment; filename="job_{}.log"'.format(job_id),
        },
    )


@app.route("/api/jobs/<int:job_id>/skew-results")
def api_get_job_skew_results(job_id):
    try:
        results = get_skew_results_by_job(job_id)
        summary = get_skew_summary_by_job(job_id)

        return jsonify(
            {
                "ok": True,
                "results": results,
                "summary": summary,
            }
        )
    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/api/jobs/latest/skew")
def api_get_latest_skew_job():
    job = _latest_skew_job_in_scope()

    if not job:
        return jsonify(
            {
                "ok": False,
                "message": "No skew job found",
            }
        ), 404

    return jsonify(
        {
            "ok": True,
            "job": job,
        }
    )


@app.route("/api/jobs/active")
def api_get_active_jobs():
    job_type = request.args.get("job_type")

    return jsonify(
        {
            "ok": True,
            "jobs": [j for j in get_active_jobs(job_type) if job_in_scope(j)],
        }
    )


@app.route("/api/jobs/recent")
def api_jobs_recent():
    types_arg = (request.args.get("types") or "").strip()
    job_types = [t.strip() for t in types_arg.split(",") if t.strip()] or None
    limit = request.args.get("limit", 20, type=int)

    # copy_pipe идёт и из Greenplum Toolkit (одна сторона — Postgres), и из
    # Postgres Toolkit, поэтому по типу задачи ленты не разделить. Решают
    # кластеры: есть Greenplum — это лента Greenplum, иначе — Postgres
    toolkit = (request.args.get("toolkit") or "").strip().lower()
    if toolkit not in ("gp", "pg"):
        toolkit = None

    jobs = list_recent_jobs(
        job_types, min(limit * 5, 100) if toolkit else limit)

    # задачи на невыданных кластерах в ленту не попадают
    jobs = [j for j in jobs if job_in_scope(j)]

    # источник → назначение для ленты запусков; config_json наружу
    # не отдаём (там огромные списки таблиц)
    try:
        conn_names = {c["id"]: c["name"] for c in list_connections()}
    except Exception:
        conn_names = {}

    # тип кластера не секрет, а без полного списка задача на недоступном
    # пользователю кластере попадала бы не в свою ленту
    try:
        conn_types = {
            c["id"]: (c.get("db_type") or "greenplum")
            for c in _all_connections()
        }
    except Exception:
        conn_types = {}

    for j in jobs:
        try:
            cfg = _json.loads(j.pop("config_json", None) or "{}")
        except Exception:
            cfg = {}

        src = cfg.get("source_connection_id") or j.get("connection_id")
        dst = cfg.get("dest_connection_id")

        try:
            j["source_name"] = conn_names.get(int(src)) if src else None
        except Exception:
            j["source_name"] = None
        try:
            j["dest_name"] = conn_names.get(int(dst)) if dst else None
        except Exception:
            j["dest_name"] = None

        # операция задачи (VACUUM / ANALYZE / …) — для ленты запусков
        j["action"] = cfg.get("action")

        # сохранённые промежуточные таблицы (дозагрузка или удаление)
        j["stage_kept"] = len(cfg.get("stage_kept") or [])

        # задача грузила через промежуточные таблицы — у завершённой
        # их можно удалить, если они остались в приёмнике
        j["stage_used"] = bool(
            cfg.get("stage_kept") or cfg.get("stage_merges")
            or cfg.get("stage_resume") or cfg.get("targets")
            or cfg.get("common_columns"))

        # «Продолжить»: чем продолжена и в каком режиме шла задача
        j["continued_by"] = cfg.get("continued_by")
        j["continue_of"] = cfg.get("continue_of_job_id")
        j["copy_mode"] = cfg.get("mode") or cfg.get("copy_mode") or ""

        # продолжение синхронизации партиций: что именно доливается
        if (j.get("continue_of")
                and j.get("job_type") == "gpcopy_partition_diff"):
            j["continue_parts"] = {
                "left": len(cfg.get("partitions") or []),
                "copied": cfg.get("continue_copied"),
                "recompute": bool(cfg.get("recompute")),
            }

        # ежедневная синхронизация: сводка волны и её план
        if cfg.get("smart") is not None or j.get("job_type") == "smart_sync":
            from modules.smart_sync import batch_summary

            smart = dict(cfg.get("smart") or {})
            batch = batch_summary(smart)

            # карты «лист → таблица» идущих пачек ленте не нужны
            smart.pop("batch", None)
            smart.pop("active", None)

            if batch:
                smart["batch"] = batch

            j["smart"] = smart if cfg.get("smart") is not None else None
            j["plan_id"] = cfg.get("plan_id")

        # сторож блокировок: отложенное, пауза ради ETL, догрузка
        lock = cfg.get("lock_state")

        if lock:
            j["lock"] = {k: v for k, v in lock.items()
                         if k not in ("leaf_roots", "left_leaves")}

        sides = []
        for side in (src, dst):
            try:
                if side:
                    sides.append(conn_types.get(int(side), "greenplum"))
            except (TypeError, ValueError):
                pass

        j["toolkit"] = "gp" if (not sides or "greenplum" in sides) else "pg"

    if toolkit:
        jobs = [j for j in jobs if j["toolkit"] == toolkit][:limit]

    return jsonify({
        "ok": True,
        "jobs": jobs,
    })


@app.route("/api/skew-results/<int:result_id>/segments")
def api_get_skew_result_segments(result_id):
    try:
        data = get_skew_result_segments(result_id)

        if not data:
            return jsonify(
                {
                    "ok": False,
                    "message": "Skew result not found",
                }
            ), 404

        return jsonify(
            {
                "ok": True,
                "result": data["result"],
                "segments": data["segments"],
            }
        )

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/reorganize")
def reorganize_page():
    return redirect(url_for("maintenance_page"))


@app.route("/api/reorganize/start", methods=["POST"])
def api_start_reorganize():
    try:
        payload = request.get_json() or {}

        connection_id = payload.get("connection_id")
        selected_tables = payload.get("tables") or []

        if not connection_id:
            return jsonify(
                {
                    "ok": False,
                    "message": "connection_id is required",
                }
            ), 400

        if not selected_tables:
            return jsonify(
                {
                    "ok": False,
                    "message": "No tables selected",
                }
            ), 400

        expanded_tables = []

        for item in selected_tables:
            schema_name = item.get("schema")
            table_name = item.get("table")

            if not schema_name or not table_name:
                continue

            targets = get_reorganize_targets(
                connection_id=connection_id,
                schema_name=schema_name,
                table_name=table_name,
            )

            for target in targets:
                key = "{}.{}".format(
                    target["schema_name"],
                    target["table_name"],
                )

                expanded_tables.append(
                    {
                        "schema": target["schema_name"],
                        "table": target["table_name"],
                        "full_name": key,
                    }
                )

        unique_tables = []
        seen = set()

        for item in expanded_tables:
            key = "{}.{}".format(item["schema"], item["table"])

            if key in seen:
                continue

            seen.add(key)
            unique_tables.append(item)

        if not unique_tables:
            return jsonify(
                {
                    "ok": False,
                    "message": "No reorganize targets found",
                }
            ), 400  
      
        job_id = create_job(
            job_type="reorganize",
            connection_id=connection_id,
            config={
                "source": "web",
                "selected_tables": selected_tables,
                "expanded_tables": unique_tables,
            },
        )       

        create_job_items(
            job_id=job_id,
            items=[
                {
                    "schema_name": item["schema"],
                    "table_name": item["table"],
                    "action": "REORGANIZE",
                }
                for item in unique_tables
            ],
        )  

        #run_background_job(
        #    target=run_reorganize_job,
        #    args=(job_id,),
        #)

        threading.Thread(
            target=run_reorganize_job,
            args=(job_id,),
            daemon=True
        ).start()

        return jsonify(
            {
                "ok": True,
                "job_id": job_id,
                "total_items": len(unique_tables),
            }
        )

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500    


@app.route("/api/reorganize/recommendation", methods=["POST"])
def api_reorganize_recommendation():
    try:
        data = request.get_json(force=True)

        connection_id = data.get("connection_id")
        schema_name = data.get("schema_name")
        table_name = data.get("table_name")

        if not connection_id or not schema_name or not table_name:
            return jsonify(
                {
                    "ok": False,
                    "message": "connection_id, schema_name, table_name are required",
                }
            ), 400

        result = get_distribution_recommendation(
            connection_id=connection_id,
            schema_name=schema_name,
            table_name=table_name,
        )

        return jsonify(result)

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/api/reorganize/apply-distribution", methods=["POST"])
def api_reorganize_apply_distribution():
    try:
        data = request.get_json(force=True)

        connection_id = data.get("connection_id")
        schema_name = data.get("schema_name")
        table_name = data.get("table_name")
        distribution_type = data.get("distribution_type")
        columns = data.get("columns") or []

        if not connection_id or not schema_name or not table_name or not distribution_type:
            return jsonify(
                {
                    "ok": False,
                    "message": "connection_id, schema_name, table_name, distribution_type are required",
                }
            ), 400

        result = apply_distribution_and_reorganize(
            connection_id=connection_id,
            schema_name=schema_name,
            table_name=table_name,
            distribution_type=distribution_type,
            columns=columns,
        )

        return jsonify(result)

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500

@app.route("/maintenance")
def maintenance_page():
    connections = list_connections()

    last_results = get_last_skew_results(limit=1000)
    problem_skew_results = get_latest_problem_skew_results(limit=500)

    latest_skew_job = get_latest_job("skew")
    latest_reorganize_job = get_latest_job("reorganize")

    return render_template(
        "maintenance.html",
        connections=connections,
        last_results=last_results,
        problem_skew_results=problem_skew_results,
        latest_skew_job=latest_skew_job,
        latest_reorganize_job=latest_reorganize_job,
    )

def build_skew_dashboard_summary(results):
    summary = {
        "total": 0,
        "ok": 0,
        "warning": 0,
        "critical": 0,
        "empty": 0,
        "failed": 0,
        "interrupted": 0,
        "max_skew": 0,
        "avg_skew": 0,
    }

    if not results:
        return summary

    total_skew = 0

    for r in results:
        summary["total"] += 1

        status = str(r.get("status") or "").upper()

        if status == "OK":
            summary["ok"] += 1
        elif status == "WARNING":
            summary["warning"] += 1
        elif status == "CRITICAL":
            summary["critical"] += 1
        elif status == "EMPTY":
            summary["empty"] += 1
        elif status == "FAILED":
            summary["failed"] += 1
        elif status == "INTERRUPTED":
            summary["interrupted"] += 1

        skew = float(r.get("skew_ratio") or 0)
        total_skew += skew

        if skew > summary["max_skew"]:
            summary["max_skew"] = skew

    summary["avg_skew"] = round(total_skew / summary["total"], 4)

    return summary

@app.route("/vacuum")
def vacuum_page():
    connections = list_connections()

    latest_vacuum_job = get_latest_job("vacuum_analyze")

    return render_template(
        "vacuum.html",
        connections=connections,
        latest_vacuum_job=latest_vacuum_job,
    )

@app.route("/api/vacuum/advisor")
def api_vacuum_advisor():
    """Ассистент: рекомендации VACUUM/ANALYZE по статистике таблиц."""
    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        from modules.vacuum_advisor import advise

        return jsonify(advise(connection_id))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/vacuum/start", methods=["POST"])
def api_vacuum_start():
    data = request.get_json(silent=True) or {}

    connection_id = data.get("connection_id")
    selected_tables = data.get("tables") or []
    action = data.get("action") or "VACUUM_ANALYZE"

    if not connection_id:
        return jsonify(
            {
                "ok": False,
                "message": "connection_id is required",
            }
        ), 400

    if not selected_tables:
        return jsonify(
            {
                "ok": False,
                "message": "Не выбраны таблицы",
            }
        ), 400

    allowed_actions = [
        "VACUUM",
        "VACUUM_FULL",
        "ANALYZE",
        "VACUUM_ANALYZE",
        "VACUUM_FREEZE",
    ]

    action = str(action).upper().strip()

    if action not in allowed_actions:
        return jsonify(
            {
                "ok": False,
                "message": "Unknown action: {}".format(action),
            }
        ), 400

    try:
        unique_tables = []
        seen = set()

        for item in selected_tables:
            schema_name = None
            table_name = None
            item_action = None

            if isinstance(item, dict):
                schema_name = item.get("schema") or item.get("schema_name")
                table_name = item.get("table") or item.get("table_name")
                # своя операция у таблицы (ассистент): валидируем так же
                item_action = str(item.get("action") or "").upper().strip()

            elif isinstance(item, str):
                value = item.strip()

                if "." in value:
                    parts = value.split(".", 1)
                    schema_name = parts[0].strip().strip('"')
                    table_name = parts[1].strip().strip('"')

            if not schema_name or not table_name:
                continue

            key = "{}.{}".format(schema_name, table_name)

            if key in seen:
                continue

            seen.add(key)

            entry = {
                "schema": schema_name,
                "table": table_name,
            }

            if item_action and item_action in allowed_actions:
                entry["action"] = item_action

            unique_tables.append(entry)

        if not unique_tables:
            return jsonify(
                {
                    "ok": False,
                    "message": "Нет корректных таблиц для запуска",
                }
            ), 400

        try:
            workers = int(data.get("workers") or 1)
        except Exception:
            workers = 1

        job_id = create_job(
            job_type="vacuum_analyze",
            connection_id=int(connection_id),
            config={
                "source": "web",
                "action": action,
                "workers": max(1, min(workers, 8)),
                "tables": unique_tables,
            },
        )

        threading.Thread(
            target=run_vacuum_analyze_job,
            args=(job_id,),
            daemon=True,
        ).start()

        return jsonify(
            {
                "ok": True,
                "job_id": job_id,
                "total_items": len(unique_tables),
                "action": action,
            }
        )

    except Exception as e:
        return jsonify(
            {
                "ok": False,
                "message": str(e),
            }
        ), 500


@app.route("/gpcopy")
def gpcopy_page():
    # синхронизация строго внутри тулкита: pg - только PostgreSQL,
    # gp (по умолчанию) - Greenplum и прочие не-PG
    toolkit = (request.args.get("toolkit") or "gp").strip().lower()

    if toolkit not in ("gp", "pg"):
        toolkit = "gp"

    connections = [
        c for c in list_connections()
        if ((c.get("db_type") or "greenplum") == "postgres") == (toolkit == "pg")
    ]

    return render_template(
        "gpcopy_pipeline.html",
        connections=connections,
        toolkit=toolkit,
    )




@app.route("/api/gpcopy/start", methods=["POST"])
def api_gpcopy_start():
    data = request.get_json(silent=True) or {}

    source_connection_id = data.get("source_connection_id")
    dest_connection_id = data.get("dest_connection_id")
    selected_tables = data.get("tables") or []

    gpcopy_path = data.get("gpcopy_path") or "/usr/local/gpdb/greenplum-db/bin/gpcopy"
    jobs = data.get("jobs") or 4
    on_segment_threshold = data.get("on_segment_threshold")
    extra_args = data.get("extra_args") or ""

    target_schema = data.get("target_schema") or ""
    target_table_mode = data.get("target_table_mode") or "same"

    truncate = bool(data.get("truncate"))
    drop = bool(data.get("drop"))
    append = bool(data.get("append"))
    skip_existing = bool(data.get("skip_existing"))
    analyze = bool(data.get("analyze"))
    dry_run = bool(data.get("dry_run"))
    validate_count = bool(data.get("validate_count"))

    if not source_connection_id:
        return jsonify({
            "ok": False,
            "message": "source_connection_id is required",
        }), 400

    if not dest_connection_id:
        return jsonify({
            "ok": False,
            "message": "dest_connection_id is required",
        }), 400

    if not selected_tables:
        return jsonify({
            "ok": False,
            "message": "Не выбраны таблицы",
        }), 400

    try:
        source_connection_id = int(source_connection_id)
        dest_connection_id = int(dest_connection_id)
    except Exception:
        return jsonify({
            "ok": False,
            "message": "connection_id должен быть числом",
        }), 400

    # ---------------------------------------------------------
    # ВАЖНО:
    # Убираем дубли выбранных таблиц.
    # Иногда frontend отправляет одну и ту же таблицу 2 раза:
    # например при выборе schema checkbox + table checkbox.
    # ---------------------------------------------------------
    unique_tables = []
    seen = set()

    for item in selected_tables:
        # На случай если frontend отправил строку "schema.table"
        if isinstance(item, str):
            parts = item.split(".", 1)
            if len(parts) != 2:
                continue

            schema_name = parts[0].strip()
            table_name = parts[1].strip()
        else:
            schema_name = item.get("schema") or item.get("schema_name")
            table_name = item.get("table") or item.get("table_name")

        if not schema_name or not table_name:
            continue

        key = (schema_name, table_name)

        if key in seen:
            continue

        seen.add(key)

        unique_tables.append({
            "schema": schema_name,
            "table": table_name,
        })

    if not unique_tables:
        return jsonify({
            "ok": False,
            "message": "После очистки дублей не осталось таблиц для gpcopy",
        }), 400

    # куда грузить: карта «источник -> цель» (общая для gpcopy и copy_pipe;
    # copy_pipe читает её из config["targets"] в sync_transport)
    try:
        targets = _gpcopy_targets(data.get("targets"), unique_tables)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    try:
        config = {
            "source_connection_id": source_connection_id,
            "dest_connection_id": dest_connection_id,
            "selected_tables": selected_tables,
            "expanded_tables": unique_tables,

            "gpcopy_path": gpcopy_path,
            "jobs": int(jobs),
            "on_segment_threshold": on_segment_threshold,
            "extra_args": extra_args,

            "target_schema": target_schema,
            "target_table_mode": target_table_mode,

            "truncate": truncate,
            "drop": drop,
            "append": append,
            "skip_existing": skip_existing,
            "analyze": analyze,
            "dry_run": dry_run,
            "validate_count": validate_count,
        }

        # без карты конфиг прежний — ключ появляется только с целями
        if targets:
            config["targets"] = targets

        # «Только общие колонки»: таблицы с другими колонками в приёмнике —
        # через промежуточные таблицы (ключ — только когда включено)
        if bool(data.get("common_columns")):
            config["common_columns"] = True

        # выбор транспорта по типам СУБД: gpcopy для GP→GP,
        # copy_pipe (COPY-стрим) для PG↔PG / PG↔GP
        from modules.connections import get_connection_by_id as _conn_cfg

        src_cfg = _conn_cfg(source_connection_id) or {}
        dst_cfg = _conn_cfg(dest_connection_id) or {}
        transport = pick_transport(
            src_cfg.get("db_type"), dst_cfg.get("db_type")
        )

        if transport == "copy_pipe":
            job_type = "copy_pipe"
            runner = run_copy_pipe_job
            action = "COPY"
        else:
            job_type = "gpcopy"
            runner = run_gpcopy_job
            action = "GPCOPY"

            # цель с картой создаётся заранее: skip-existing дал бы done
            # без данных, а без режима gpcopy упал бы — 400 до задачи
            from modules.gpcopy import check_mapped_flags

            check_mapped_flags(config, targets)

        job_id = create_job(
            job_type=job_type,
            connection_id=source_connection_id,
            config=config,
        )

        create_job_items(
            job_id=job_id,
            items=[
                {
                    "schema_name": item["schema"],
                    "table_name": item["table"],
                    "action": action,
                }
                for item in unique_tables
            ],
        )

        threading.Thread(
            target=runner,
            args=(job_id,),
            daemon=True,
        ).start()

        return jsonify({
            "ok": True,
            "job_id": job_id,
            "transport": transport,
            "total_items": len(unique_tables),
            "message": "%s job started" % job_type,
        })

    except ValueError as e:
        return jsonify({
            "ok": False,
            "message": str(e),
        }), 400

    except Exception as e:
        return jsonify({
            "ok": False,
            "message": str(e),
        }), 500

    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500

@app.route("/api/dashboard/session-limits")
def api_dashboard_session_limits():
    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({
            "ok": False,
            "message": "connection_id is required",
        }), 400

    try:
        data = get_session_limits_stats(connection_id)

        return jsonify({
            "ok": True,
            "summary": data["summary"],
            "rows": data["rows"],
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "message": str(e),
        }), 500

    except Exception as e:
        return jsonify({
            "ok": False,
            "message": str(e),
        }), 500

@app.route("/api/gpcopy/date-columns")
def api_gpcopy_date_columns():
    connection_id = request.args.get("connection_id", type=int)
    schema_name = request.args.get("schema")
    table_name = request.args.get("table")

    if not connection_id:
        return jsonify({
            "ok": False,
            "message": "connection_id обязателен",
        }), 400

    if not schema_name or not table_name:
        return jsonify({
            "ok": False,
            "message": "schema and table are required",
        }), 400

    try:
        columns = get_gpcopy_date_columns(
            connection_id=connection_id,
            schema_name=schema_name,
            table_name=table_name,
        )

        return jsonify({
            "ok": True,
            "columns": columns,
        })

    except Exception as e:
        import traceback

        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500

@app.route("/api/gpcopy/preview-date-json", methods=["POST"])
def api_gpcopy_preview_date_json():
    data = request.get_json(silent=True) or {}

    try:
        include_json = build_gpcopy_date_include_json_preview(data)

        return jsonify({
            "ok": True,
            "include_json": include_json,
        })

    except Exception as e:
        return jsonify({
            "ok": False,
            "message": str(e),
        }), 400

# ------------------------------------------------------------------
# Postgres Toolkit: сравнение двух баз PostgreSQL (задача pg_compare)
# ------------------------------------------------------------------

import modules.pg_compare as pg_compare  # noqa: E402
import modules.pg_sync_common as pg_sync_common  # noqa: E402


def _pg_compare_pair(data):
    """(source_id, dest_id, None) или (None, None, текст ошибки)."""
    try:
        source_id = int(data.get("source_connection_id"))
        dest_id = int(data.get("dest_connection_id"))
    except (TypeError, ValueError):
        return None, None, "Выберите источник и приёмник"

    if source_id == dest_id:
        return None, None, ("Источник и приёмник совпадают — "
                            "выберите разные подключения")

    try:
        pg_sync_common.pg_connection_cfg(source_id)
        pg_sync_common.pg_connection_cfg(dest_id)
    except ValueError as e:
        return None, None, str(e)

    return source_id, dest_id, None


def _pg_compare_payload(job):
    # все таблицы, которые сейчас сравнивают воркеры; current — первая из
    # них (поле для прежних клиентов)
    running = [{"schema": item["schema_name"], "table": item["table_name"]}
               for item in get_job_items(job["id"])
               if item["status"] == "running"]

    # таблицы, которые сейчас сравниваются по диапазонам: chunked —
    # {checked, total, mismatched}; в results то же поле по итогу таблицы
    progress = pg_compare.chunk_progress(job["id"])
    for entry in running:
        chunked = progress.get((entry["schema"], entry["table"]))
        if chunked:
            entry["chunked"] = chunked

    return {"ok": True, "job": job, "running": running,
            "current": running[0] if running else None,
            "results": pg_compare.get_results(job["id"])}


@app.route("/api/pg/compare/start", methods=["POST"])
def api_pg_compare_start():
    data = request.get_json(silent=True) or {}

    source_id, dest_id, error = _pg_compare_pair(data)
    if error:
        return jsonify({"ok": False, "message": error}), 400

    schemas = data.get("schemas") or []
    tables = data.get("tables") or []

    if not isinstance(schemas, list) or not isinstance(tables, list):
        return jsonify({"ok": False,
                        "message": "Неверный формат выбора схем и таблиц"}), 400

    if not schemas and not tables:
        return jsonify({"ok": False,
                        "message": "Не выбраны ни схемы, ни таблицы"}), 400

    try:
        parallel = pg_compare.parse_parallel(data.get("parallel"))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    # карта «таблица источника -> таблица приёмника»; ключи проверяются по
    # раскрытому выбору в expand_selection (normalize_targets)
    raw_targets = data.get("targets")
    if raw_targets not in (None, "", {}) and not isinstance(raw_targets, dict):
        return jsonify({"ok": False, "message": "targets должен быть объектом "
                                                "{\"schema.table\": "
                                                "\"schema.table\"}"}), 400
    target_kw = {"targets": raw_targets} if raw_targets else {}

    # схема раскрывается в момент старта: состав сверяется с каталогом
    conns = []
    try:
        conns.append(pg_sync_common.open_pg(source_id, readonly=True))
        conns.append(pg_sync_common.open_pg(dest_id))
        expanded = pg_compare.expand_selection(conns[0], conns[1],
                                               schemas, tables, **target_kw)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False,
                        "message": "Не удалось прочитать каталог: %s" % e}), 502
    finally:
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass

    if not expanded:
        return jsonify({"ok": False,
                        "message": "В выбранных схемах нет таблиц"}), 400

    config = {
        "source_connection_id": source_id,
        "dest_connection_id": dest_id,
        "schemas": schemas,
        "selected_tables": tables,
        "tables": expanded,
        "parallel": parallel,
        "item_action": "COMPARE",
    }

    # нормализованная карта — из строк выбора (без карты поля нет вовсе)
    targets = {"%s.%s" % (t["schema"], t["table"]): t["target"]
               for t in expanded if t.get("target")}
    if targets:
        config["targets"] = targets

    # строки задачи create_job заводит сам по config["tables"]
    job_id = create_job(
        job_type="pg_compare",
        connection_id=source_id,
        config=config,
    )

    threading.Thread(
        target=pg_compare.run_pg_compare_job,
        args=(job_id,),
        daemon=True,
    ).start()

    return jsonify({"ok": True, "job_id": job_id,
                    "total_items": len(expanded)})


@app.route("/api/pg/compare/results")
def api_pg_compare_results():
    job_id = request.args.get("job_id", type=int)
    if not job_id:
        return jsonify({"ok": False, "message": "Не указан job_id"}), 400

    job = get_job(job_id)
    if not job or job.get("job_type") != "pg_compare" or not job_in_scope(job):
        return jsonify({"ok": False, "message": "Сравнение не найдено"}), 404

    return jsonify(_pg_compare_payload(job))


@app.route("/api/pg/compare/latest")
def api_pg_compare_latest():
    source_id = request.args.get("source_connection_id", type=int)
    dest_id = request.args.get("dest_connection_id", type=int)

    if not source_id or not dest_id:
        return jsonify({"ok": False,
                        "message": "Выберите источник и приёмник"}), 400

    job = pg_compare.latest_compare_job(source_id, dest_id)
    if not job:
        return jsonify({"ok": True, "job": None, "current": None,
                        "running": [], "results": []})

    return jsonify(_pg_compare_payload(job))


@app.route("/api/pg/compare/<int:job_id>/export.xlsx")
def api_pg_compare_export(job_id):
    import modules.pg_compare_export as pg_compare_export

    job = get_job(job_id)
    if not job or job.get("job_type") != "pg_compare" or not job_in_scope(job):
        return jsonify({"ok": False, "message": "Сравнение не найдено"}), 404

    filter_name = (request.args.get("filter") or "all").strip()
    if filter_name not in pg_compare_export.FILTERS:
        return jsonify({"ok": False,
                        "message": "Неизвестный фильтр: %s" % filter_name}), 400

    output, filename = pg_compare_export.build_export(
        job, filter_name, (request.args.get("q") or "").strip())

    return send_file(
        output,
        as_attachment=True,
        download_name=filename,
        mimetype="application/vnd.openxmlformats-officedocument."
                 "spreadsheetml.sheet",
    )


# ------------------------------------------------------------------
# Postgres Toolkit: загрузка разницы / полная загрузка (задача pg_diff_load)
# ------------------------------------------------------------------

import modules.pg_diff_load as pg_diff_load  # noqa: E402

# при каком статусе сравнения таблице доступно действие
PG_DIFF_LOAD_STATUSES = {
    "diff": ("differs", "same"),
    "full": ("differs", "same", "duplicate_keys"),
    "create": ("no_dest",),
}

# diff и create — только по законченному сравнению
PG_DIFF_LOAD_COMPARE_FINISHED = ("done", "failed", "cancelled")


class _PgDiffLoadError(ValueError):
    """Ошибка валидации запроса загрузки — ответ 400."""


def _pg_diff_load_tables(raw):
    """[{schema, table, action}] без повторов или _PgDiffLoadError."""
    if not isinstance(raw, list) or not raw:
        raise _PgDiffLoadError("Не выбраны таблицы для загрузки")

    out = []
    seen = set()

    for item in raw:
        item = item if isinstance(item, dict) else {}
        schema, table = item.get("schema"), item.get("table")

        if not isinstance(schema, str) or not isinstance(table, str) \
                or not schema.strip() or not table.strip():
            raise _PgDiffLoadError("Таблица указана без схемы или имени")

        schema, table = schema.strip(), table.strip()
        action = item.get("action")

        if action not in pg_diff_load.ACTIONS:
            raise _PgDiffLoadError("Неизвестное действие «%s» для %s.%s"
                                   % (action, schema, table))

        if (schema, table) in seen:
            raise _PgDiffLoadError("Таблица %s.%s указана дважды"
                                   % (schema, table))

        seen.add((schema, table))
        out.append({"schema": schema, "table": table, "action": action})

    return out


def _pg_diff_load_from_compare(compare_job_id, source_id, dest_id, tables):
    """
    Ключи и ожидаемые числа — из результатов сравнения, не с клиента.
    -> (tables для config, expected)
    """
    try:
        compare_job_id = int(compare_job_id)
    except (TypeError, ValueError):
        raise _PgDiffLoadError("Неверный номер сравнения")

    job = get_job(compare_job_id)
    if not job or job.get("job_type") != "pg_compare" or not job_in_scope(job):
        raise _PgDiffLoadError("Сравнение #%d не найдено" % compare_job_id)

    try:
        config = _json.loads(job.get("config_json") or "{}")
        same_pair = (int(config.get("source_connection_id")) == source_id
                     and int(config.get("dest_connection_id")) == dest_id)
    except (TypeError, ValueError):
        same_pair = False

    if not same_pair:
        raise _PgDiffLoadError("Сравнение #%d сделано для другой пары "
                               "подключений" % compare_job_id)

    # пока сравнение идёт, его результаты неполные
    if any(t["action"] in ("diff", "create") for t in tables) \
            and job.get("status") not in PG_DIFF_LOAD_COMPARE_FINISHED:
        raise _PgDiffLoadError(
            "Сравнение #%d ещё не завершено (статус «%s») — дождитесь его "
            "окончания" % (compare_job_id, job.get("status")))

    # последняя строка по таблице — актуальная
    results = {(r["schema"], r["table"]): r
               for r in pg_compare.get_results(compare_job_id)}
    out, expected = [], []

    for t in tables:
        name = "%s.%s" % (t["schema"], t["table"])
        row = results.get((t["schema"], t["table"]))

        if not row:
            raise _PgDiffLoadError("Таблицы %s нет в результатах сравнения "
                                   "#%d" % (name, compare_job_id))

        if row["status"] not in PG_DIFF_LOAD_STATUSES[t["action"]]:
            raise _PgDiffLoadError(
                "Таблица %s: статус сравнения «%s» — действие «%s» "
                "недоступно" % (name, row["status"], t["action"]))

        entry = dict(
            t,
            key_columns=(list(row.get("key_columns") or [])
                         if t["action"] == "diff" else []),
            key_source=row.get("key_source") if t["action"] == "diff" else None,
            in_dst=t["action"] != "create",
        )
        # куда грузить — как сравнивали: карта targets задачи сравнения
        target = _pg_compare_targets(config).get(name)
        if target:
            entry["target"] = target
        out.append(entry)
        expected.append({"schema": t["schema"], "table": t["table"],
                         "to_insert": row.get("to_insert"),
                         "to_update": row.get("to_update"),
                         "to_delete": row.get("to_delete")})

    return out, expected


def _pg_compare_targets(config):
    """Карта targets из конфига задачи сравнения ({} — без карты)."""
    targets = (config or {}).get("targets") or {}
    return targets if isinstance(targets, dict) else {}


def _pg_diff_load_targets(raw, tables, compare_job_id=None):
    """
    Карта targets загрузки. Со сравнением — его карта; пришедшая в запросе
    карта должна с ней совпадать по выбранным таблицам, иначе ошибка.
    Без сравнения — карта запроса (normalize_targets по выбранным таблицам).
    -> {"schema.table": "schema.table"} или _PgDiffLoadError.
    """
    from modules.sync_targets import normalize_targets

    if raw not in (None, "", {}) and not isinstance(raw, dict):
        raise _PgDiffLoadError("targets должен быть объектом "
                               "{\"schema.table\": \"schema.table\"}")

    chosen = ["%s.%s" % (t["schema"], t["table"]) for t in tables]

    if compare_job_id is None:
        try:
            return normalize_targets(raw, chosen)
        except ValueError as e:
            raise _PgDiffLoadError(str(e))

    job = get_job(int(compare_job_id)) or {}
    try:
        config = _json.loads(job.get("config_json") or "{}")
    except ValueError:
        config = {}

    own = {k: v for k, v in _pg_compare_targets(config).items()
           if k in chosen}

    # пустая карта запроса — «не прислали»: грузим туда, с чем сравнивали
    if raw not in (None, "", {}):
        # карта клиента может быть шире загрузки: ключи сверяются со всеми
        # таблицами сравнения
        compared = [{"schema": t.get("schema"), "table": t.get("table")}
                    for t in config.get("tables") or []
                    if isinstance(t, dict)]
        try:
            asked = normalize_targets(raw, compared + chosen)
        except ValueError as e:
            raise _PgDiffLoadError(str(e))

        asked = {k: v for k, v in asked.items() if k in chosen}
        if asked != own:
            diff = sorted(k for k in set(asked) | set(own)
                          if asked.get(k) != own.get(k))
            raise _PgDiffLoadError(
                "Карта «куда грузить» отличается от сравнения #%d (%s) — "
                "загрузка идёт в те таблицы, с которыми сравнивали. "
                "Повторите сравнение с новой картой."
                % (int(compare_job_id), ", ".join(diff)))

    return own


@app.route("/api/pg/diff-load/start", methods=["POST"])
def api_pg_diff_load_start():
    data = request.get_json(silent=True) or {}

    source_id, dest_id, error = _pg_compare_pair(data)
    if error:
        return jsonify({"ok": False, "message": error}), 400

    delete_missing = data.get("delete_missing", False)
    if not isinstance(delete_missing, bool):
        return jsonify({"ok": False, "message": "Флаг delete_missing должен "
                                                "быть true или false"}), 400

    compare_job_id = data.get("compare_job_id")
    if compare_job_id in ("", 0):
        compare_job_id = None

    try:
        tables = _pg_diff_load_tables(data.get("tables"))

        if compare_job_id is not None:
            tables, expected = _pg_diff_load_from_compare(
                compare_job_id, source_id, dest_id, tables)
            compare_job_id = int(compare_job_id)
        elif any(t["action"] != "full" for t in tables):
            raise _PgDiffLoadError(
                "Без сравнения доступна только полная загрузка "
                "(TRUNCATE + INSERT)")

        # куда грузить: карта сравнения (запрос не может её подменить)
        # или, без сравнения, карта запроса
        targets = _pg_diff_load_targets(data.get("targets"), tables,
                                        compare_job_id)
    except _PgDiffLoadError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    if compare_job_id is None:
        # без сравнения имена сверяются с каталогом источника; таблицы,
        # которых нет в приёмнике, раннер пропустит с сообщением
        conns = []
        try:
            conns.append(pg_sync_common.open_pg(source_id, readonly=True))
            conns.append(pg_sync_common.open_pg(dest_id))
            # in_dst — по цели карты, если она задана
            target_kw = {"targets": targets} if targets else {}
            expanded = pg_compare.expand_selection(conns[0], conns[1], [],
                                                   tables, **target_kw)
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400
        except Exception as e:
            return jsonify({"ok": False, "message": "Не удалось прочитать "
                                                    "каталог: %s" % e}), 502
        finally:
            for conn in conns:
                try:
                    conn.close()
                except Exception:
                    pass

        tables = []
        for t in expanded:
            entry = {"schema": t["schema"], "table": t["table"],
                     "action": "full", "key_columns": [], "key_source": None,
                     "in_dst": bool(t["in_dst"])}
            if t.get("target"):
                entry["target"] = t["target"]
            tables.append(entry)
        expected = []

        # карта — только по таблицам, что остались после раскрытия
        kept = {"%s.%s" % (t["schema"], t["table"]) for t in tables}
        targets = {k: v for k, v in targets.items() if k in kept}

    config = {
        "source_connection_id": source_id,
        "dest_connection_id": dest_id,
        "compare_job_id": compare_job_id,
        "delete_missing": delete_missing,
        "tables": tables,
        "expected": expected,
    }
    if targets:
        config["targets"] = targets

    # строки задачи create_job заводит сам по config["tables"] (action — свой)
    job_id = create_job(
        job_type="pg_diff_load",
        connection_id=source_id,
        config=config,
    )

    threading.Thread(
        target=pg_diff_load.run_pg_diff_load_job,
        args=(job_id,),
        daemon=True,
    ).start()

    return jsonify({"ok": True, "job_id": job_id, "total_items": len(tables)})


@app.route("/api/gpcopy/start-date", methods=["POST"])
def api_gpcopy_start_date():
    data = request.get_json(silent=True) or {}

    source_connection_id = (
        data.get("source_connection_id")
        or data.get("connection_id")
    )

    dest_connection_id = (
        data.get("dest_connection_id")
        or data.get("destination_connection_id")
        or data.get("target_connection_id")
    )

    table_configs = (
        data.get("table_configs")
        or data.get("tables")
        or []
    )

    date_from = data.get("date_from")
    date_to = data.get("date_to")

    if not source_connection_id:
        return jsonify({
            "ok": False,
            "message": "source_connection_id is required",
        }), 400

    if not dest_connection_id:
        return jsonify({
            "ok": False,
            "message": "dest_connection_id is required",
        }), 400

    if not table_configs:
        return jsonify({
            "ok": False,
            "message": "table_configs is empty",
        }), 400

    # Перевёрнутое окно раньше доходило до задания и падало уже там
    # («Пустое окно» в clear_window_in_dest). Отказываем до создания задачи.
    # Заодно граница проходит формат YYYY-MM-DD[ HH:MM[:SS]] до того, как
    # попадёт в текст SELECT ниже.
    if date_from or date_to:
        try:
            date_from = validate_window_bound(date_from, "«С»")
            date_to = validate_window_bound(date_to, "«По»")
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

        if date_from >= date_to:
            return jsonify({
                "ok": False,
                "message": (
                    "Пустое окно дат: «С» ({}) должна быть раньше «По» ({}). "
                    "«По» не включается — для одного дня укажи следующий "
                    "день.".format(date_from, date_to)
                ),
            }), 400

    normalized_tables = []

    for item in table_configs:
        source = item.get("source")
        dest = item.get("dest") or item.get("target")
        sql = item.get("sql")

        schema_name = (
            item.get("schema")
            or item.get("schema_name")
            or item.get("source_schema")
        )

        table_name = (
            item.get("table")
            or item.get("table_name")
            or item.get("source_table")
        )

        date_column = item.get("date_column")

        if not source:
            if schema_name and table_name:
                source = '{}.{}'.format(schema_name, table_name)

        if not dest:
            dest = source

        if not source:
            return jsonify({
                "ok": False,
                "message": "source is required for one table",
                "item": item,
            }), 400

        if not dest:
            return jsonify({
                "ok": False,
                "message": "dest is required for {}".format(source),
                "item": item,
            }), 400

        if not sql:
            if not date_column:
                return jsonify({
                    "ok": False,
                    "message": "date_column is required for {}".format(source),
                    "item": item,
                }), 400

            if not date_from or not date_to:
                return jsonify({
                    "ok": False,
                    "message": "date_from/date_to are required",
                    "item": item,
                }), 400

            sql = "SELECT * FROM {} WHERE {} >= '{}' AND {} < '{}'".format(
                source,
                date_column,
                date_from,
                date_column,
                date_to,
            )

        normalized_tables.append({
            "source": source,
            "dest": dest,
            "sql": sql,
            "schema": schema_name,
            "table": table_name,
            "date_column": date_column,
        })

    # куда грузить: у таблицы с картой dest — цель (по ней же идёт очистка
    # окна); выбор для проверки — таблицы именно этого запроса
    from modules.gpcopy import _config_table_pair

    date_pairs = [_config_table_pair(t) for t in normalized_tables]

    try:
        date_targets = _gpcopy_targets(
            data.get("targets"),
            ["{}.{}".format(s, t) for s, t in date_pairs if s and t],
        )
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    for item, (schema_name, table_name) in zip(normalized_tables, date_pairs):
        target = date_targets.get("{}.{}".format(schema_name, table_name))

        if target:
            item["dest"] = target

    try:
        # gpcopy требует ровно один из флагов skip-existing/truncate/drop/append.
        # Для среза по датам дефолт — append (догрузка периода, остальные
        # данные назначения не трогаем).
        flag_chosen = any(
            bool(data.get(k))
            for k in ("append", "truncate", "drop", "skip_existing")
        )

        # «Окно с очисткой»: диапазон снимается в приёмнике перед загрузкой,
        # поэтому вставка обязана быть append. С truncate задача стёрла бы
        # таблицу целиком, а не окно, и очистка теряет всякий смысл.
        window_cleanup = bool(data.get("window_cleanup"))

        if window_cleanup and any(
                bool(data.get(k))
                for k in ("truncate", "drop", "skip_existing")):
            return jsonify({
                "ok": False,
                "message": "window_cleanup несовместим с truncate, drop и "
                           "skip_existing: очищается окно, а не таблица",
            }), 400

        date_config = {
            # run_gpcopy_job включает JSON-срезы только на mode="date_filter"
            "mode": "date_filter",
            "source_connection_id": int(source_connection_id),
            "dest_connection_id": int(dest_connection_id),
            "destination_connection_id": int(dest_connection_id),

            "table_configs": normalized_tables,

            "date_from": date_from,
            "date_to": date_to,
            "window_cleanup": window_cleanup,

            "jobs": data.get("jobs") or 4,
            "on_segment_threshold": data.get("on_segment_threshold", -1),

            "append": bool(data.get("append")) or window_cleanup
                      or not flag_chosen,
            "truncate": bool(data.get("truncate")),
            "drop": bool(data.get("drop")),
            "skip_existing": bool(data.get("skip_existing")),
            "no_ownership": bool(data.get("no_ownership")),
            "analyze": bool(data.get("analyze")),
            "dry_run": bool(data.get("dry_run")),
        }

        # без карты конфиг прежний — ключ появляется только с целями
        if date_targets:
            date_config["targets"] = date_targets

            # skip-existing пропустил бы заранее созданную цель без данных
            from modules.gpcopy import check_mapped_flags

            try:
                check_mapped_flags(date_config, date_targets)
            except ValueError as e:
                return jsonify({"ok": False, "message": str(e)}), 400

        job_id = create_job(
            job_type="gpcopy",
            connection_id=int(source_connection_id),
            config=date_config,
        )

        create_job_items(
            job_id=job_id,
            items=[
                {
                    "schema_name": item.get("schema") or item["source"].split(".")[0],
                    "table_name": item.get("table") or item["source"].split(".")[-1],
                    "action": "GPCOPY DATE",
                }
                for item in normalized_tables
            ],
        )

        import threading

        threading.Thread(
            target=run_gpcopy_job,
            args=(job_id,),
            daemon=True,
        ).start()

        return jsonify({
            "ok": True,
            "job_id": job_id,
            "total_items": len(normalized_tables),
            "message": "GPCOPY by date started",
        })

    except Exception as e:
        import traceback

        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500

def get_app_sqlite_path():
    # Единый источник пути к БД (config.SQLITE_DB_PATH), подменяемый в тестах.
    return config.SQLITE_DB_PATH


def sqlite_rows(query, params=None):
    conn = sqlite3.connect(get_app_sqlite_path())
    conn.row_factory = sqlite3.Row

    try:
        cur = conn.cursor()
        cur.execute(query, params or [])
        rows = cur.fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()

@app.route("/api/jobs/<int:job_id>/skew-export.xlsx")
def api_export_skew_job_excel(job_id):
    try:
        job_rows = sqlite_rows(
            """
            SELECT *
            FROM jobs
            WHERE id = ?
            """,
            [job_id]
        )

        if not job_rows:
            return jsonify({
                "ok": False,
                "message": "Job not found",
            }), 404

        job = job_rows[0]

        items = sqlite_rows(
            """
            SELECT *
            FROM job_items
            WHERE job_id = ?
            ORDER BY id
            """,
            [job_id]
        )

        results = sqlite_rows(
            """
            SELECT *
            FROM skew_results
            WHERE job_id = ?
            ORDER BY schema_name, table_name
            """,
            [job_id]
        )

        result_map = {}

        for row in results:
            key = "{}.{}".format(
                row.get("schema_name"),
                row.get("table_name")
            )
            result_map[key] = row

        wb = Workbook()
        ws = wb.active
        ws.title = "Skew Analysis"

        headers = [
            "Job ID",
            "Schema",
            "Table",
            "Item Status",
            "Skew Status",
            "Skew Ratio",
            "Total Rows",
            "Segment Count",
            "Empty Segments",
            "Max Rows",
            "Min Rows",
            "Duration Seconds",
            "Error",
        ]

        ws.append(headers)

        header_fill = PatternFill("solid", fgColor="1F4E78")
        header_font = Font(color="FFFFFF", bold=True)

        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="center", vertical="center")

        for item in items:
            schema_name = (
                item.get("schema_name")
                or item.get("schema")
                or ""
            )

            table_name = (
                item.get("table_name")
                or item.get("table")
                or ""
            )

            key = "{}.{}".format(schema_name, table_name)
            skew = result_map.get(key, {})

            total_rows = skew.get("total_rows")
            empty_segments = skew.get("empty_segments")
            segment_count = (
                skew.get("segment_count")
                or skew.get("segments_count")
                or skew.get("total_segments")
                or ""
            )

            ws.append([
                job_id,
                schema_name,
                table_name,
                item.get("status") or "",
                skew.get("status") or "",
                skew.get("skew_ratio") or "",
                total_rows if total_rows is not None else "",
                segment_count,
                empty_segments if empty_segments is not None else "",
                skew.get("max_rows") or "",
                skew.get("min_rows") or "",
                item.get("duration_seconds") or "",
                item.get("error_message") or "",
            ])

        # Цвета по статусам
        status_colors = {
            "done": "C6EFCE",
            "failed": "FFC7CE",
            "running": "BDD7EE",
            "queued": "D9EAD3",
            "skipped": "FFF2CC",
            "OK": "C6EFCE",
            "WARNING": "FFF2CC",
            "CRITICAL": "FFC7CE",
            "EMPTY": "D9EAD3",
            "FAILED": "FFC7CE",
        }

        for row in ws.iter_rows(min_row=2):
            item_status_cell = row[3]
            skew_status_cell = row[4]

            for cell in (item_status_cell, skew_status_cell):
                color = status_colors.get(str(cell.value))
                if color:
                    cell.fill = PatternFill("solid", fgColor=color)

        # Автоширина
        for column_cells in ws.columns:
            max_length = 0
            column_letter = column_cells[0].column_letter

            for cell in column_cells:
                value = "" if cell.value is None else str(cell.value)
                max_length = max(max_length, len(value))

            ws.column_dimensions[column_letter].width = min(max_length + 3, 60)

        ws.freeze_panes = "A2"

        output = io.BytesIO()
        wb.save(output)
        output.seek(0)

        filename = "skew_analysis_job_{}.xlsx".format(job_id)

        return send_file(
            output,
            as_attachment=True,
            download_name=filename,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )

    except Exception as e:
        import traceback

        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500

@app.route("/api/gpcopy/sync/preview", methods=["POST"])
def api_gpcopy_sync_preview():
    data = request.get_json(silent=True) or {}

    # карта targets: ошибка — 400 до обращения к базам
    if data.get("targets"):
        try:
            from modules.gpcopy_sync import apply_sync_targets

            apply_sync_targets(data.get("table_configs") or [],
                               data.get("targets"))
        except Exception as e:
            return jsonify({"ok": False, "message": str(e)}), 400

    try:
        result = preview_gpcopy_sync(data)
        return jsonify(result)

    except Exception as e:
        import traceback
        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500


@app.route("/api/gpcopy/sync/apply", methods=["POST"])
def api_gpcopy_sync_apply():
    data = request.get_json(silent=True) or {}

    source_connection_id = data.get("source_connection_id")
    dest_connection_id = data.get("dest_connection_id")
    table_configs = data.get("table_configs") or []

    if not source_connection_id:
        return jsonify({"ok": False, "message": "source_connection_id is required"}), 400

    if not dest_connection_id:
        return jsonify({"ok": False, "message": "dest_connection_id is required"}), 400

    if not table_configs:
        return jsonify({"ok": False, "message": "table_configs is empty"}), 400

    # куда грузить: у таблицы с картой target — цель
    try:
        from modules.gpcopy_sync import apply_sync_targets

        if data.get("targets"):
            table_configs, sync_targets = apply_sync_targets(
                table_configs, data.get("targets"))
        else:
            sync_targets = {}
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    try:
        sync_config = {
            "mode": "sync_diff",
            "source_connection_id": int(source_connection_id),
            "dest_connection_id": int(dest_connection_id),
            "table_configs": table_configs,
            "gpcopy_path": data.get("gpcopy_path"),
            "jobs": data.get("jobs") or 4,
        }

        # без карты конфиг прежний — ключ появляется только с целями
        if sync_targets:
            sync_config["targets"] = sync_targets

        job_id = create_job(
            job_type="gpcopy_sync",
            connection_id=int(source_connection_id),
            config=sync_config,
        )

        create_job_items(
            job_id=job_id,
            items=[
                {
                    "schema_name": cfg.get("schema"),
                    "table_name": cfg.get("table"),
                    "action": "GPCOPY SYNC",
                }
                for cfg in table_configs
            ],
        )

        import threading

        threading.Thread(
            target=run_gpcopy_sync_job,
            args=(job_id,),
            daemon=True,
        ).start()

        return jsonify({
            "ok": True,
            "job_id": job_id,
            "message": "GPCOPY sync started",
        })

    except Exception as e:
        import traceback
        return jsonify({
            "ok": False,
            "message": str(e),
            "traceback": traceback.format_exc(),
        }), 500

@app.route("/health")
def health_page():
    return render_template(
        "health.html",
        connections=list_connections(),
    )


@app.route("/backups")
def backups_page():
    return render_template(
        "backups.html",
        connections=list_connections(),
    )


@app.route("/api/backup/list")
def api_backup_list():
    tool = (request.args.get("tool") or "").strip() or None
    return jsonify({"ok": True, "backups": list_backup_records(tool=tool)})


@app.route("/api/backup/overview")
def api_backup_overview():
    """
    Всё для страницы бэкапов одного кластера одним запросом: копии
    (с длительностью и составом), диск каталога, расписание бэкапа и
    последние операции gpbackup/gprestore.
    """
    from datetime import datetime, timedelta

    from modules.gpbackup import backup_dir_usage, list_connection_backups
    from modules.gpbackup import duration_seconds, error_reason
    from modules.gpbackup import admin_log_errors, error_hint, failed_statements
    from modules.gp_remote import describe, remote_disk_usage, resolve_target
    from modules.web_auth import user_can

    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([connection_id]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    from modules.gpbackup import LEFTOVER_STATUSES, files_on_disk, register_stopped_backups

    try:
        register_stopped_backups(connection_id)
    except Exception:
        pass

    backups = list_connection_backups(connection_id)
    alive = [b for b in backups if b.get("status") != "deleted"]
    usable = [b for b in alive if b.get("status") in ("done", "partial")]

    # остановленная/сбойная копия: каталог мог остаться — проверяем (в фоне)
    for b in backups:
        if b.get("status") in LEFTOVER_STATUSES and b.get("backup_timestamp"):
            b["on_disk"] = files_on_disk(b)

    week_ago = (datetime.now() - timedelta(days=7)).strftime("%Y%m%d%H%M%S")
    last_week = sum(1 for b in usable
                    if str(b.get("backup_timestamp") or "") >= week_ago)

    # диск: сохранённый каталог кластера, иначе каталог последней копии
    from modules.gp_remote import get_backup_dir

    disk_dir = (get_backup_dir(connection_id) or "").strip() or next(
        (b.get("backup_dir") for b in alive
         if (b.get("backup_dir") or "").strip()), "")

    schedules = []

    if user_can("schedules.view"):
        for s in scheduler_store.list_schedules():
            if s.get("job_type") != "gpbackup" or not schedule_in_scope(s):
                continue
            try:
                cfg = _json.loads(s.get("config_json") or "{}")
            except ValueError:
                cfg = {}
            if str(cfg.get("connection_id")) != str(connection_id):
                continue
            schedules.append({
                "id": s["id"],
                "name": s.get("name"),
                "enabled": bool(s.get("enabled")),
                "cron_expr": s.get("cron_expr"),
                "next_run_at": s.get("next_run_at"),
                "backup_type": cfg.get("backup_type") or "full",
                "jobs": cfg.get("jobs") or 1,
                "compression_level": cfg.get("compression_level"),
                "compression_type": cfg.get("compression_type") or "gzip",
                "auto_topup": bool(cfg.get("auto_topup")),
                "include_schemas": cfg.get("include_schemas") or "",
                "include_tables": cfg.get("include_tables") or "",
                "on_error_continue": bool(cfg.get("on_error_continue")),
            })

    history = []
    # задача gpbackup, давшая частичную копию, в истории — «Частично», а не сбой
    partial_jobs = {b["job_id"]: b for b in backups
                    if b.get("job_id") and b.get("status") == "partial"}
    for b in backups:
        for t in b.get("topups") or []:
            if t.get("job_id") and t.get("status") == "partial":
                partial_jobs[t["job_id"]] = {"skipped_tables": _json.dumps(
                    ["?"] * int(t.get("skipped") or 0))}

    if user_can("jobs.view"):
        for j in list_recent_jobs(["gpbackup", "gprestore"], 100):
            if j.get("connection_id") != connection_id or not job_in_scope(j):
                continue
            history.append({
                "id": j["id"],
                "job_type": j["job_type"],
                "status": j["status"],
                "started_at": j.get("started_at"),
                "finished_at": j.get("finished_at"),
                "duration_sec": duration_seconds(
                    j.get("started_at"), j.get("finished_at")),
                # почему не получилось: причина строкой и полный текст
                "reason": error_reason(j.get("error_message"))
                if j.get("error_message") else None,
                "error": (j.get("error_message") or "")[-8000:] or None,
            })
            try:
                jcfg = _json.loads(j.get("config_json") or "{}")
            except ValueError:
                jcfg = {}
            # добор пропущенных и его догрузка при восстановлении
            if jcfg.get("skipped_from"):
                history[-1]["topup_of"] = str(jcfg["skipped_from"])
            if jcfg.get("topup_of"):
                history[-1]["topup_of"] = str(jcfg["topup_of"])
            item = history[-1]
            copy = partial_jobs.get(j["id"]) if j["job_type"] == "gpbackup" else None
            if copy and item["status"] in ("failed", "done"):
                try:
                    skipped = len(_json.loads(copy.get("skipped_tables") or "[]"))
                except ValueError:
                    skipped = 0
                item["status"] = "partial"
                item["reason"] = (
                    "Пропущено {} табл. — копия восстановима без них. "
                    "Добрать — в меню копии (⋮)".format(skipped) if skipped else
                    "Часть таблиц пропущена — копия восстановима без них")
            elif item["error"] and item["status"] in ("failed", "interrupted"):
                # «see log file …»: упавшие операторы — из лога gpAdminLogs
                failed = failed_statements(j.get("error_message"), limit=20)
                if failed:
                    item["failed"] = failed
                    item["reason"] = "Не выполнено {}: {}".format(
                        len(failed), failed[0]["error"])
                else:
                    # ошибки по сегментам и т.п. — сохранённые из gpAdminLogs
                    details = admin_log_errors(j.get("error_message"), limit=20)
                    if details:
                        item["details"] = details
                item["hint"] = error_hint(" ".join(
                    [item["reason"] or item["error"]] + item.get("details", [])[:3]))
            if len(history) == 8:
                break

    # диск каталога — там, где работает gpbackup (здесь или на координаторе)
    target = resolve_target(connection_id)

    if target and disk_dir:
        disk = remote_disk_usage(connection_id, target, disk_dir)
    else:
        disk = backup_dir_usage(disk_dir)

    return jsonify({
        "ok": True,
        "backups": backups,
        "stats": {"total": len(usable), "last_week": last_week},
        "disk": disk,
        "run_where": describe(target),
        "disk_dir": disk_dir,
        "schedules": schedules,
        "can_edit_schedules": user_can("schedules.edit"),
        "history": history,
    })


@app.route("/pg/backups")
def pg_backups_page():
    pg_connections = [
        c for c in list_connections()
        if (c.get("db_type") or "greenplum") == "postgres"
    ]
    return render_template("pg_backups.html", connections=pg_connections)


@app.route("/api/pg/databases")
def api_pg_databases():
    """Список БД на сервере PG-подключения (для выбора базы дампа)."""
    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        from modules.gpcopy import open_psycopg2_connection_by_cfg
        from modules.connections import get_connection_by_id as _cfg

        conn_cfg = _cfg(connection_id)

        if not conn_cfg:
            return jsonify({"ok": False, "message": "Подключение не найдено"}), 400

        conn = open_psycopg2_connection_by_cfg(conn_cfg)

        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT datname FROM pg_database "
                    "WHERE NOT datistemplate ORDER BY datname"
                )
                dbs = [r[0] for r in cur.fetchall()]
        finally:
            conn.close()

        return jsonify({
            "ok": True,
            "databases": dbs,
            "default": conn_cfg.get("database_name"),
        })
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:1000]}), 500


def _pg_run_place(data):
    """Где запускать pg_dump/pg_restore: по SSH на сервере БД или здесь."""
    return {
        "run_on": "local" if data.get("run_on") == "local" else "db_server",
        "ssh_host": (data.get("ssh_host") or "").strip(),
        "ssh_user": (data.get("ssh_user") or "").strip(),
        "ssh_port": data.get("ssh_port") or 22,
    }


@app.route("/api/pg/backup/start", methods=["POST"])
def api_pg_backup_start():
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    from modules.connections import get_connection_by_id as _cfg
    from modules.pg_backup import build_pg_dump_command, make_timestamp

    conn_cfg = _cfg(int(connection_id))

    if not conn_cfg:
        return jsonify({"ok": False, "message": "Подключение не найдено"}), 400

    config = {
        "connection_id": int(connection_id),
        # база дампа: можно выбрать любую на сервере подключения
        "dbname": (data.get("dbname") or "").strip()
        or conn_cfg.get("database_name") or conn_cfg.get("database"),
        "backup_dir": (data.get("backup_dir") or "").strip(),
        "backup_timestamp": make_timestamp(),
        "include_schemas": data.get("include_schemas") or "",
        "include_tables": data.get("include_tables") or "",
        "compression_level": data.get("compression_level"),
        "data_only": bool(data.get("data_only")),
        "schema_only": bool(data.get("schema_only")),
        "pg_dump_path": (data.get("pg_dump_path") or "").strip(),
    }
    config.update(_pg_run_place(data))

    try:
        from modules.pg_backup import pg_ssh_target

        build_pg_dump_command(dict(config))
        pg_ssh_target(config, conn_cfg)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    job_id = create_job(
        job_type="pg_dump",
        connection_id=int(connection_id),
        config=config,
    )

    create_job_items(
        job_id=job_id,
        items=[{
            "schema_name": config["dbname"] or "",
            "table_name": "pg_dump {}".format(config["backup_timestamp"]),
            "action": "PG_DUMP",
        }],
    )

    threading.Thread(target=run_pg_dump_job, args=(job_id,),
                     daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id, "message": "Дамп запущен"})


@app.route("/api/pg/backup/restore", methods=["POST"])
def api_pg_backup_restore():
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id or not data.get("backup_timestamp") \
            or not data.get("dbname"):
        return jsonify({
            "ok": False,
            "message": "connection_id, backup_timestamp и dbname обязательны",
        }), 400

    from modules.pg_backup import (
        build_pg_restore_command,
        dump_file_path,
    )

    config = {
        "connection_id": int(connection_id),
        "dump_file": dump_file_path(
            (data.get("backup_dir") or "").strip(),
            str(data.get("dbname")),
            str(data.get("backup_timestamp")),
        ),
        "target_db": (data.get("target_db") or data.get("dbname") or "").strip(),
        "create_db": bool(data.get("create_db")),
        "clean": bool(data.get("clean")),
        "data_only": bool(data.get("data_only")),
        "jobs": data.get("jobs") or 1,
        "pg_restore_path": (data.get("pg_restore_path") or "").strip(),
        # файл дампа лежит на сервере БД, с которого его сняли
        "dump_connection_id": int(data.get("dump_connection_id") or 0) or None,
    }
    config.update(_pg_run_place(data))

    try:
        build_pg_restore_command(dict(config))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    job_id = create_job(
        job_type="pg_restore",
        connection_id=int(connection_id),
        config=config,
    )

    create_job_items(
        job_id=job_id,
        items=[{
            "schema_name": config["target_db"],
            "table_name": "pg_restore {}".format(data.get("backup_timestamp")),
            "action": "PG_RESTORE",
        }],
    )

    threading.Thread(target=run_pg_restore_job, args=(job_id,),
                     daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id,
                    "message": "Восстановление запущено"})


@app.route("/api/backup/start", methods=["POST"])
def api_backup_start():
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    config = {
        "connection_id": int(connection_id),
        "backup_type": data.get("backup_type") or "full",
        "backup_dir": (data.get("backup_dir") or "").strip(),
        "include_schemas": data.get("include_schemas") or "",
        "include_tables": data.get("include_tables") or "",
        "jobs": data.get("jobs") or 1,
        "compression_level": data.get("compression_level"),
        "compression_type": (data.get("compression_type") or "").strip().lower(),
        "gpbackup_path": (data.get("gpbackup_path") or "").strip(),
        "extra_args": data.get("extra_args") or "",
        # gpbackup-resilient: пропускать упавшие таблицы (статус Partial)
        "on_error_continue": bool(data.get("on_error_continue")),
        # и сам добирать их через пару минут
        "auto_topup": bool(data.get("auto_topup")) and bool(data.get("on_error_continue")),
    }

    try:
        # валидация конфига до создания задачи (понятная ошибка сразу)
        from modules.connections import get_connection_by_id as _cfg
        from modules.gpbackup import build_gpbackup_command

        conn_cfg = _cfg(int(connection_id))

        if not conn_cfg:
            return jsonify({"ok": False, "message": "Подключение не найдено"}), 400

        probe = dict(config)
        probe.setdefault(
            "dbname",
            conn_cfg.get("database_name") or conn_cfg.get("database"),
        )
        build_gpbackup_command(probe)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    job_id = create_job(
        job_type="gpbackup",
        connection_id=int(connection_id),
        config=config,
    )

    # каталог запоминается за кластером — при следующем открытии подставится
    try:
        from modules.gp_remote import save_backup_dir

        save_backup_dir(int(connection_id), config["backup_dir"])
    except ValueError:
        pass

    create_job_items(
        job_id=job_id,
        items=[{
            "schema_name": conn_cfg.get("database_name") or "",
            "table_name": "gpbackup ({})".format(config["backup_type"]),
            "action": "GPBACKUP",
        }],
    )

    threading.Thread(target=run_gpbackup_job, args=(job_id,), daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id, "message": "Бэкап запущен"})


@app.route("/api/backup/backup-skipped", methods=["POST"])
def api_backup_backup_skipped():
    """
    Частичная копия -> отдельный бэкап только пропущенных таблиц
    (gpbackup --include-table-file <файл пропущенных>).
    """
    data = request.get_json(silent=True) or {}
    backup_id = data.get("backup_id")

    if not backup_id:
        return jsonify({"ok": False, "message": "backup_id обязателен"}), 400

    from modules.gpbackup import get_backup_record, prepare_topup_job

    record = get_backup_record(int(backup_id))

    if not record:
        return jsonify({"ok": False, "message": "Копия не найдена"}), 404

    if not in_scope([int(record.get("connection_id") or 0)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        job_id = prepare_topup_job(int(backup_id))
    except (ValueError, LookupError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    threading.Thread(target=run_gpbackup_job, args=(job_id,), daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id,
                    "message": "Бэкап пропущенных таблиц запущен"})


@app.route("/api/backup/restore", methods=["POST"])
def api_backup_restore():
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")
    backup_timestamp = data.get("backup_timestamp")

    if not connection_id or not backup_timestamp:
        return jsonify({
            "ok": False,
            "message": "connection_id и backup_timestamp обязательны",
        }), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        from modules.gpbackup import (
            build_gprestore_command,
            build_restore_config,
            restore_item_label,
        )

        # вся БД / схемы / таблицы; без restore_scope — прежний формат
        config = build_restore_config(data)
        build_gprestore_command(config)

        # частичная копия с добором: после основного gprestore — данные
        # пропущенных таблиц из добора (сам находит связку)
        from modules.gpbackup import backup_with_topups, restore_followups

        family = backup_with_topups(int(data["backup_id"])) \
            if data.get("backup_id") else None

        if family and str(family.get("backup_timestamp")) == str(backup_timestamp):
            config["followups"] = restore_followups(family, config)
    except (ValueError, TypeError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    job_id = create_job(
        job_type="gprestore",
        connection_id=int(connection_id),
        config=config,
    )

    create_job_items(
        job_id=job_id,
        items=[{
            "schema_name": config["redirect_db"] or "",
            "table_name": restore_item_label(config),
            "action": "GPRESTORE",
        }],
    )

    threading.Thread(target=run_gprestore_job, args=(job_id,), daemon=True).start()

    return jsonify({"ok": True, "job_id": job_id, "message": "Восстановление запущено",
                    "followups": len(config.get("followups") or [])})


@app.route("/api/backup/sync-disk", methods=["POST"])
def api_backup_sync_disk():
    """Реестр <- диск: gpbackup_manager list-backups с координатора."""
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        from modules.gpbackup import sync_disk_backups

        result = sync_disk_backups(
            int(connection_id),
            manager_path=(data.get("gpbackup_manager_path") or "").strip() or None,
            backup_dirs=[(data.get("backup_dir") or "").strip()],
        )
        return jsonify({"ok": True, **result})
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/backup/details")
def api_backup_details():
    """
    Состав копии: сколько таблиц и схем, размер БД, счётчики объектов и
    список таблиц для выбора при восстановлении. Читается с координатора
    (оглавление и отчёт gpbackup), сводка кэшируется в реестре.
    """
    backup_id = request.args.get("backup_id", type=int)
    data = {
        "with_tables": request.args.get("with_tables") == "1",
        "refresh": request.args.get("refresh") == "1",
    }

    if not backup_id:
        return jsonify({"ok": False, "message": "backup_id обязателен"}), 400

    from modules.gpbackup import get_backup_record, get_backup_report
    from modules.gpbackup_files import backup_contents

    record = get_backup_record(int(backup_id))

    if not record:
        return jsonify({"ok": False, "message": "Копия не найдена"}), 404

    if not in_scope([record.get("connection_id")]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    def report_loader(rec):
        return get_backup_report(rec["connection_id"], rec["backup_timestamp"])

    try:
        contents = backup_contents(
            record,
            report_loader=report_loader,
            use_catalog=bool(data.get("with_tables")),
            refresh=bool(data.get("refresh")),
        )
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500

    if not data.get("with_tables"):
        contents.pop("tables", None)

    return jsonify({"ok": True, **contents})


@app.route("/api/backup/progress")
def api_backup_progress():
    """Идущие бэкапы и восстановления кластера: этап, счётчик, процент."""
    from modules.gpbackup import list_running_backup_jobs

    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([connection_id]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    return jsonify({"ok": True,
                    "running": list_running_backup_jobs(connection_id)})


@app.route("/api/backup/notify", methods=["GET", "POST"])
def api_backup_notify():
    """Письма о статусе бэкапов кластера: получатели и события."""
    from modules import backup_notify as bn
    from modules.web_auth import user_can

    if request.method == "GET":
        connection_id = request.args.get("connection_id", type=int)
    else:
        data = request.get_json(silent=True) or {}
        connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    if request.method == "POST":
        try:
            bn.save_backup_notify(int(connection_id), data)
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({
        "ok": True,
        "notify": bn.get_backup_notify(int(connection_id)),
        "mail": bn.get_mail_settings(),
        "can_edit_mail": user_can("users.manage"),
    })


@app.route("/api/backup/notify/test", methods=["POST"])
def api_backup_notify_test():
    from modules import backup_notify as bn

    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        sent = bn.send_test(int(connection_id), data.get("recipients") or None)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": "{}: {}".format(
            type(e).__name__, str(e)[:500])}), 502

    return jsonify({"ok": True, "sent_to": sent})


@app.route("/api/backup/host", methods=["GET", "POST"])
def api_backup_host():
    """Где запускать gpbackup/gprestore кластера: здесь или по SSH."""
    from modules import gp_remote
    from modules.connections import get_connection_by_id as _conn
    from modules.web_auth import user_can

    if request.method == "GET":
        connection_id = request.args.get("connection_id", type=int)
    else:
        data = request.get_json(silent=True) or {}
        connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    conn = _conn(int(connection_id))

    if not conn:
        return jsonify({"ok": False, "message": "Подключение не найдено"}), 404

    if request.method == "POST":
        try:
            gp_remote.save_host_settings(int(connection_id), data)
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

    target = gp_remote.resolve_target(int(connection_id))

    return jsonify({
        "ok": True,
        "settings": gp_remote.get_host_settings(int(connection_id)),
        "connection_host": conn.get("host"),
        "effective": "ssh" if target else "local",
        "run_where": gp_remote.describe(target),
        "can_edit": user_can("connections.edit"),
    })


@app.route("/api/backup/dir", methods=["GET", "POST"])
def api_backup_dir():
    """Каталог бэкапа кластера: сохранённый, иначе — каталог последней копии."""
    from modules import gp_remote
    from modules.gpbackup import list_connection_backups

    if request.method == "GET":
        connection_id = request.args.get("connection_id", type=int)
    else:
        data = request.get_json(silent=True) or {}
        connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    if request.method == "POST":
        try:
            path = gp_remote.save_backup_dir(int(connection_id),
                                             data.get("backup_dir"))
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

        return jsonify({"ok": True, "backup_dir": path, "saved": True})

    path = gp_remote.get_backup_dir(int(connection_id))

    if path is not None:
        return jsonify({"ok": True, "backup_dir": path, "saved": True})

    last = next((b.get("backup_dir") for b in list_connection_backups(int(connection_id))
                 if b.get("status") != "deleted" and (b.get("backup_dir") or "").strip()), "")

    return jsonify({"ok": True, "backup_dir": last or "", "saved": False})


@app.route("/api/backup/host/check", methods=["POST"])
def api_backup_host_check():
    """Проверка SSH до координатора и наличия gpbackup/gprestore там."""
    from modules import gp_remote

    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([int(connection_id)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    target = gp_remote.resolve_target(int(connection_id))

    if not target:
        return jsonify({"ok": True, "local": True,
                        "message": "gpbackup запускается на этом сервере Opsentri"})

    ok, output = gp_remote.check(target)

    return jsonify({"ok": ok, "local": False, "output": output,
                    "run_where": gp_remote.describe(target)})


@app.route("/api/mail-settings", methods=["GET", "POST"])
def api_mail_settings():
    """SMTP-сервер приложения. Пароль наружу не отдаётся."""
    from modules import backup_notify as bn

    if request.method == "POST":
        try:
            bn.save_mail_settings(request.get_json(silent=True) or {})
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "mail": bn.get_mail_settings()})


@app.route("/api/backup/report", methods=["POST"])
def api_backup_report():
    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")
    backup_timestamp = data.get("backup_timestamp")

    if not connection_id or not backup_timestamp:
        return jsonify({
            "ok": False,
            "message": "connection_id и backup_timestamp обязательны",
        }), 400

    try:
        from modules.gpbackup import get_backup_report

        report = get_backup_report(
            int(connection_id), str(backup_timestamp),
            backup_dir=(data.get("backup_dir") or "").strip(),
        )
        return jsonify({"ok": True, "report": report[-20000:]})
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/backup/catalog")
def api_backup_catalog():
    """Схемы и таблицы кластера для выбора в форме бэкапа (чтение каталога)."""
    import modules.table_catalog as table_catalog
    from modules.gpbackup import backup_catalog

    connection_id = request.args.get("connection_id", type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    if not in_scope([connection_id]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        tables, cached_at = table_catalog.get_catalog(
            connection_id, force=bool(request.args.get("force", 0, type=int)))
        pairs = table_catalog.fetch_partition_pairs(connection_id)
    except Exception as e:
        return jsonify({"ok": False, "message": "Не удалось прочитать каталог: {}".format(
            str(e)[:500])}), 500

    return jsonify(dict(backup_catalog(tables, pairs), ok=True, cached_at=cached_at))


@app.route("/api/backup/forget", methods=["POST"])
def api_backup_forget():
    """
    Убрать из списка сбойные записи (файлов копии нет): одну — backup_id,
    или все сбойные кластера — connection_id + all_failed.
    """
    from modules.gpbackup import failed_backup_ids, forget_backups, get_backup_record

    data = request.get_json(silent=True) or {}

    if data.get("backup_id"):
        record = get_backup_record(int(data["backup_id"]))

        if not record:
            return jsonify({"ok": False, "message": "Запись не найдена"}), 404

        connection_id, ids = record.get("connection_id"), [record["id"]]
    elif data.get("connection_id") and data.get("all_failed"):
        connection_id = int(data["connection_id"])

        ids = failed_backup_ids(connection_id)
    else:
        return jsonify({"ok": False, "message": "backup_id или connection_id + all_failed"}), 400

    if not in_scope([int(connection_id or 0)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    try:
        removed = forget_backups(ids)
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "removed": removed})


@app.route("/api/backup/delete", methods=["POST"])
def api_backup_delete():
    """
    Удалить копию с диска (координатор + все сегменты, по SSH с
    координатора) вместе с её доборами. Идёт в фоне: запись — «deleting».
    """
    from modules.gpbackup import get_backup_record, list_connection_backups
    from modules.gpbackup_delete import start_delete

    data = request.get_json(silent=True) or {}
    connection_id = data.get("connection_id")
    backup_timestamp = data.get("backup_timestamp")
    record = None

    if data.get("backup_id"):
        record = get_backup_record(int(data["backup_id"]))
    elif connection_id and backup_timestamp:
        found = next((b for b in list_connection_backups(int(connection_id), limit=1000)
                      if str(b.get("backup_timestamp")) == str(backup_timestamp)), None)
        record = get_backup_record(found["id"]) if found else None
    else:
        return jsonify({"ok": False,
                        "message": "backup_id или connection_id и backup_timestamp обязательны"}), 400

    if not record:
        return jsonify({"ok": False, "message": "Копия не найдена"}), 404

    if not in_scope([int(record.get("connection_id") or 0)]):
        return jsonify({"ok": False, "message": "Нет доступа к кластеру"}), 403

    family = next((b for b in list_connection_backups(int(record["connection_id"]), limit=1000)
                   if b["id"] == record["id"]), None)
    records = [record] + [get_backup_record(t["id"]) for t in (family or {}).get("topups") or []]

    try:
        count = start_delete([r for r in records if r])
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify({"ok": True, "deleting": count, "message": "Удаление запущено" + (
        " вместе с доборами ({})".format(count - 1) if count > 1 else "")})


@app.route("/grants")
def grants_page():
    toolkit = (request.args.get("toolkit") or "gp").strip().lower()

    if toolkit not in ("gp", "pg"):
        toolkit = "gp"

    connections = [
        c for c in list_connections()
        if ((c.get("db_type") or "greenplum") == "postgres") == (toolkit == "pg")
    ]

    return render_template(
        "grants.html",
        connections=connections,
        toolkit=toolkit,
    )


@app.route("/api/grants/overview")
def api_grants_overview():
    """Срез прав: пользователи, гранты на таблицы, граф связей."""
    connection_id = request.args.get("connection_id", type=int)
    force = request.args.get("force") == "1"

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        from modules.grants import collect_grants

        return jsonify(collect_grants(connection_id, force=force))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/grants/schema-matrix")
def api_grants_schema_matrix():
    """Матрица «пользователи × таблицы» внутри одной схемы (drill)."""
    connection_id = request.args.get("connection_id", type=int)
    schema = (request.args.get("schema") or "").strip()

    if not connection_id or not schema:
        return jsonify({"ok": False,
                        "message": "connection_id и schema обязательны"}), 400

    force = request.args.get("force") == "1"

    try:
        from modules.grants import collect_schema_matrix

        return jsonify(
            collect_schema_matrix(connection_id, schema, force=force))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/health/overview")
def api_health_overview():
    connection_id = request.args.get("connection_id", type=int)
    force = request.args.get("force") == "1"

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        from modules.db_health import collect_health
        return jsonify(collect_health(connection_id, force=force))
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


# ============================================================
# Scheduler (spec §8)
# ============================================================

@app.route("/schedules")
def schedules_page():
    # у каждого тулкита свои расписания: gp (по умолчанию) | pg
    toolkit = (request.args.get("toolkit") or "gp").strip().lower()

    if toolkit not in ("gp", "pg"):
        toolkit = "gp"

    return render_template(
        "schedules.html",
        connections=list_connections(),
        toolkit=toolkit,
    )


@app.route("/api/schedules", methods=["GET", "POST"])
def api_schedules():
    if request.method == "GET":
        return jsonify({"ok": True, "schedules": [
            s for s in scheduler_store.list_schedules() if schedule_in_scope(s)
        ]})

    data = request.get_json(silent=True) or {}

    try:
        schedule_id = scheduler_store.create_schedule({
            "name": data.get("name"),
            "job_type": data.get("job_type"),
            "cron_expr": data.get("cron_expr"),
            "config_json": _json.dumps(data.get("config") or {}, ensure_ascii=False),
            "overlap_policy": data.get("overlap_policy"),
            "max_retries": data.get("max_retries"),
            "retry_delay_seconds": data.get("retry_delay_seconds"),
            "notify_on": data.get("notify_on"),
            "notify_channel_ids": _json.dumps(data.get("notify_channel_ids") or []),
            "enabled": data.get("enabled", 1),
        })
        return jsonify({"ok": True, "id": schedule_id})
    except (ValueError, KeyError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400


@app.route("/api/schedules/<int:schedule_id>", methods=["PUT", "DELETE"])
def api_schedule_item(schedule_id):
    if request.method == "DELETE":
        scheduler_store.delete_schedule(schedule_id)
        return jsonify({"ok": True})

    data = request.get_json(silent=True) or {}
    update = {}

    for key in (
        "name", "job_type", "cron_expr", "overlap_policy",
        "max_retries", "retry_delay_seconds", "notify_on", "enabled",
    ):
        if key in data:
            update[key] = data[key]

    if "config" in data:
        update["config_json"] = _json.dumps(data["config"], ensure_ascii=False)

    if "notify_channel_ids" in data:
        update["notify_channel_ids"] = _json.dumps(data["notify_channel_ids"])

    try:
        scheduler_store.update_schedule(schedule_id, update)
        return jsonify({"ok": True})
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400


@app.route("/api/schedules/<int:schedule_id>/toggle", methods=["POST"])
def api_schedule_toggle(schedule_id):
    schedule = scheduler_store.get_schedule(schedule_id)

    if not schedule:
        return jsonify({"ok": False, "message": "Schedule not found"}), 404

    new_enabled = 0 if schedule["enabled"] else 1
    scheduler_store.set_enabled(schedule_id, new_enabled)
    return jsonify({"ok": True, "enabled": new_enabled})


@app.route("/api/schedules/<int:schedule_id>/run-now", methods=["POST"])
def api_schedule_run_now(schedule_id):
    try:
        result = gpm_scheduler.run_now(schedule_id)
        return jsonify({"ok": True, **result})
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 404


@app.route("/api/schedules/<int:schedule_id>/runs")
def api_schedule_runs(schedule_id):
    return jsonify({"ok": True, "runs": scheduler_store.list_runs(schedule_id)})


@app.route("/api/schedules/preview", methods=["POST"])
def api_schedules_preview():
    data = request.get_json(silent=True) or {}
    out = {"ok": True}

    cron_expr = data.get("cron_expr")

    if cron_expr:
        if not scheduler_store.validate_cron(cron_expr):
            return jsonify({"ok": False, "message": "Invalid cron expression"}), 400

        from croniter import croniter as _croniter

        it = _croniter(cron_expr, _datetime.now())
        out["next_runs"] = [
            it.get_next(_datetime).strftime("%Y-%m-%d %H:%M:%S") for _ in range(5)
        ]

    date_window = data.get("date_window")

    if date_window:
        try:
            date_from, date_to = resolve_date_window(date_window, _datetime.now())
            out["date_from"] = date_from
            out["date_to"] = date_to
        except ValueError as e:
            return jsonify({"ok": False, "message": str(e)}), 400

    return jsonify(out)


@app.route("/api/notification-channels", methods=["GET", "POST"])
def api_notification_channels():
    if request.method == "GET":
        return jsonify({"ok": True, "channels": scheduler_store.list_channels()})

    data = request.get_json(silent=True) or {}

    try:
        channel_id = scheduler_store.create_channel({
            "name": data.get("name"),
            "type": data.get("type") or "webhook",
            "config_json": _json.dumps(data.get("config") or {}, ensure_ascii=False),
            "enabled": data.get("enabled", 1),
        })
        return jsonify({"ok": True, "id": channel_id})
    except KeyError as e:
        return jsonify({"ok": False, "message": str(e)}), 400


@app.route("/api/notification-channels/<int:channel_id>", methods=["PUT", "DELETE"])
def api_notification_channel_item(channel_id):
    if request.method == "DELETE":
        scheduler_store.delete_channel(channel_id)
        return jsonify({"ok": True})

    data = request.get_json(silent=True) or {}
    update = {}

    for key in ("name", "type", "enabled"):
        if key in data:
            update[key] = data[key]

    if "config" in data:
        update["config_json"] = _json.dumps(data["config"], ensure_ascii=False)

    scheduler_store.update_channel(channel_id, update)
    return jsonify({"ok": True})


# ============================================================
# Table catalog: массовый выбор/настройка (10k+ таблиц)
# ============================================================

import modules.table_catalog as table_catalog


@app.route("/api/catalog")
def api_catalog():
    connection_id = request.args.get("connection_id", type=int)
    force = request.args.get("force", 0, type=int)

    if not connection_id:
        return jsonify({"ok": False, "message": "connection_id обязателен"}), 400

    try:
        tables, cached_at = table_catalog.get_catalog(connection_id, force=bool(force))
        return jsonify({
            "ok": True,
            "total": len(tables),
            "cached_at": cached_at,
            "schemas": table_catalog.catalog_summary(tables),
        })
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/search")
def api_catalog_search():
    connection_id = request.args.get("connection_id", type=int)
    query = request.args.get("q", "")

    try:
        tables, _ts = table_catalog.get_catalog(connection_id)
        found = table_catalog.search_tables(tables, query)
        return jsonify({
            "ok": True,
            "tables": [{"schema": s, "table": t} for s, t in found],
        })
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/schema-tables")
def api_catalog_schema_tables():
    connection_id = request.args.get("connection_id", type=int)
    schema = (request.args.get("schema") or "").strip()

    if not connection_id or not schema:
        return jsonify({"ok": False, "message": "connection_id и schema обязательны"}), 400

    try:
        return jsonify({
            "ok": True,
            "tables": table_catalog.schema_tables_with_roles(connection_id, schema),
        })
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/expand-mask", methods=["POST"])
def api_catalog_expand_mask():
    data = request.get_json(silent=True) or {}

    try:
        tables, _ts = table_catalog.get_catalog(int(data["connection_id"]))
        matched = table_catalog.match_mask(tables, data.get("mask"))
        return jsonify({
            "ok": True,
            "count": len(matched),
            "tables": [{"schema": s, "table": t} for s, t in matched],
        })
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/resolve-list", methods=["POST"])
def api_catalog_resolve_list():
    data = request.get_json(silent=True) or {}

    try:
        tables, _ts = table_catalog.get_catalog(int(data["connection_id"]))
        valid, invalid = table_catalog.parse_table_list(data.get("text"), tables)
        return jsonify({
            "ok": True,
            "valid": [{"schema": s, "table": t} for s, t in valid],
            "invalid": invalid,
        })
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/resolve-columns", methods=["POST"])
def api_catalog_resolve_columns():
    data = request.get_json(silent=True) or {}

    try:
        tables = [
            (t["schema"], t["table"])
            for t in (data.get("tables") or [])
        ]
        priority = [
            c.strip() for c in (data.get("priority") or []) if str(c).strip()
        ]

        if not tables or not priority:
            return jsonify({
                "ok": False, "message": "tables и priority обязательны",
            }), 400

        columns_by_table = table_catalog.fetch_columns_for_candidates(
            int(data["connection_id"]), tables, priority,
        )

        if data.get("fallback_any_date"):
            # Фолбэк: у таблиц без колонок из приоритета берём первую
            # date/timestamp колонку (не у всех таблиц колонки зовутся одинаково).
            _base_resolved, base_missing = table_catalog.pick_columns(
                columns_by_table, priority,
            )
            date_cols = table_catalog.fetch_date_columns_bulk(
                int(data["connection_id"]), base_missing,
            )
            resolved, missing = table_catalog.pick_columns_with_fallback(
                columns_by_table, priority, date_cols,
            )

            return jsonify({
                "ok": True,
                "resolved": [
                    {"schema": s, "table": t,
                     "column": info["column"], "via": info["via"]}
                    for (s, t), info in sorted(resolved.items())
                ],
                "missing": [{"schema": s, "table": t} for s, t in missing],
            })

        resolved, missing = table_catalog.pick_columns(columns_by_table, priority)

        return jsonify({
            "ok": True,
            "resolved": [
                {"schema": s, "table": t, "column": c, "via": "priority"}
                for (s, t), c in sorted(resolved.items())
            ],
            "missing": [{"schema": s, "table": t} for s, t in missing],
        })
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/primary-keys", methods=["POST"])
def api_catalog_primary_keys():
    data = request.get_json(silent=True) or {}

    try:
        tables = [(t["schema"], t["table"]) for t in (data.get("tables") or [])]
        keys = table_catalog.fetch_primary_keys(int(data["connection_id"]), tables)

        return jsonify({
            "ok": True,
            "keys": [
                {"schema": s, "table": t, "columns": cols}
                for (s, t), cols in sorted(keys.items())
            ],
            "missing": [
                {"schema": s, "table": t}
                for s, t in tables if (s, t) not in keys
            ],
        })
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/resolve-keys", methods=["POST"])
def api_catalog_resolve_keys():
    """Ключи для sync: PK -> уникальный индекс -> unresolved (на вычисление)."""
    data = request.get_json(silent=True) or {}

    try:
        tables = [(t["schema"], t["table"]) for t in (data.get("tables") or [])]

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        connection_id = int(data["connection_id"])

        pk_map, unique_map = table_catalog.fetch_unique_indexes(
            connection_id, tables,
        )
        resolved, unresolved = table_catalog.resolve_keys_hierarchy(
            tables, pk_map, unique_map,
        )

        # ключи, найденные раньше (в том числе дорогим поиском по данным),
        # берём из базы — второй раз искать незачем
        saved = table_catalog.load_sync_keys(connection_id, tables)
        still_unresolved = []

        for key in unresolved:
            info = saved.get(key)

            if info:
                resolved[key] = {"columns": info["columns"],
                                 "source": info["source"] or "saved",
                                 "saved_at": info.get("found_at")}
            else:
                still_unresolved.append(key)

        # найденное по каталогу тоже запоминаем — дешевле следующий заход
        for (schema, table), info in resolved.items():
            if (schema, table) not in saved:
                try:
                    table_catalog.save_sync_key(
                        connection_id, schema, table,
                        info["columns"], info["source"])
                except Exception:
                    pass

        try:
            sizes = table_catalog.fetch_table_sizes(connection_id, tables)
        except Exception:
            sizes = {}

        return jsonify({
            "ok": True,
            "resolved": [
                {"schema": s, "table": t,
                 "columns": info["columns"], "source": info["source"],
                 "saved_at": info.get("saved_at")}
                for (s, t), info in sorted(resolved.items())
            ],
            "unresolved": [{"schema": s, "table": t}
                           for s, t in still_unresolved],
            "sizes": {
                "{}.{}".format(s, t): v for (s, t), v in sizes.items()
            },
        })
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/sync-keys", methods=["POST", "DELETE"])
def api_catalog_sync_keys():
    """Сохранённые ключи синхронизации: запомнить или забыть."""
    data = request.get_json(silent=True) or {}

    try:
        connection_id = int(data["connection_id"])

        if request.method == "DELETE":
            removed = 0

            for t in data.get("tables") or []:
                removed += table_catalog.forget_sync_key(
                    connection_id, t["schema"], t["table"]) or 0

            return jsonify({"ok": True, "removed": removed})

        saved = 0

        for t in data.get("tables") or []:
            table_catalog.save_sync_key(
                connection_id, t["schema"], t["table"],
                t.get("columns") or [], t.get("source") or "manual")
            saved += 1

        return jsonify({"ok": True, "saved": saved})
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/gpcopy/strategies", methods=["POST"])
def api_gpcopy_strategies():
    """
    Какие стратегии переноса применимы к выбранным таблицам и почему
    остальные - нет.

    Оператор решает не "truncate или append", а чем гарантируется
    отсутствие дублей при повторном запуске. Ответ дают три факта об
    исходной таблице: разрешается ли ключ, партиционирована ли она,
    есть ли колонка даты для нарезки окна.

    Ничего не выполняет и не пишет: только читает каталоги.
    """
    data = request.get_json(silent=True) or {}

    try:
        connection_id = int(data["connection_id"])
        tables = [(t["schema"], t["table"]) for t in (data.get("tables") or [])]

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        # ключ: PK -> уникальный индекс -> сохранённый оператором
        pk_map, unique_map = table_catalog.fetch_unique_indexes(
            connection_id, tables,
        )
        resolved, unresolved = table_catalog.resolve_keys_hierarchy(
            tables, pk_map, unique_map,
        )
        saved = table_catalog.load_sync_keys(connection_id, tables)

        # партиционирование: родитель в pg_inherits
        child_parent = table_catalog.fetch_partition_pairs(connection_id)
        roles = table_catalog.classify_partition_roles(tables, child_parent)

        # даты — одним запросом на всю выборку: поштучный
        # get_date_columns_for_table открывает отдельное соединение на каждую
        # таблицу, и на выборе целой схемы это сотни коннектов подряд
        date_map = table_catalog.fetch_date_columns_bulk(connection_id, tables)

        out = {}

        for schema_name, table_name in tables:
            key = (schema_name, table_name)

            key_info = resolved.get(key) or saved.get(key) or {}
            key_columns = list(key_info.get("columns") or [])
            key_source = key_info.get("source") or (
                "resolved" if key_columns else None)

            role = (roles.get(key) or {}).get("kind") or "regular"
            partitioned = role == "parent"

            date_columns = list(date_map.get(key) or [])

            has_key = bool(key_columns)
            has_date = bool(date_columns)

            out["{}.{}".format(schema_name, table_name)] = {
                "schema": schema_name,
                "table": table_name,
                "key_columns": key_columns,
                "key_source": key_source,
                "partitioned": partitioned,
                "partition_role": role,
                "date_columns": date_columns,
                "strategies": {
                    "full": {"ok": True, "reason": None},
                    "partitions": {
                        "ok": partitioned,
                        "reason": None if partitioned else "не партиционирована",
                    },
                    "window": {
                        "ok": has_date,
                        "reason": None if has_date else "нет колонки даты",
                    },
                    "key": {
                        "ok": has_key,
                        "reason": None if has_key else "ключ не разрешён",
                    },
                    "except_all": {
                        "ok": has_date,
                        "reason": None if has_date else "нет колонки даты",
                    },
                },
            }

        return jsonify({"ok": True, "tables": out})

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/gpcopy/window-preview", methods=["POST"])
def api_gpcopy_window_preview():
    """
    Сколько строк снесёт очистка окна в приёмнике — по таблицам.

    Считает и откатывается: ни одной строки не удаляет. Нужен затем, что
    «окно с очисткой» — первая стратегия, которая трогает данные, и цифру
    оператор должен увидеть до запуска, а не в логе после.
    """
    data = request.get_json(silent=True) or {}

    try:
        dest_connection_id = int(
            data.get("dest_connection_id")
            or data["connection_id"]
        )
        table_configs = data.get("table_configs") or data.get("tables") or []

        if not table_configs:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        # очистка окна идёт по цели: у таблицы с картой считаем строки в ней
        if data.get("targets"):
            from modules.gpcopy import _config_table_pair

            pairs = [_config_table_pair(tc) for tc in table_configs]
            window_map = _gpcopy_targets(
                data.get("targets"),
                ["{}.{}".format(s, t) for s, t in pairs if s and t],
            )
            table_configs = [dict(tc) for tc in table_configs]

            for tc, (schema_name, table_name) in zip(table_configs, pairs):
                target = window_map.get("{}.{}".format(schema_name, table_name))

                if target:
                    tc["dest"] = target

        # цели с картой может ещё не быть — задача создаст её пустой, и
        # чистить там нечего. Без проверки подсчёт упал бы UndefinedTable.
        pending_rows = []

        if data.get("targets") and window_map:
            from modules.gpcopy import (
                missing_dest_tables, validate_window_bound,
            )

            mapped_dest = [
                tuple(target.split(".", 1)) for target in window_map.values()
            ]
            missing = missing_dest_tables(dest_connection_id, mapped_dest)

            if missing:
                kept_configs = []

                for tc in table_configs:
                    dest = tuple(str(tc.get("dest") or "").split(".", 1))

                    if dest in missing:
                        pending_rows.append({
                            "schema": dest[0], "table": dest[1], "rows": 0,
                            "note": "Цели нет в приёмнике — задача создаст "
                                    "её по структуре источника",
                        })
                    else:
                        kept_configs.append(tc)

                table_configs = kept_configs

            # границы окна проверяются и тогда, когда считать нечего
            bounds = (validate_window_bound(data.get("date_from"), "date_from"),
                      validate_window_bound(data.get("date_to"), "date_to"))

            if bounds[0] >= bounds[1]:
                raise ValueError(
                    "Пустое окно: from={} >= to={}".format(*bounds))

        report = clear_window_in_dest(
            dest_connection_id,
            table_configs,
            data.get("date_from"),
            data.get("date_to"),
            dry_run=True,
        ) if table_configs else []

        rows = [
            {"schema": schema_name, "table": table_name, "rows": affected}
            for schema_name, table_name, affected in report
        ] + pending_rows

        return jsonify({
            "ok": True,
            "tables": rows,
            "total_rows": sum(r["rows"] for r in rows),
        })

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/catalog/compute-unique", methods=["POST"])
def api_catalog_compute_unique():
    """Вычисление уникальной колонки по данным (нет ни PK, ни индексов)."""
    data = request.get_json(silent=True) or {}

    try:
        connection_id = int(data["connection_id"])
        result = table_catalog.probe_unique_column(
            connection_id,
            data["schema"],
            data["table"],
            limit_candidates=int(data.get("limit_candidates") or 5),
        )

        # поиск по данным дорогой — результат сохраняем
        if result.get("column"):
            try:
                table_catalog.save_sync_key(
                    connection_id, data["schema"], data["table"],
                    [result["column"]],
                    "sampled" if result.get("confidence") == "sample"
                    else "computed")
            except Exception:
                pass

        return jsonify({"ok": True, **result})
    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/table-sets", methods=["GET", "POST"])
def api_table_sets():
    if request.method == "GET":
        connection_id = request.args.get("connection_id", type=int)
        return jsonify({
            "ok": True,
            "sets": table_catalog.list_table_sets(connection_id),
        })

    data = request.get_json(silent=True) or {}

    if not data.get("tables"):
        return jsonify({"ok": False, "message": "tables is empty"}), 400

    set_id = table_catalog.create_table_set(data)
    return jsonify({"ok": True, "id": set_id})


@app.route("/api/table-sets/<int:set_id>", methods=["GET", "DELETE"])
def api_table_set_item(set_id):
    if request.method == "DELETE":
        table_catalog.delete_table_set(set_id)
        return jsonify({"ok": True})

    ts = table_catalog.get_table_set(set_id)

    if not ts:
        return jsonify({"ok": False, "message": "Set not found"}), 404

    return jsonify({"ok": True, "set": ts})


# ============================================================
# gpcopy v2: increment + partition-diff
# ============================================================

@app.route("/api/gpcopy/increment/preview", methods=["POST"])
def api_gpcopy_increment_preview():
    data = request.get_json(silent=True) or {}

    try:
        from db import get_connection_by_id as _get_conn

        dest_cfg = _get_conn(int(data["dest_connection_id"]))
        source_cfg = _get_conn(int(data["source_connection_id"]))
        tables = data.get("tables") or []

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        # куда грузить: отметка читается из цели, dest в JSON — цель
        from modules.sync_targets import target_of as _target_of

        inc_targets = _gpcopy_targets(data.get("targets"), tables)

        watermarks = {}
        preview = []

        for entry in tables:
            schema = entry.get("schema")
            table = entry.get("table")
            column = entry.get("watermark_column")

            if not (schema and table and column):
                return jsonify({
                    "ok": False,
                    "message": "schema/table/watermark_column обязательны",
                }), 400

            dst_schema, dst_table = _target_of(inc_targets, schema, table)
            wm = get_dest_watermark(dest_cfg, dst_schema, dst_table, column)
            watermarks[(schema, table)] = wm
            row = {
                "schema": schema,
                "table": table,
                "watermark_column": column,
                "watermark": str(wm) if wm is not None else None,
            }

            if inc_targets:
                row["target"] = inc_targets.get(
                    "{}.{}".format(schema, table))

            preview.append(row)

        items = build_increment_items(
            tables, watermarks,
            data.get("source_db") or "src", data.get("dest_db") or "dst",
            inc_targets,
        )

        for row, item in zip(preview, items):
            row["sql"] = item["sql"]

        return jsonify({"ok": True, "tables": preview})

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/gpcopy/increment/start", methods=["POST"])
def api_gpcopy_increment_start():
    data = request.get_json(silent=True) or {}

    try:
        tables = data.get("tables") or []

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        # куда грузить: проверенная карта вместо присланной как есть
        inc_targets = _gpcopy_targets(data.get("targets"), tables)
        inc_config = dict(data)
        inc_config.pop("targets", None)

        if inc_targets:
            inc_config["targets"] = inc_targets

        job_id = create_job(
            job_type="gpcopy_increment",
            connection_id=int(data["source_connection_id"]),
            config=inc_config,
        )

        threading.Thread(
            target=run_gpcopy_increment_job, args=(job_id,), daemon=True
        ).start()

        return jsonify({"ok": True, "job_id": job_id})

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400


@app.route("/api/gpcopy/partition-diff/preview", methods=["POST"])
def api_gpcopy_partition_diff_preview():
    data = request.get_json(silent=True) or {}

    try:
        from db import get_connection_by_id as _get_conn

        source_cfg = _get_conn(int(data["source_connection_id"]))
        dest_cfg = _get_conn(int(data["dest_connection_id"]))

        schema = data.get("schema")
        table = data.get("table")

        if not (schema and table):
            return jsonify({"ok": False, "message": "schema/table обязательны"}), 400

        diff_rows, _leaves = diff_partitions(source_cfg, dest_cfg, schema, table)

        return jsonify({
            "ok": True,
            "partitions": diff_rows,
            "to_copy": [r for r in diff_rows if r["action"] != "skip"],
        })

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/gpcopy/partition-diff/preview-bulk", methods=["POST"])
def api_gpcopy_partition_diff_preview_bulk():
    """Быстрый diff по статистике каталога для пачки таблиц (один запрос на сторону)."""
    data = request.get_json(silent=True) or {}

    try:
        from db import get_connection_by_id as _get_conn
        from modules.gpcopy_partition import diff_partitions_stats

        source_cfg = _get_conn(int(data["source_connection_id"]))
        dest_cfg = _get_conn(int(data["dest_connection_id"]))

        tables = [
            (t["schema"], t["table"])
            for t in (data.get("tables") or [])
        ]
        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        diff_by_root, leaves_by_root = diff_partitions_stats(
            source_cfg, dest_cfg, tables,
            exact=bool(data.get("exact")),
        )

        out = []
        total_copy = 0
        for (schema, table) in tables:
            rows = diff_by_root.get((schema, table)) or []
            leaves = leaves_by_root.get((schema, table)) or {}
            missing = sum(1 for r in rows if r["action"] == "copy_missing")
            changed = sum(1 for r in rows if r["action"] == "copy_changed")
            total_copy += missing + changed

            # детализация по ВСЕМ партициям — фильтры (все/разл./совпад.) в UI
            detail = [
                {
                    "partition": r["partition"],
                    "schema": (leaves.get(r["partition"]) or (schema,))[0],
                    "src": r["src_count"],
                    "dest": r["dest_count"],
                    "action": r["action"],
                }
                for r in rows
            ]

            out.append({
                "schema": schema,
                "table": table,
                "partitions": len(rows),
                "missing": missing,
                "changed": changed,
                "to_copy": missing + changed,
                "detail": detail,
            })

        return jsonify({"ok": True, "tables": out, "total_to_copy": total_copy})

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/gpcopy/table-diff/preview", methods=["POST"])
def api_gpcopy_table_diff_preview():
    """Сравнение целых таблиц с источником по числу строк (как diff партиций)."""
    data = request.get_json(silent=True) or {}

    try:
        from db import get_connection_by_id as _get_conn
        from modules.gpcopy_partition import diff_tables_counts

        source_cfg = _get_conn(int(data["source_connection_id"]))
        dest_cfg = _get_conn(int(data["dest_connection_id"]))

        raw = data.get("tables") or []
        tables = list(dict.fromkeys(
            (t["schema"], t["table"]) for t in raw))

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        targets = _gpcopy_ddl_targets(data, raw)
        rows = diff_tables_counts(
            source_cfg, dest_cfg, tables, exact=bool(data.get("exact")),
            **({"targets": targets} if targets else {}))

        return jsonify({
            "ok": True,
            "tables": rows,
            "differ": sum(1 for r in rows
                          if r["action"] in ("copy_missing", "copy_changed")),
        })

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)[:2000]}), 500


@app.route("/api/gpcopy/partition-diff/start", methods=["POST"])
def api_gpcopy_partition_diff_start():
    data = request.get_json(silent=True) or {}

    try:
        tables = data.get("tables") or []

        if not tables:
            return jsonify({"ok": False, "message": "tables is empty"}), 400

        # партиции льются только в одноимённые партиции приёмника
        raw_targets = data.get("targets")

        if raw_targets and (not isinstance(raw_targets, dict) or any(
                str(v or "").strip() for v in raw_targets.values())):
            return jsonify({
                "ok": False,
                "message": "Для режима партиций загрузка в другую таблицу "
                           "не поддерживается",
            }), 400

        job_id = create_job(
            job_type="gpcopy_partition_diff",
            connection_id=int(data["source_connection_id"]),
            # пустая карта (все цели пустые) в задачу не попадает
            config={k: v for k, v in data.items() if k != "targets"},
        )

        threading.Thread(
            target=run_gpcopy_partition_diff_job, args=(job_id,), daemon=True
        ).start()

        return jsonify({"ok": True, "job_id": job_id})

    except (KeyError, ValueError) as e:
        return jsonify({"ok": False, "message": str(e)}), 400


@app.route("/api/notification-channels/<int:channel_id>/test", methods=["POST"])
def api_notification_channel_test(channel_id):
    channel = scheduler_store.get_channel(channel_id)

    if not channel:
        return jsonify({"ok": False, "message": "Channel not found"}), 404

    import notifiers as _notifiers

    ok, error = _notifiers.send(channel, {
        "schedule": "test-event",
        "job_type": "test",
        "status": "test",
        "fired_at": _datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "error": None,
        "job_id": None,
    })

    return jsonify({"ok": ok, "message": error})


if __name__ == "__main__":
    init_db()

    # переподхват после рестарта: внешние бинари (gpcopy/gpbackup) живут
    # сами — цепляемся к pid и логу; in-process задачи (vacuum, reorganize,
    # skew, sync, copy_pipe) перезапускаем с места остановки
    from modules.gpbackup import resume_unfinished_backup_jobs
    from modules.gpcopy import resume_unfinished_gpcopy_jobs
    from modules.job_resume import resume_inprocess_jobs

    from modules.pg_backup import resume_unfinished_pg_jobs

    from modules.gpbackup_delete import reset_stale_deleting

    reset_stale_deleting()

    resumed_jobs = resume_unfinished_gpcopy_jobs()
    resumed_jobs += resume_unfinished_backup_jobs()
    resumed_jobs += resume_unfinished_pg_jobs()
    resumed_jobs += resume_inprocess_jobs(exclude_ids=resumed_jobs)

    if resumed_jobs:
        print("Resumed jobs after restart:", resumed_jobs)

    interrupted_jobs = mark_interrupted_jobs_on_startup(exclude_ids=resumed_jobs)

    if interrupted_jobs:
        print("Interrupted jobs after application startup:", interrupted_jobs)

    # старые остановленные запуски: задача cancelled, а строки внутри
    # так и висят в running — закрываем их при первом же старте
    orphan_items = close_orphan_items()

    if orphan_items:
        print("Closed stale job items after startup:", orphan_items)

    from scheduler import start_scheduler
    start_scheduler()

    app.run(
        host=APP_HOST,
        port=APP_PORT,
        debug=APP_DEBUG,
        use_reloader=False,
    )
