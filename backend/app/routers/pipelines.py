import json
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas import LoadingMethodOut, PipelineCreate, PipelineOut, RunOut
from app.security import decrypt_secret
from app.services.etl_engine import PipelineSpec
from app.services.kestra_adapter import (
    KestraEngineAdapter,
    build_jdbc_url_for_kestra,
    validate_identifier,
)
from app.services.schema_inspector import fetch_columns

router = APIRouter(prefix="/api/pipelines", tags=["Pipelines & Orchestration"])
KESTRA_NAMESPACE = "etl.pipelines"


def _get_engine() -> KestraEngineAdapter:
    return KestraEngineAdapter()


def _sync_running_executions(db: Session) -> None:
    """Синхронизирует активные запуски из Kestra в etl_meta.etl_runs и обновляет watermark."""
    running_rows = db.execute(
        text("""
            SELECT r.run_id, r.pipeline_id, r.engine_execution_id,
                   p.watermark_column, m.code AS method_code,
                   so.target_schema, so.target_table
            FROM etl_meta.etl_runs r
            JOIN etl_meta.pipelines p ON p.pipeline_id = r.pipeline_id
            JOIN etl_meta.loading_methods m ON m.method_id = p.method_id
            JOIN etl_meta.source_objects so ON so.object_id = p.object_id
            WHERE r.status = 'running' AND r.engine_execution_id IS NOT NULL
        """)
    ).mappings().all()

    if not running_rows:
        return

    engine = _get_engine()
    for row in running_rows:
        state_info = engine.get_execution_status(row["engine_execution_id"])
        new_status = state_info["status"]
        if new_status == "running":
            continue

        t_schema = validate_identifier(row["target_schema"])
        t_table = validate_identifier(row["target_table"])
        rows_count = 0

        if new_status == "completed":
            cnt = db.execute(text(f"SELECT COUNT(*) FROM {t_schema}.{t_table}")).scalar()
            rows_count = int(cnt or 0)

            if row["method_code"] == "incremental" and row["watermark_column"]:
                wm_col = validate_identifier(row["watermark_column"])
                max_wm = db.execute(text(f"SELECT MAX({wm_col}) FROM {t_schema}.{t_table}")).scalar()
                if max_wm is not None:
                    db.execute(
                        text("""
                            UPDATE etl_meta.pipelines
                            SET last_watermark_value = :wm, updated_at = NOW()
                            WHERE pipeline_id = :pid
                        """),
                        {"wm": str(max_wm), "pid": row["pipeline_id"]},
                    )

        db.execute(
            text("""
                UPDATE etl_meta.etl_runs
                SET status = :status,
                    finished_at = NOW(),
                    rows_loaded = :rows_loaded,
                    error_message = :err
                WHERE run_id = :rid
            """),
            {
                "status": new_status,
                "rows_loaded": rows_count,
                "err": state_info["error"],
                "rid": row["run_id"],
            },
        )
        db.execute(
            text("""
                UPDATE etl_meta.pipelines
                SET last_status = :status, updated_at = NOW()
                WHERE pipeline_id = :pid
            """),
            {"status": new_status, "pid": row["pipeline_id"]},
        )

    db.commit()


def _load_pipeline_spec(db: Session, pipeline_id: int) -> PipelineSpec:
    row = db.execute(
        text("""
            SELECT p.pipeline_id, p.schedule_cron, p.watermark_column, p.last_watermark_value,
                   p.batch_size, p.engine_flow_id, p.is_active,
                   m.code AS method_code,
                   so.object_id, so.source_schema, so.source_name, so.target_schema, so.target_table,
                   c.host, c.port, c.database_name, c.username, c.encrypted_password,
                   t.code AS db_code, t.jdbc_url_template
            FROM etl_meta.pipelines p
            JOIN etl_meta.loading_methods m ON m.method_id = p.method_id
            JOIN etl_meta.source_objects so ON so.object_id = p.object_id
            JOIN etl_meta.data_connections c ON c.connection_id = so.connection_id
            JOIN etl_meta.db_types t ON t.db_type_id = c.db_type_id
            WHERE p.pipeline_id = :pid
        """),
        {"pid": pipeline_id},
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Пайплайн не найден")

    cols = db.execute(
        text("""
            SELECT column_name, target_data_type, is_primary_key
            FROM etl_meta.source_columns
            WHERE object_id = :oid AND is_selected = TRUE
            ORDER BY column_id
        """),
        {"oid": row["object_id"]},
    ).mappings().all()

    raw_password = decrypt_secret(row["encrypted_password"])
    jdbc_url = build_jdbc_url_for_kestra(
        jdbc_template=row["jdbc_url_template"],
        host=row["host"],
        port=row["port"],
        db_name=row["database_name"],
    )
    flow_id = row["engine_flow_id"] or f"etl_pipeline_{row['pipeline_id']}"

    return PipelineSpec(
        pipeline_id=row["pipeline_id"],
        flow_id=flow_id,
        namespace=KESTRA_NAMESPACE,
        db_code=row["db_code"],
        jdbc_url=jdbc_url,
        username=row["username"],
        password=raw_password,
        source_schema=row["source_schema"],
        source_table=row["source_name"],
        target_schema=row["target_schema"],
        target_table=row["target_table"],
        method_code=row["method_code"],
        columns=[dict(c) for c in cols],
        schedule_cron=row["schedule_cron"],
        watermark_column=row["watermark_column"],
        last_watermark_value=row["last_watermark_value"],
        batch_size=row["batch_size"],
        is_active=row["is_active"],
    )


@router.get("/methods", response_model=list[LoadingMethodOut])
def list_loading_methods(db: Session = Depends(get_db)):
    rows = db.execute(
        text("SELECT method_id, code, name, description FROM etl_meta.loading_methods ORDER BY method_id")
    ).mappings().all()
    return [dict(r) for r in rows]


@router.get("/", response_model=list[PipelineOut])
def list_pipelines(db: Session = Depends(get_db)):
    _sync_running_executions(db)
    rows = db.execute(
        text("""
            SELECT p.pipeline_id, c.name AS connection_name, t.code AS db_type_code,
                   so.source_schema, so.source_name, so.target_schema, so.target_table,
                   m.code AS method_code, m.name AS method_name,
                   p.schedule_cron, p.watermark_column, p.last_watermark_value,
                   p.batch_size, p.engine_flow_id, p.is_active, p.last_status, p.created_at
            FROM etl_meta.pipelines p
            JOIN etl_meta.source_objects so ON so.object_id = p.object_id
            JOIN etl_meta.data_connections c ON c.connection_id = so.connection_id
            JOIN etl_meta.db_types t ON t.db_type_id = c.db_type_id
            JOIN etl_meta.loading_methods m ON m.method_id = p.method_id
            ORDER BY p.pipeline_id DESC
        """)
    ).mappings().all()
    return [dict(r) for r in rows]


@router.post("/", response_model=PipelineOut, status_code=201)
def create_pipeline(payload: PipelineCreate, db: Session = Depends(get_db)):
    try:
        target_table = validate_identifier(payload.target_table)
        source_table = validate_identifier(payload.source_name)
        source_schema = validate_identifier(payload.source_schema) if payload.source_schema else None
        if payload.watermark_column:
            validate_identifier(payload.watermark_column)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    conn_row = db.execute(
        text("""
            SELECT c.connection_id, c.name, c.host, c.port, c.database_name,
                   c.username, c.encrypted_password,
                   t.code AS db_code, t.sqlalchemy_driver
            FROM etl_meta.data_connections c
            JOIN etl_meta.db_types t ON t.db_type_id = c.db_type_id
            WHERE c.connection_id = :cid
        """),
        {"cid": payload.connection_id},
    ).mappings().first()
    if not conn_row:
        raise HTTPException(status_code=404, detail="Коннектор не найден")

    method_row = db.execute(
        text("SELECT method_id, code, name FROM etl_meta.loading_methods WHERE method_id = :mid"),
        {"mid": payload.method_id},
    ).mappings().first()
    if not method_row:
        raise HTTPException(status_code=404, detail="Метод загрузки не найден")

    # 1. Инспектируем колонки внешней таблицы и маппим типы под PostgreSQL
    raw_password = decrypt_secret(conn_row["encrypted_password"])
    try:
        columns = fetch_columns(
            sqlalchemy_driver=conn_row["sqlalchemy_driver"],
            host=conn_row["host"],
            port=conn_row["port"],
            database_name=conn_row["database_name"],
            username=conn_row["username"],
            password=raw_password,
            schema=source_schema,
            table_name=source_table,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Не удалось прочитать структуру таблицы: {exc}")

    if not columns:
        raise HTTPException(status_code=400, detail="В таблице не найдены колонки")

    try:
        # 2. Сохраняем source_object и каталог колонок source_columns
        obj_row = db.execute(
            text("""
                INSERT INTO etl_meta.source_objects
                    (connection_id, source_schema, source_name, target_schema, target_table)
                VALUES
                    (:cid, :s_schema, :s_name, 'etl_raw', :t_table)
                RETURNING object_id
            """),
            {
                "cid": payload.connection_id,
                "s_schema": source_schema,
                "s_name": source_table,
                "t_table": target_table,
            },
        ).mappings().first()
        object_id = obj_row["object_id"]

        for col in columns:
            db.execute(
                text("""
                    INSERT INTO etl_meta.source_columns
                        (object_id, column_name, source_data_type, target_data_type, is_nullable, is_primary_key)
                    VALUES
                        (:oid, :cname, :stype, :ttype, :nullable, :pk)
                """),
                {
                    "oid": object_id,
                    "cname": col["column_name"],
                    "stype": col["source_data_type"],
                    "ttype": col["target_data_type"],
                    "nullable": col["is_nullable"],
                    "pk": col["is_primary_key"],
                },
            )

        # 3. Создаём запись в etl_meta.pipelines
        pipe_row = db.execute(
            text("""
                INSERT INTO etl_meta.pipelines
                    (object_id, method_id, schedule_cron, watermark_column, batch_size, engine_type, is_active)
                VALUES
                    (:oid, :mid, :cron, :wm, :batch, 'kestra', TRUE)
                RETURNING pipeline_id, created_at
            """),
            {
                "oid": object_id,
                "mid": payload.method_id,
                "cron": payload.schedule_cron,
                "wm": payload.watermark_column,
                "batch": payload.batch_size,
            },
        ).mappings().first()
        pipeline_id = pipe_row["pipeline_id"]
        flow_id = f"etl_{target_table}_{pipeline_id}"

        db.execute(
            text("UPDATE etl_meta.pipelines SET engine_flow_id = :fid WHERE pipeline_id = :pid"),
            {"fid": flow_id, "pid": pipeline_id},
        )
        db.commit()

        # 4. Генерируем YAML и деплоим в Kestra через BaseEtlEngine
        spec = _load_pipeline_spec(db, pipeline_id)
        deploy_res = _get_engine().deploy_pipeline(spec)

        db.execute(
            text("""
                UPDATE etl_meta.pipelines
                SET engine_metadata = CAST(:meta AS jsonb)
                WHERE pipeline_id = :pid
            """),
            {
                "meta": json.dumps({"namespace": deploy_res["namespace"], "yaml": deploy_res["yaml"]}),
                "pid": pipeline_id,
            },
        )
        db.commit()
    except HTTPException:
        raise
    except Exception as exc:
        db.rollback()
        raise HTTPException(status_code=400, detail=f"Ошибка создания пайплайна: {exc}")

    return {
        "pipeline_id": pipeline_id,
        "connection_name": conn_row["name"],
        "db_type_code": conn_row["db_code"],
        "source_schema": source_schema,
        "source_name": source_table,
        "target_schema": "etl_raw",
        "target_table": target_table,
        "method_code": method_row["code"],
        "method_name": method_row["name"],
        "schedule_cron": payload.schedule_cron,
        "watermark_column": payload.watermark_column,
        "last_watermark_value": None,
        "batch_size": payload.batch_size,
        "engine_flow_id": flow_id,
        "is_active": True,
        "last_status": "idle",
        "created_at": pipe_row["created_at"],
    }


@router.post("/{pipeline_id}/run", response_model=RunOut)
def run_pipeline_now(pipeline_id: int, db: Session = Depends(get_db)):
    eng_type = db.execute(
        text("SELECT engine_type FROM etl_meta.pipelines WHERE pipeline_id = :pid"),
        {"pid": pipeline_id},
    ).scalar()
    if eng_type is None:
        raise HTTPException(status_code=404, detail="Пайплайн не найден")
    if eng_type != "kestra":
        raise HTTPException(
            status_code=400,
            detail="CSV-пайплайн обновляется повторной загрузкой файла во вкладке «Загрузка CSV»",
        )

    spec = _load_pipeline_spec(db, pipeline_id)
    engine = _get_engine()

    engine.deploy_pipeline(spec)
    try:
        exec_id = engine.trigger_run(spec.namespace, spec.flow_id)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))

    run_row = db.execute(
        text("""
            INSERT INTO etl_meta.etl_runs
                (pipeline_id, engine_execution_id, status, triggered_by)
            VALUES
                (:pid, :eid, 'running', 'manual_api')
            RETURNING run_id, pipeline_id, engine_execution_id, started_at, finished_at,
                      status, rows_loaded, error_message, triggered_by
        """),
        {"pid": pipeline_id, "eid": exec_id},
    ).mappings().first()

    db.execute(
        text("UPDATE etl_meta.pipelines SET last_status = 'running', updated_at = NOW() WHERE pipeline_id = :pid"),
        {"pid": pipeline_id},
    )
    db.commit()
    return dict(run_row)

@router.get("/{pipeline_id}/runs", response_model=list[RunOut])
def get_pipeline_runs(pipeline_id: int, db: Session = Depends(get_db)):
    _sync_running_executions(db)
    exists = db.execute(
        text("SELECT 1 FROM etl_meta.pipelines WHERE pipeline_id = :pid"),
        {"pid": pipeline_id},
    ).scalar()
    if not exists:
        raise HTTPException(status_code=404, detail="Пайплайн не найден")

    rows = db.execute(
        text("""
            SELECT run_id, pipeline_id, engine_execution_id, started_at, finished_at,
                   status, rows_loaded, error_message, triggered_by
            FROM etl_meta.etl_runs
            WHERE pipeline_id = :pid
            ORDER BY run_id DESC
            LIMIT 50
        """),
        {"pid": pipeline_id},
    ).mappings().all()
    return [dict(r) for r in rows]

@router.post("/{pipeline_id}/toggle", response_model=PipelineOut)
def toggle_pipeline(pipeline_id: int, db: Session = Depends(get_db)):
    row = db.execute(
        text("SELECT is_active, engine_type FROM etl_meta.pipelines WHERE pipeline_id = :pid"),
        {"pid": pipeline_id},
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Пайплайн не найден")

    new_active = not row["is_active"]
    db.execute(
        text("UPDATE etl_meta.pipelines SET is_active = :act, updated_at = NOW() WHERE pipeline_id = :pid"),
        {"act": new_active, "pid": pipeline_id},
    )
    db.commit()

    if row["engine_type"] == "kestra":
        spec = _load_pipeline_spec(db, pipeline_id)
        _get_engine().deploy_pipeline(spec)

    items = list_pipelines(db)
    return next(p for p in items if p["pipeline_id"] == pipeline_id)


@router.delete("/{pipeline_id}", status_code=204)
def delete_pipeline(pipeline_id: int, db: Session = Depends(get_db)):
    row = db.execute(
        text("SELECT object_id, engine_flow_id, engine_type FROM etl_meta.pipelines WHERE pipeline_id = :pid"),
        {"pid": pipeline_id},
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Пайплайн не найден")

    if row["engine_type"] == "kestra" and row["engine_flow_id"]:
        _get_engine().delete_pipeline(KESTRA_NAMESPACE, row["engine_flow_id"])

    db.execute(text("DELETE FROM etl_meta.source_objects WHERE object_id = :oid"), {"oid": row["object_id"]})
    db.commit()