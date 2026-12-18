import uuid
from typing import Literal

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.database import get_db
from app.security import encrypt_secret
from app.services.csv_service import cast_value, parse_csv_content
from app.services.kestra_adapter import validate_identifier

router = APIRouter(prefix="/api/csv", tags=["CSV File Ingestion"])
BATCH_SIZE = 1000


def _ensure_csv_connection(db: Session) -> int:
    """Возвращает системный коннектор для CSV-файлов (создаёт при первом вызове)."""
    existing = db.execute(
        text("SELECT connection_id FROM etl_meta.data_connections WHERE name = 'Local_CSV_Files'")
    ).scalar()
    if existing:
        return int(existing)

    csv_type_id = db.execute(
        text("SELECT db_type_id FROM etl_meta.db_types WHERE code = 'csv'")
    ).scalar()
    if not csv_type_id:
        csv_type_id = db.execute(
            text("""
                INSERT INTO etl_meta.db_types (code, display_name, default_port, sqlalchemy_driver, jdbc_url_template)
                VALUES ('csv', 'CSV Files', NULL, 'csv', '')
                RETURNING db_type_id
            """)
        ).scalar()

    conn_id = db.execute(
        text("""
            INSERT INTO etl_meta.data_connections
                (name, description, db_type_id, host, port, database_name, username, encrypted_password)
            VALUES
                ('Local_CSV_Files', 'Системный коннектор загрузки CSV-файлов', :tid, 'localhost', 1, 'csv_uploads', 'csv_loader', :pwd)
            RETURNING connection_id
        """),
        {"tid": csv_type_id, "pwd": encrypt_secret("csv_local_unused")},
    ).scalar()
    return int(conn_id)


def _register_csv_pipeline(
    db: Session,
    filename: str,
    target_table: str,
    load_mode: str,
    columns: list[dict],
) -> int:
    """Регистрирует или обновляет метаданные CSV-пайплайна в etl_meta."""
    conn_id = _ensure_csv_connection(db)
    method_code = "full_reload" if load_mode == "replace" else "incremental"
    method_id = db.execute(
        text("SELECT method_id FROM etl_meta.loading_methods WHERE code = :code"),
        {"code": method_code},
    ).scalar() or 1

    obj_id = db.execute(
        text("""
            SELECT object_id FROM etl_meta.source_objects
            WHERE connection_id = :cid AND target_schema = 'etl_raw' AND target_table = :tt
        """),
        {"cid": conn_id, "tt": target_table},
    ).scalar()

    if not obj_id:
        obj_id = db.execute(
            text("""
                INSERT INTO etl_meta.source_objects
                    (connection_id, source_schema, source_name, target_schema, target_table)
                VALUES
                    (:cid, 'csv', :sname, 'etl_raw', :tt)
                RETURNING object_id
            """),
            {"cid": conn_id, "sname": filename[:255], "tt": target_table},
        ).scalar()
    else:
        db.execute(
            text("UPDATE etl_meta.source_objects SET source_name = :sname WHERE object_id = :oid"),
            {"sname": filename[:255], "oid": obj_id},
        )
        db.execute(text("DELETE FROM etl_meta.source_columns WHERE object_id = :oid"), {"oid": obj_id})

    for col in columns:
        db.execute(
            text("""
                INSERT INTO etl_meta.source_columns
                    (object_id, column_name, source_data_type, target_data_type, is_nullable, is_primary_key)
                VALUES
                    (:oid, :cname, 'CSV_TEXT', :ttype, :nullable, FALSE)
            """),
            {
                "oid": obj_id,
                "cname": col["column_name"],
                "ttype": col["target_data_type"],
                "nullable": col["is_nullable"],
            },
        )

    pipeline_id = db.execute(
        text("SELECT pipeline_id FROM etl_meta.pipelines WHERE object_id = :oid"),
        {"oid": obj_id},
    ).scalar()

    if not pipeline_id:
        pipeline_id = db.execute(
            text("""
                INSERT INTO etl_meta.pipelines
                    (object_id, method_id, batch_size, engine_type, engine_flow_id, is_active, last_status)
                VALUES
                    (:oid, :mid, :batch, 'python_csv', :fid, TRUE, 'running')
                RETURNING pipeline_id
            """),
            {"oid": obj_id, "mid": method_id, "batch": BATCH_SIZE, "fid": f"csv_{target_table}"},
        ).scalar()
    else:
        db.execute(
            text("""
                UPDATE etl_meta.pipelines
                SET method_id = :mid, last_status = 'running', updated_at = NOW()
                WHERE pipeline_id = :pid
            """),
            {"mid": method_id, "pid": pipeline_id},
        )

    return int(pipeline_id)


@router.post("/preview")
async def preview_csv(
    file: UploadFile = File(...),
    delimiter: str = Form("auto"),
    encoding: str = Form("auto"),
):
    """Анализирует CSV-файл: кодировка, разделитель, типы колонок и первые 5 строк."""
    raw = await file.read()
    try:
        parsed = parse_csv_content(raw, delimiter=delimiter, encoding=encoding)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Ошибка разбора CSV: {exc}")

    sample_rows = []
    for row in parsed["rows"][:5]:
        sample_rows.append(
            {col["column_name"]: row[idx] for idx, col in enumerate(parsed["columns"])}
        )

    return {
        "filename": file.filename,
        "encoding": parsed["encoding"],
        "delimiter": "\\t" if parsed["delimiter"] == "\t" else parsed["delimiter"],
        "total_rows": parsed["total_rows"],
        "columns": parsed["columns"],
        "sample_rows": sample_rows,
    }


@router.post("/upload", status_code=201)
async def upload_csv(
    file: UploadFile = File(...),
    target_table: str = Form(...),
    load_mode: Literal["replace", "append"] = Form("replace"),
    delimiter: str = Form("auto"),
    encoding: str = Form("auto"),
    db: Session = Depends(get_db),
):
    """Загружает CSV-файл в слой etl_raw и фиксирует запуск в etl_meta."""
    try:
        safe_table = validate_identifier(target_table.strip().lower())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    raw = await file.read()
    try:
        parsed = parse_csv_content(raw, delimiter=delimiter, encoding=encoding)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Ошибка разбора CSV: {exc}")

    columns = parsed["columns"]
    rows = parsed["rows"]
    filename = file.filename or f"{safe_table}.csv"
    exec_id = f"csv-{uuid.uuid4().hex[:12]}"

    pipeline_id = _register_csv_pipeline(db, filename, safe_table, load_mode, columns)
    run_id = db.execute(
        text("""
            INSERT INTO etl_meta.etl_runs (pipeline_id, engine_execution_id, status, triggered_by)
            VALUES (:pid, :eid, 'running', 'csv_upload')
            RETURNING run_id
        """),
        {"pid": pipeline_id, "eid": exec_id},
    ).scalar()
    db.commit()

    try:
        col_defs = ",\n".join(
            f'    "{c["column_name"]}" {c["target_data_type"]}' for c in columns
        )

        if load_mode == "replace":
            db.execute(text(f'DROP TABLE IF EXISTS etl_raw."{safe_table}"'))
            db.execute(text(f'CREATE TABLE etl_raw."{safe_table}" (\n{col_defs}\n)'))
        else:
            db.execute(text(f'CREATE TABLE IF NOT EXISTS etl_raw."{safe_table}" (\n{col_defs}\n)'))

        col_names = [c["column_name"] for c in columns]
        quoted_cols = ", ".join(f'"{c}"' for c in col_names)
        placeholders = ", ".join(f":p{i}" for i in range(len(col_names)))
        insert_sql = text(f'INSERT INTO etl_raw."{safe_table}" ({quoted_cols}) VALUES ({placeholders})')

        batch: list[dict] = []
        inserted = 0
        for row_idx, r in enumerate(rows, start=2):
            record = {}
            for i, col in enumerate(columns):
                try:
                    record[f"p{i}"] = cast_value(r[i], col["target_data_type"])
                except ValueError as exc:
                    raise ValueError(f"Строка {row_idx}, колонка '{col['column_name']}': {exc}")
            batch.append(record)
            if len(batch) >= BATCH_SIZE:
                db.execute(insert_sql, batch)
                inserted += len(batch)
                batch.clear()

        if batch:
            db.execute(insert_sql, batch)
            inserted += len(batch)

        db.execute(
            text("""
                UPDATE etl_meta.etl_runs
                SET status = 'completed', finished_at = NOW(), rows_loaded = :cnt
                WHERE run_id = :rid
            """),
            {"cnt": inserted, "rid": run_id},
        )
        db.execute(
            text("""
                UPDATE etl_meta.pipelines
                SET last_status = 'completed', updated_at = NOW()
                WHERE pipeline_id = :pid
            """),
            {"pid": pipeline_id},
        )
        db.commit()

        return {
            "pipeline_id": pipeline_id,
            "run_id": int(run_id),
            "target_schema": "etl_raw",
            "target_table": safe_table,
            "rows_loaded": inserted,
            "encoding": parsed["encoding"],
            "delimiter": "\\t" if parsed["delimiter"] == "\t" else parsed["delimiter"],
            "columns": columns,
        }

    except Exception as exc:
        db.rollback()
        db.execute(
            text("""
                UPDATE etl_meta.etl_runs
                SET status = 'failed', finished_at = NOW(), error_message = :err
                WHERE run_id = :rid
            """),
            {"err": str(exc)[:500], "rid": run_id},
        )
        db.execute(
            text("""
                UPDATE etl_meta.pipelines
                SET last_status = 'failed', updated_at = NOW()
                WHERE pipeline_id = :pid
            """),
            {"pid": pipeline_id},
        )
        db.commit()
        raise HTTPException(status_code=400, detail=f"Ошибка загрузки CSV: {exc}")