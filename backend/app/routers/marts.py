from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.database import get_db
from app.services.kestra_adapter import validate_identifier
from app.services.mart_service import (
    _drop_existing_mart_object,
    build_dynamic_presets,
    ensure_marts_metadata_table,
    materialize_mart,
    preview_mart_sql,
    validate_mart_sql,
)

router = APIRouter(prefix="/api/marts", tags=["Data Marts (ELT)"])


class MartCreate(BaseModel):
    name: str = Field(..., min_length=2, max_length=120)
    target_table: str = Field(..., min_length=2, max_length=63)
    description: str | None = None
    sql_query: str = Field(..., min_length=10)
    materialization: Literal["table", "view"] = "table"
    build_immediately: bool = True


class MartUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=120)
    description: str | None = None
    sql_query: str | None = Field(default=None, min_length=10)
    materialization: Literal["table", "view"] | None = None


class MartPreviewRequest(BaseModel):
    sql_query: str = Field(..., min_length=10)


class MartOut(BaseModel):
    mart_id: int
    name: str
    target_table: str
    description: str | None
    sql_query: str
    materialization: str
    last_status: str
    last_run_at: datetime | None
    rows_affected: int
    duration_ms: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime


def _fetch_mart(db: Session, mart_id: int) -> dict:
    row = db.execute(
        text("SELECT * FROM etl_meta.data_marts WHERE mart_id = :mid"),
        {"mid": mart_id},
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Витрина не найдена")
    return dict(row)


def _run_build(db: Session, mart: dict) -> dict:
    mid = mart["mart_id"]
    try:
        rows_cnt, dur_ms = materialize_mart(
            db,
            target_table=mart["target_table"],
            raw_sql=mart["sql_query"],
            materialization=mart["materialization"],
        )
        db.execute(
            text("""
                UPDATE etl_meta.data_marts
                SET last_status = 'completed',
                    last_run_at = NOW(),
                    rows_affected = :rows,
                    duration_ms = :dur,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE mart_id = :mid
            """),
            {"rows": rows_cnt, "dur": dur_ms, "mid": mid},
        )
        db.commit()
    except Exception as exc:
        db.rollback()
        db.execute(
            text("""
                UPDATE etl_meta.data_marts
                SET last_status = 'failed',
                    last_run_at = NOW(),
                    last_error = :err,
                    updated_at = NOW()
                WHERE mart_id = :mid
            """),
            {"err": str(exc)[:500], "mid": mid},
        )
        db.commit()
        raise HTTPException(status_code=400, detail=f"Ошибка сборки витрины: {exc}")

    return _fetch_mart(db, mid)


@router.get("/presets")
def get_mart_presets(db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    return build_dynamic_presets(db)


@router.post("/preview")
def preview_mart(payload: MartPreviewRequest, db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    try:
        return preview_mart_sql(db, payload.sql_query, limit=10)
    except Exception as exc:
        db.rollback()
        raise HTTPException(status_code=400, detail=f"Ошибка SQL-предпросмотра: {exc}")


@router.get("/", response_model=list[MartOut])
def list_marts(db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    rows = db.execute(
        text("SELECT * FROM etl_meta.data_marts ORDER BY mart_id DESC")
    ).mappings().all()
    return [dict(r) for r in rows]


@router.post("/", response_model=MartOut, status_code=201)
def create_mart(payload: MartCreate, db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    try:
        safe_table = validate_identifier(payload.target_table.strip().lower())
        cleaned_sql = validate_mart_sql(payload.sql_query)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    dup = db.execute(
        text("""
            SELECT 1 FROM etl_meta.data_marts
            WHERE name = :name OR target_table = :tt
        """),
        {"name": payload.name.strip(), "tt": safe_table},
    ).scalar()
    if dup:
        raise HTTPException(
            status_code=409,
            detail="Витрина с таким названием или целевой таблицей уже существует",
        )

    mart_id = db.execute(
        text("""
            INSERT INTO etl_meta.data_marts
                (name, target_table, description, sql_query, materialization)
            VALUES
                (:name, :tt, :desc, :sql, :mat)
            RETURNING mart_id
        """),
        {
            "name": payload.name.strip(),
            "tt": safe_table,
            "desc": payload.description.strip() if payload.description else None,
            "sql": cleaned_sql,
            "mat": payload.materialization,
        },
    ).scalar()
    db.commit()

    mart = _fetch_mart(db, int(mart_id))
    if payload.build_immediately:
        return _run_build(db, mart)
    return mart


@router.put("/{mart_id}", response_model=MartOut)
def update_mart(mart_id: int, payload: MartUpdate, db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    mart = _fetch_mart(db, mart_id)

    new_name = payload.name.strip() if payload.name else mart["name"]
    new_desc = payload.description.strip() if payload.description is not None else mart["description"]
    new_mat = payload.materialization or mart["materialization"]
    try:
        new_sql = validate_mart_sql(payload.sql_query) if payload.sql_query else mart["sql_query"]
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    db.execute(
        text("""
            UPDATE etl_meta.data_marts
            SET name = :name,
                description = :desc,
                sql_query = :sql,
                materialization = :mat,
                updated_at = NOW()
            WHERE mart_id = :mid
        """),
        {"name": new_name, "desc": new_desc, "sql": new_sql, "mat": new_mat, "mid": mart_id},
    )
    db.commit()
    return _fetch_mart(db, mart_id)


@router.post("/build-all")
def build_all_marts(db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    marts = db.execute(text("SELECT * FROM etl_meta.data_marts ORDER BY mart_id")).mappings().all()
    if not marts:
        return {"total": 0, "completed": 0, "failed": 0, "results": []}

    completed = 0
    failed = 0
    results = []
    for m in marts:
        try:
            updated = _run_build(db, dict(m))
            completed += 1
            results.append(
                {
                    "mart_id": updated["mart_id"],
                    "target_table": updated["target_table"],
                    "status": "completed",
                    "rows_affected": updated["rows_affected"],
                    "duration_ms": updated["duration_ms"],
                }
            )
        except HTTPException as exc:
            failed += 1
            results.append(
                {
                    "mart_id": m["mart_id"],
                    "target_table": m["target_table"],
                    "status": "failed",
                    "error": exc.detail,
                }
            )
    return {"total": len(marts), "completed": completed, "failed": failed, "results": results}


@router.post("/{mart_id}/build", response_model=MartOut)
def build_single_mart(mart_id: int, db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    mart = _fetch_mart(db, mart_id)
    return _run_build(db, mart)


@router.delete("/{mart_id}", status_code=204)
def delete_mart(mart_id: int, db: Session = Depends(get_db)):
    ensure_marts_metadata_table(db)
    mart = _fetch_mart(db, mart_id)
    _drop_existing_mart_object(db, mart["target_table"])
    db.execute(text("DELETE FROM etl_meta.data_marts WHERE mart_id = :mid"), {"mid": mart_id})
    db.commit()