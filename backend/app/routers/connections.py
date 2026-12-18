from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas import (
    ColumnInfo,
    ConnectionCreate,
    ConnectionOut,
    ConnectionTestRequest,
    DbTypeOut,
    TableInfo,
)
from app.security import decrypt_secret, encrypt_secret
from app.services.schema_inspector import fetch_columns, fetch_tables, test_db_connection

router = APIRouter(prefix="/api/connections", tags=["Connections & Schema Inspector"])


def _get_db_type(db: Session, db_type_id: int) -> dict:
    row = db.execute(
        text("""
            SELECT db_type_id, code, display_name, sqlalchemy_driver, default_port
            FROM etl_meta.db_types
            WHERE db_type_id = :id AND is_enabled = TRUE
        """),
        {"id": db_type_id},
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Тип СУБД не найден")
    if not row["sqlalchemy_driver"]:
        raise HTTPException(status_code=400, detail="Для данного типа источника подключение к БД не поддерживается")
    return dict(row)


def _get_connection_with_driver(db: Session, connection_id: int) -> dict:
    row = db.execute(
        text("""
            SELECT c.connection_id, c.host, c.port, c.database_name, c.username,
                   c.encrypted_password, t.code AS db_code, t.sqlalchemy_driver
            FROM etl_meta.data_connections c
            JOIN etl_meta.db_types t ON t.db_type_id = c.db_type_id
            WHERE c.connection_id = :id
        """),
        {"id": connection_id},
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Коннектор не найден")
    return dict(row)


@router.get("/db-types", response_model=list[DbTypeOut])
def list_db_types(db: Session = Depends(get_db)):
    rows = db.execute(
        text("""
            SELECT db_type_id, code, display_name, default_port
            FROM etl_meta.db_types
            WHERE is_enabled = TRUE
            ORDER BY db_type_id
        """)
    ).mappings().all()
    return [dict(r) for r in rows]


@router.get("/", response_model=list[ConnectionOut])
def list_connections(db: Session = Depends(get_db)):
    rows = db.execute(
        text("""
            SELECT c.connection_id, c.name, c.description, c.db_type_id,
                   t.code AS db_type_code, t.display_name AS db_type_name,
                   c.host, c.port, c.database_name, c.username,
                   c.is_active, c.created_at
            FROM etl_meta.data_connections c
            JOIN etl_meta.db_types t ON t.db_type_id = c.db_type_id
            ORDER BY c.connection_id DESC
        """)
    ).mappings().all()
    return [dict(r) for r in rows]


@router.post("/test")
def test_connection(payload: ConnectionTestRequest, db: Session = Depends(get_db)):
    db_type = _get_db_type(db, payload.db_type_id)
    ok, msg = test_db_connection(
        sqlalchemy_driver=db_type["sqlalchemy_driver"],
        host=payload.host,
        port=payload.port,
        database_name=payload.database_name,
        username=payload.username,
        password=payload.password,
    )
    if not ok:
        raise HTTPException(status_code=400, detail=f"Ошибка подключения: {msg}")
    return {"status": "ok", "message": msg}


@router.post("/", response_model=ConnectionOut, status_code=201)
def create_connection(payload: ConnectionCreate, db: Session = Depends(get_db)):
    db_type = _get_db_type(db, payload.db_type_id)

    # 1. Проверяем реальное подключение перед сохранением
    ok, msg = test_db_connection(
        sqlalchemy_driver=db_type["sqlalchemy_driver"],
        host=payload.host,
        port=payload.port,
        database_name=payload.database_name,
        username=payload.username,
        password=payload.password,
    )
    if not ok:
        raise HTTPException(status_code=400, detail=f"Коннектор не прошёл проверку: {msg}")

    # 2. Шифруем пароль и сохраняем в etl_meta.data_connections
    encrypted_pwd = encrypt_secret(payload.password)
    try:
        row = db.execute(
            text("""
                INSERT INTO etl_meta.data_connections
                    (name, description, db_type_id, host, port, database_name, username, encrypted_password)
                VALUES
                    (:name, :description, :db_type_id, :host, :port, :database_name, :username, :encrypted_password)
                RETURNING connection_id, name, description, db_type_id, host, port,
                          database_name, username, is_active, created_at
            """),
            {
                "name": payload.name,
                "description": payload.description,
                "db_type_id": payload.db_type_id,
                "host": payload.host,
                "port": payload.port,
                "database_name": payload.database_name,
                "username": payload.username,
                "encrypted_password": encrypted_pwd,
            },
        ).mappings().first()
        db.commit()
    except Exception as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail=f"Не удалось сохранить коннектор: {exc}")

    return {
        **dict(row),
        "db_type_code": db_type["code"],
        "db_type_name": db_type["display_name"],
    }


@router.get("/{connection_id}/tables", response_model=list[TableInfo])
def get_source_tables(connection_id: int, db: Session = Depends(get_db)):
    conn_info = _get_connection_with_driver(db, connection_id)
    raw_password = decrypt_secret(conn_info["encrypted_password"])
    try:
        tables = fetch_tables(
            db_code=conn_info["db_code"],
            sqlalchemy_driver=conn_info["sqlalchemy_driver"],
            host=conn_info["host"],
            port=conn_info["port"],
            database_name=conn_info["database_name"],
            username=conn_info["username"],
            password=raw_password,
        )
        return [{"schema_name": t["schema"], "table_name": t["table"]} for t in tables]
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Ошибка чтения списка таблиц: {exc}")


@router.get("/{connection_id}/tables/{table_name}/columns", response_model=list[ColumnInfo])
def get_table_columns(
    connection_id: int,
    table_name: str,
    schema: str | None = Query(default=None),
    db: Session = Depends(get_db),
):
    conn_info = _get_connection_with_driver(db, connection_id)
    raw_password = decrypt_secret(conn_info["encrypted_password"])
    try:
        return fetch_columns(
            sqlalchemy_driver=conn_info["sqlalchemy_driver"],
            host=conn_info["host"],
            port=conn_info["port"],
            database_name=conn_info["database_name"],
            username=conn_info["username"],
            password=raw_password,
            schema=schema,
            table_name=table_name,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Ошибка чтения структуры таблицы: {exc}")


@router.delete("/{connection_id}", status_code=204)
def delete_connection(connection_id: int, db: Session = Depends(get_db)):
    res = db.execute(
        text("DELETE FROM etl_meta.data_connections WHERE connection_id = :id"),
        {"id": connection_id},
    )
    db.commit()
    if res.rowcount == 0:
        raise HTTPException(status_code=404, detail="Коннектор не найден")