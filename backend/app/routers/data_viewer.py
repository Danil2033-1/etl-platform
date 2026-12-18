from decimal import Decimal, InvalidOperation
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.database import get_db

router = APIRouter(prefix="/api/data", tags=["DWH Data Viewer & Dashboard"])

ALLOWED_SCHEMAS = {"etl_raw", "etl_mart"}
NUMERIC_TYPES = {
    "smallint",
    "integer",
    "bigint",
    "numeric",
    "decimal",
    "real",
    "double precision",
}
OP_MAP = {
    "eq": "=",
    "neq": "!=",
    "gt": ">",
    "gte": ">=",
    "lt": "<",
    "lte": "<=",
}


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _cast_filter_value(raw_val: str, data_type: str):
    if data_type in NUMERIC_TYPES:
        try:
            return Decimal(raw_val.replace(",", "."))
        except InvalidOperation:
            raise HTTPException(
                status_code=400,
                detail=f"Для числовой колонки ({data_type}) требуется числовое значение",
            )
    if data_type == "boolean":
        low = raw_val.strip().lower()
        if low in ("true", "1", "t", "yes", "да"):
            return True
        if low in ("false", "0", "f", "no", "нет"):
            return False
        raise HTTPException(
            status_code=400,
            detail="Для булевой колонки укажите true/false или 1/0",
        )
    return raw_val


@router.get("/summary")
def get_dashboard_summary(db: Session = Depends(get_db)):
    """Сводные метрики платформы для главного дашборда."""
    connections_count = db.execute(
        text("SELECT COUNT(*) FROM etl_meta.data_connections")
    ).scalar() or 0

    pipe_stats = db.execute(
        text("""
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE is_active) AS active,
                COUNT(*) FILTER (WHERE last_status = 'failed') AS failed
            FROM etl_meta.pipelines
        """)
    ).mappings().first()

    run_stats = db.execute(
        text("""
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE status = 'completed') AS completed,
                COUNT(*) FILTER (WHERE status = 'failed') AS failed,
                COALESCE(SUM(rows_loaded) FILTER (WHERE status = 'completed'), 0) AS total_rows_loaded
            FROM etl_meta.etl_runs
        """)
    ).mappings().first()

    dwh_tables_count = db.execute(
        text("""
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema IN ('etl_raw', 'etl_mart')
              AND table_type = 'BASE TABLE'
        """)
    ).scalar() or 0

    return {
        "connections_count": int(connections_count),
        "pipelines_total": int(pipe_stats["total"]),
        "pipelines_active": int(pipe_stats["active"]),
        "pipelines_failed": int(pipe_stats["failed"]),
        "runs_total": int(run_stats["total"]),
        "runs_completed": int(run_stats["completed"]),
        "runs_failed": int(run_stats["failed"]),
        "total_rows_loaded": int(run_stats["total_rows_loaded"]),
        "dwh_tables_count": int(dwh_tables_count),
    }


@router.get("/tables")
def list_dwh_tables(db: Session = Depends(get_db)):
    """Список всех загруженных таблиц в слоях etl_raw и etl_mart."""
    rows = db.execute(
        text("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema IN ('etl_raw', 'etl_mart')
              AND table_type = 'BASE TABLE'
            ORDER BY table_schema, table_name
        """)
    ).mappings().all()

    result = []
    for r in rows:
        schema = r["table_schema"]
        table = r["table_name"]
        row_count = db.execute(
            text(f"SELECT COUNT(*) FROM {_quote_ident(schema)}.{_quote_ident(table)}")
        ).scalar() or 0
        result.append(
            {
                "schema_name": schema,
                "table_name": table,
                "row_count": int(row_count),
            }
        )
    return result


@router.get("/tables/{schema}/{table}")
def query_table_data(
    schema: str,
    table: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    sort_by: str | None = Query(default=None),
    sort_order: Literal["asc", "desc"] = Query(default="asc"),
    filter_col: str | None = Query(default=None),
    filter_op: Literal["eq", "neq", "gt", "gte", "lt", "lte", "like"] | None = Query(default=None),
    filter_val: str | None = Query(default=None),
    db: Session = Depends(get_db),
):
    """Безопасный просмотр данных таблицы с фильтрацией, сортировкой и пагинацией."""
    if schema not in ALLOWED_SCHEMAS:
        raise HTTPException(status_code=403, detail="Доступ разрешён только к схемам etl_raw и etl_mart")

    cols_rows = db.execute(
        text("""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = :schema AND table_name = :table
            ORDER BY ordinal_position
        """),
        {"schema": schema, "table": table},
    ).mappings().all()

    if not cols_rows:
        raise HTTPException(status_code=404, detail="Таблица не найдена в DWH")

    columns_meta = [{"name": c["column_name"], "type": c["data_type"]} for c in cols_rows]
    col_types = {c["column_name"]: c["data_type"] for c in cols_rows}

    where_sql = ""
    params: dict = {}

    if filter_col and filter_op and filter_val is not None and filter_val != "":
        if filter_col not in col_types:
            raise HTTPException(status_code=400, detail=f"Колонка '{filter_col}' не найдена")

        col_ident = _quote_ident(filter_col)
        if filter_op == "like":
            where_sql = f"WHERE CAST({col_ident} AS TEXT) ILIKE :filter_val"
            params["filter_val"] = filter_val if "%" in filter_val else f"%{filter_val}%"
        else:
            sql_op = OP_MAP[filter_op]
            params["filter_val"] = _cast_filter_value(filter_val, col_types[filter_col])
            where_sql = f"WHERE {col_ident} {sql_op} :filter_val"

    order_col = sort_by if sort_by else columns_meta[0]["name"]
    if order_col not in col_types:
        raise HTTPException(status_code=400, detail=f"Колонка сортировки '{order_col}' не найдена")

    direction = "DESC" if sort_order == "desc" else "ASC"
    full_table = f"{_quote_ident(schema)}.{_quote_ident(table)}"
    offset = (page - 1) * page_size

    try:
        total_rows = db.execute(
            text(f"SELECT COUNT(*) FROM {full_table} {where_sql}"),
            params,
        ).scalar() or 0

        data_params = {**params, "limit": page_size, "offset": offset}
        data_rows = db.execute(
            text(
                f"SELECT * FROM {full_table} {where_sql} "
                f"ORDER BY {_quote_ident(order_col)} {direction} "
                f"LIMIT :limit OFFSET :offset"
            ),
            data_params,
        ).mappings().all()
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Некорректные параметры фильтра: {exc}")

    return {
        "schema_name": schema,
        "table_name": table,
        "columns": columns_meta,
        "total_rows": int(total_rows),
        "page": page,
        "page_size": page_size,
        "total_pages": max(1, (int(total_rows) + page_size - 1) // page_size),
        "rows": [dict(r) for r in data_rows],
    }