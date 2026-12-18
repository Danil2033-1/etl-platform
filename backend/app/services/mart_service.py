import re
import time

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.services.kestra_adapter import validate_identifier

BLOCK_COMMENT_RE = re.compile(r"/\*[\s\S]*?\*/")
LINE_COMMENT_RE = re.compile(r"--[^\n]*")
FORBIDDEN_SQL_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|COPY|EXECUTE|CALL|DO|VACUUM|ANALYZE|SET|RESET|LOCK|PG_SLEEP|PG_TERMINATE_BACKEND)\b",
    re.IGNORECASE,
)
FORBIDDEN_SCHEMA_RE = re.compile(
    r"\b(etl_meta|pg_shadow|pg_authid|pg_roles|pg_stat_activity)\b",
    re.IGNORECASE,
)


def ensure_marts_metadata_table(db: Session) -> None:
    """Создаёт таблицу метаданных витрин etl_meta.data_marts при первом обращении."""
    db.execute(text("CREATE SCHEMA IF NOT EXISTS etl_mart"))
    db.execute(
        text("""
            CREATE TABLE IF NOT EXISTS etl_meta.data_marts (
                mart_id SERIAL PRIMARY KEY,
                name VARCHAR(120) NOT NULL UNIQUE,
                target_table VARCHAR(63) NOT NULL UNIQUE,
                description TEXT,
                sql_query TEXT NOT NULL,
                materialization VARCHAR(20) NOT NULL DEFAULT 'table'
                    CHECK (materialization IN ('table', 'view')),
                last_status VARCHAR(20) NOT NULL DEFAULT 'idle',
                last_run_at TIMESTAMPTZ,
                rows_affected INTEGER DEFAULT 0,
                duration_ms INTEGER DEFAULT 0,
                last_error TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
    )
    db.commit()


def validate_mart_sql(raw_sql: str) -> str:
    """Проверяет, что запрос является безопасным одиночным SELECT/WITH без доступа к etl_meta."""
    if not raw_sql or not raw_sql.strip():
        raise ValueError("SQL-запрос не может быть пустым")

    no_comments = LINE_COMMENT_RE.sub("", BLOCK_COMMENT_RE.sub("", raw_sql)).strip()
    cleaned = no_comments.rstrip(";").strip()
    if not cleaned:
        raise ValueError("SQL-запрос пуст после удаления комментариев")

    if ";" in cleaned:
        raise ValueError("Разрешён только один SQL-запрос SELECT (без точки с запятой внутри)")

    if not re.match(r"^(SELECT|WITH)\b", cleaned, re.IGNORECASE):
        raise ValueError("Запрос витрины должен начинаться с SELECT или WITH")

    bad_kw = FORBIDDEN_SQL_RE.search(cleaned)
    if bad_kw:
        raise ValueError(f"Запрещённая SQL-инструкция в запросе витрины: {bad_kw.group(1).upper()}")

    bad_schema = FORBIDDEN_SCHEMA_RE.search(cleaned)
    if bad_schema:
        raise ValueError(f"Доступ к служебному объекту '{bad_schema.group(1)}' запрещён")

    return cleaned


def _drop_existing_mart_object(db: Session, target_table: str) -> None:
    """Аккуратно удаляет существующую таблицу или VIEW в etl_mart (без конфликта типов)."""
    relkind = db.execute(
        text("""
            SELECT c.relkind
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'etl_mart' AND c.relname = :tname
        """),
        {"tname": target_table},
    ).scalar()

    if relkind == "v":
        db.execute(text(f'DROP VIEW IF EXISTS etl_mart."{target_table}" CASCADE'))
    elif relkind == "m":
        db.execute(text(f'DROP MATERIALIZED VIEW IF EXISTS etl_mart."{target_table}" CASCADE'))
    elif relkind is not None:
        db.execute(text(f'DROP TABLE IF EXISTS etl_mart."{target_table}" CASCADE'))


def preview_mart_sql(db: Session, raw_sql: str, limit: int = 10) -> dict:
    """Выполняет безопасный предпросмотр SQL-запроса (первые N строк) без создания витрины."""
    cleaned_sql = validate_mart_sql(raw_sql)
    wrapped = f"SELECT * FROM (\n{cleaned_sql}\n) AS _mart_preview LIMIT {int(limit)}"
    result = db.connection().exec_driver_sql(wrapped)
    columns = list(result.keys())
    rows = [dict(zip(columns, row)) for row in result.fetchall()]
    return {"columns": columns, "rows": rows, "preview_count": len(rows)}


def materialize_mart(db: Session, target_table: str, raw_sql: str, materialization: str) -> tuple[int, int]:
    """Собирает витрину в etl_mart (атомарная подмена для TABLE или пересоздание для VIEW)."""
    safe_table = validate_identifier(target_table)
    cleaned_sql = validate_mart_sql(raw_sql)
    t0 = time.perf_counter()

    db.execute(text("CREATE SCHEMA IF NOT EXISTS etl_mart"))
    conn = db.connection()

    if materialization == "view":
        _drop_existing_mart_object(db, safe_table)
        conn.exec_driver_sql(f'CREATE VIEW etl_mart."{safe_table}" AS\n{cleaned_sql}')
    else:
        tmp_table = f"{safe_table[:55]}__tmp"
        db.execute(text(f'DROP TABLE IF EXISTS etl_mart."{tmp_table}"'))
        conn.exec_driver_sql(f'CREATE TABLE etl_mart."{tmp_table}" AS\n{cleaned_sql}')
        _drop_existing_mart_object(db, safe_table)
        db.execute(text(f'ALTER TABLE etl_mart."{tmp_table}" RENAME TO "{safe_table}"'))

    row_count = int(db.execute(text(f'SELECT COUNT(*) FROM etl_mart."{safe_table}"')).scalar() or 0)
    duration_ms = max(1, int((time.perf_counter() - t0) * 1000))
    return row_count, duration_ms


def build_dynamic_presets(db: Session) -> list[dict]:
    """Генерирует готовые шаблоны витрин на основе реально загруженных таблиц в etl_raw."""
    rows = db.execute(
        text("""
            SELECT table_name, column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'etl_raw'
            ORDER BY table_name, ordinal_position
        """)
    ).mappings().all()

    tables: dict[str, dict[str, str]] = {}
    for r in rows:
        tables.setdefault(r["table_name"], {})[r["column_name"]] = r["data_type"]

    presets: list[dict] = []

    # 1. Кросс-системная сводка по всем таблицам etl_raw (PG + MySQL + CSV)
    if tables:
        union_parts = []
        for tname in sorted(tables.keys()):
            if tname.startswith("postgresql_") or tname.startswith("src_"):
                src_label = "PostgreSQL"
            elif tname.startswith("mysql_"):
                src_label = "MySQL"
            elif tname.startswith("csv_"):
                src_label = "CSV"
            else:
                src_label = "Other"

            union_parts.append(
                f"SELECT '{src_label}'::text AS source_system, "
                f"'{tname}'::text AS raw_table, "
                f"COUNT(*)::bigint AS rows_count, "
                f"NOW() AS calculated_at "
                f'FROM etl_raw."{tname}"'
            )

        presets.append(
            {
                "id": "cross_source_summary",
                "name": "Кросс-системная сводка DWH (PG + MySQL + CSV)",
                "target_table": "mart_cross_source_summary",
                "materialization": "table",
                "description": "Единый реестр объёмов данных по всем разнородным источникам слоя etl_raw",
                "sql_query": "\nUNION ALL\n".join(union_parts) + "\nORDER BY rows_count DESC",
            }
        )

    # 2. Аналитика каталога товаров из MySQL
    if "mysql_warehouse_products" in tables:
        cols = tables["mysql_warehouse_products"]
        if {"in_stock", "price", "product_id"}.issubset(cols.keys()):
            presets.append(
                {
                    "id": "mysql_products_analytics",
                    "name": "Сводка по каталогу и остаткам (MySQL)",
                    "target_table": "mart_products_analytics",
                    "materialization": "table",
                    "description": "Агрегация товаров из MySQL по статусу наличия: количество SKU, средняя/мин/макс цена и стоимость каталога",
                    "sql_query": (
                        "SELECT\n"
                        "    CASE WHEN in_stock THEN 'В наличии' ELSE 'Нет на складе' END AS stock_status,\n"
                        "    COUNT(*) AS sku_count,\n"
                        "    ROUND(AVG(price)::numeric, 2) AS avg_price,\n"
                        "    MIN(price) AS min_price,\n"
                        "    MAX(price) AS max_price,\n"
                        "    SUM(price) AS total_catalog_value\n"
                        "FROM etl_raw.mysql_warehouse_products\n"
                        "GROUP BY in_stock\n"
                        "ORDER BY sku_count DESC"
                    ),
                }
            )

    # 3. Рейтинг поставщиков по городам из CSV
    if "csv_suppliers" in tables:
        cols = tables["csv_suppliers"]
        if {"gorod", "summa_kontrakta", "aktiven"}.issubset(cols.keys()):
            presets.append(
                {
                    "id": "csv_suppliers_by_city",
                    "name": "Контракты поставщиков по городам (CSV)",
                    "target_table": "mart_suppliers_by_city",
                    "materialization": "table",
                    "description": "Агрегация контрактов поставщиков из CSV по городам с долей в общем бюджете",
                    "sql_query": (
                        "SELECT\n"
                        "    gorod AS city,\n"
                        "    COUNT(*) AS suppliers_total,\n"
                        "    COUNT(*) FILTER (WHERE aktiven) AS active_suppliers,\n"
                        "    SUM(summa_kontrakta) AS total_contract_sum,\n"
                        "    ROUND(\n"
                        "        100.0 * SUM(summa_kontrakta) / NULLIF(SUM(SUM(summa_kontrakta)) OVER (), 0),\n"
                        "        2\n"
                        "    ) AS budget_share_pct\n"
                        "FROM etl_raw.csv_suppliers\n"
                        "GROUP BY gorod\n"
                        "ORDER BY total_contract_sum DESC"
                    ),
                }
            )

    return presets