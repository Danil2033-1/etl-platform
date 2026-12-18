from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import URL


def build_connection_url(
    sqlalchemy_driver: str,
    host: str,
    port: int,
    database_name: str,
    username: str,
    password: str,
) -> URL:
    # URL.create безопасно экранирует спецсимволы в пароле (@, :, ! и т.д.)
    return URL.create(
        drivername=sqlalchemy_driver,
        username=username,
        password=password,
        host=host,
        port=port,
        database=database_name,
    )


def map_type_to_postgres(source_type: str) -> str:
    """Приводит типы данных разных СУБД (MySQL, MSSQL, PostgreSQL) к типам PostgreSQL."""
    t = source_type.upper().strip()

    if "TINYINT(1)" in t or t in ("BIT", "BOOL", "BOOLEAN"):
        return "BOOLEAN"
    if "BIGINT" in t:
        return "BIGINT"
    if "SMALLINT" in t or "TINYINT" in t:
        return "SMALLINT"
    if "INT" in t:
        return "INTEGER"
    if "DECIMAL" in t or "NUMERIC" in t or "MONEY" in t:
        return t.replace("DECIMAL", "NUMERIC") if "(" in t else "NUMERIC(18, 4)"
    if "DOUBLE" in t or "FLOAT" in t:
        return "DOUBLE PRECISION"
    if "TIMESTAMPTZ" in t or "WITH TIME ZONE" in t:
        return "TIMESTAMPTZ"
    if "DATETIME" in t or "TIMESTAMP" in t:
        return "TIMESTAMP"
    if t == "DATE":
        return "DATE"
    if "JSON" in t:
        return "JSONB"
    if "UUID" in t:
        return "UUID"
    if "TEXT" in t or "CLOB" in t:
        return "TEXT"
    if "VARCHAR" in t or "NVARCHAR" in t or "CHAR" in t:
        return t.replace("NVARCHAR", "VARCHAR")

    return "TEXT"


def test_db_connection(
    sqlalchemy_driver: str,
    host: str,
    port: int,
    database_name: str,
    username: str,
    password: str,
) -> tuple[bool, str]:
    url = build_connection_url(sqlalchemy_driver, host, port, database_name, username, password)
    engine = create_engine(url, connect_args={"connect_timeout": 5})
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True, "Подключение успешно установлено"
    except Exception as exc:
        return False, str(exc)
    finally:
        engine.dispose()


def fetch_tables(
    db_code: str,
    sqlalchemy_driver: str,
    host: str,
    port: int,
    database_name: str,
    username: str,
    password: str,
) -> list[dict]:
    url = build_connection_url(sqlalchemy_driver, host, port, database_name, username, password)
    engine = create_engine(url, connect_args={"connect_timeout": 5})
    result: list[dict] = []
    try:
        inspector = inspect(engine)
        if db_code == "postgresql":
            schemas = [
                s for s in inspector.get_schema_names()
                if s not in ("pg_catalog", "information_schema") and not s.startswith("pg_toast")
            ]
            for schema in schemas:
                for table in inspector.get_table_names(schema=schema):
                    result.append({"schema": schema, "table": table})
        elif db_code == "mysql":
            for table in inspector.get_table_names(schema=database_name):
                result.append({"schema": database_name, "table": table})
        else:
            for table in inspector.get_table_names():
                result.append({"schema": "dbo", "table": table})
        return result
    finally:
        engine.dispose()


def fetch_columns(
    sqlalchemy_driver: str,
    host: str,
    port: int,
    database_name: str,
    username: str,
    password: str,
    schema: str | None,
    table_name: str,
) -> list[dict]:
    url = build_connection_url(sqlalchemy_driver, host, port, database_name, username, password)
    engine = create_engine(url, connect_args={"connect_timeout": 5})
    try:
        inspector = inspect(engine)
        columns = inspector.get_columns(table_name, schema=schema)
        pk_info = inspector.get_pk_constraint(table_name, schema=schema) or {}
        pk_cols = set(pk_info.get("constrained_columns", []))

        mapped = []
        for col in columns:
            col_type = col["type"]
            raw_type = str(col_type)
            if "TINYINT" in raw_type.upper() and getattr(col_type, "display_width", None) == 1:
                raw_type = "TINYINT(1)"

            mapped.append(
                {
                    "column_name": col["name"],
                    "source_data_type": raw_type,
                    "target_data_type": map_type_to_postgres(raw_type),
                    "is_nullable": bool(col.get("nullable", True)),
                    "is_primary_key": col["name"] in pk_cols,
                }
            )
        return mapped
    finally:
        engine.dispose()