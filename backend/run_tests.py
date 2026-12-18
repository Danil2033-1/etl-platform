import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

from app.database import SessionLocal  # noqa: E402
from app.security import decrypt_secret  # noqa: E402

API_BASE = "http://127.0.0.1:8000"


# ---------- HTTP-КЛИЕНТ (БЕЗ ВНЕШНИХ ЗАВИСИМОСТЕЙ) ----------
def api_call(method: str, path: str, payload: dict | None = None, timeout: int = 120) -> tuple[int, dict | list | None]:
    url = f"{API_BASE}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"detail": raw}


def api_upload_csv(path: str, fields: dict[str, str], filename: str, csv_bytes: bytes, timeout: int = 240) -> tuple[int, dict]:
    boundary = f"----ETLBenchBoundary{uuid.uuid4().hex}"
    chunks: list[bytes] = []

    for k, v in fields.items():
        chunks.append(f"--{boundary}\r\n".encode())
        chunks.append(f'Content-Disposition: form-data; name="{k}"\r\n\r\n'.encode())
        chunks.append(f"{v}\r\n".encode("utf-8"))

    chunks.append(f"--{boundary}\r\n".encode())
    chunks.append(f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'.encode())
    chunks.append(b"Content-Type: text/csv\r\n\r\n")
    chunks.append(csv_bytes)
    chunks.append(f"\r\n--{boundary}--\r\n".encode())

    body = b"".join(chunks)
    req = urllib.request.Request(
        f"{API_BASE}{path}",
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"detail": raw}


# ---------- ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ БД И KESTRA ----------
def get_pg_source_connection():
    """Берёт первый зарегистрированный PostgreSQL-коннектор из etl_meta."""
    with SessionLocal() as db:
        row = db.execute(
            text("""
                SELECT c.connection_id, c.name, c.host, c.port, c.database_name,
                       c.username, c.encrypted_password, dt.sqlalchemy_driver
                FROM etl_meta.data_connections c
                JOIN etl_meta.db_types dt ON dt.db_type_id = c.db_type_id
                WHERE dt.code = 'postgresql'
                ORDER BY c.connection_id
                LIMIT 1
            """)
        ).mappings().first()

    if not row:
        raise RuntimeError("В etl_meta не найден ни один PostgreSQL-коннектор (например, Sales_PG)")

    password = decrypt_secret(row["encrypted_password"])
    url = URL.create(
        drivername=row["sqlalchemy_driver"],
        username=row["username"],
        password=password,
        host=row["host"],
        port=int(row["port"]),
        database=row["database_name"],
    )
    return int(row["connection_id"]), row["name"], create_engine(url, pool_pre_ping=True)


def get_method_ids() -> dict[str, int]:
    status, data = api_call("GET", "/api/pipelines/methods")
    if status != 200 or not isinstance(data, list):
        raise RuntimeError(f"Не удалось получить методы загрузки: {status} {data}")
    return {m["code"]: int(m["method_id"]) for m in data}


def wait_for_run(pipeline_id: int, run_id: int, timeout_sec: int = 240) -> tuple[dict, float]:
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout_sec:
        status, runs = api_call("GET", f"/api/pipelines/{pipeline_id}/runs")
        if status == 200 and isinstance(runs, list):
            match = next((r for r in runs if r["run_id"] == run_id), None)
            if match and match["status"] in ("completed", "failed"):
                return match, time.perf_counter() - t0
        time.sleep(0.5)
    raise TimeoutError(f"Таймаут ожидания запуска run_id={run_id} (>{timeout_sec} с)")


def dwh_count(table_name: str) -> int:
    with SessionLocal() as db:
        val = db.execute(text(f'SELECT COUNT(*) FROM etl_raw."{table_name}"')).scalar()
        return int(val or 0)


def drop_dwh_table(table_name: str):
    with SessionLocal() as db:
        db.execute(text(f'DROP TABLE IF EXISTS etl_raw."{table_name}"'))
        db.commit()


def create_pg_bench_table(src_engine, table_name: str, row_count: int):
    with src_engine.begin() as conn:
        conn.execute(text(f'DROP TABLE IF EXISTS public."{table_name}"'))
        conn.execute(
            text(f"""
                CREATE TABLE public."{table_name}" (
                    event_id INTEGER PRIMARY KEY,
                    category VARCHAR(50) NOT NULL,
                    amount NUMERIC(12, 2) NOT NULL,
                    is_valid BOOLEAN NOT NULL,
                    created_at TIMESTAMP NOT NULL
                )
            """)
        )
        conn.execute(
            text(f"""
                INSERT INTO public."{table_name}" (event_id, category, amount, is_valid, created_at)
                SELECT
                    g,
                    'category_' || (g % 10),
                    ROUND((100 + (g % 5000) * 0.75)::numeric, 2),
                    (g % 2 = 0),
                    TIMESTAMP '2026-01-01 00:00:00' + (g || ' seconds')::interval
                FROM generate_series(1, :n) AS g
            """),
            {"n": row_count},
        )


def build_csv_bytes(row_count: int) -> bytes:
    lines = ["id;Категория;Сумма;Активен;Дата"]
    for i in range(1, row_count + 1):
        flag = "да" if i % 2 == 0 else "нет"
        lines.append(f"{i};Категория_{i % 10};{100 + (i % 5000) * 0.5:.2f};{flag};2026-12-01 10:00:00")
    return "\n".join(lines).encode("utf-8")


# ---------- БЛОК 1. БЕЗОПАСНОСТЬ ----------
def run_security_tests() -> list[dict]:
    print("\n=== 1. ТЕСТЫ БЕЗОПАСНОСТИ И ВАЛИДАЦИИ ===")
    results = []

    # 1.1 Шифрование паролей в БД
    with SessionLocal() as db:
        rows = db.execute(text("SELECT name, encrypted_password FROM etl_meta.data_connections")).mappings().all()
    all_fernet = bool(rows) and all(
        r["encrypted_password"].startswith("gAAAAA") and len(decrypt_secret(r["encrypted_password"])) > 0
        for r in rows
    )
    results.append({
        "name": "Шифрование паролей (Fernet/AES) в etl_meta",
        "expected": "Токен gAAAAA..., расшифровка ОК",
        "actual": f"Проверено коннекторов: {len(rows)}, все зашифрованы: {all_fernet}",
        "passed": all_fernet,
    })

    # 1.2 Запрет доступа к служебной схеме etl_meta
    code, body = api_call("GET", "/api/data/tables/etl_meta/data_connections")
    results.append({
        "name": "Блокировка чтения схемы etl_meta через Data Viewer",
        "expected": "HTTP 403",
        "actual": f"HTTP {code} ({body.get('detail', '')})",
        "passed": code == 403,
    })

    # 1.3 SQL-инъекция в имени таблицы
    inj_table = urllib.parse.quote("orders; DROP TABLE etl_meta.pipelines; --")
    code, body = api_call("GET", f"/api/data/tables/etl_raw/{inj_table}")
    results.append({
        "name": "SQL-инъекция в имени таблицы",
        "expected": "HTTP 404",
        "actual": f"HTTP {code}",
        "passed": code == 404,
    })

    # 1.4 Определяем реальную таблицу в etl_raw для тестов sort_by / filter_col / filter_val
    _, tables = api_call("GET", "/api/data/tables")
    sample_schema, sample_table = ("etl_raw", tables[0]["table_name"]) if tables else ("etl_raw", "postgresql_orders")

    # Инъекция в sort_by
    q = urllib.parse.urlencode({"sort_by": "1; DROP TABLE etl_meta.pipelines; --"})
    code, body = api_call("GET", f"/api/data/tables/{sample_schema}/{sample_table}?{q}")
    results.append({
        "name": "SQL-инъекция в параметре sort_by",
        "expected": "HTTP 400",
        "actual": f"HTTP {code}",
        "passed": code == 400,
    })

    # Инъекция в filter_col
    q = urllib.parse.urlencode({"filter_col": "id OR 1=1", "filter_op": "eq", "filter_val": "1"})
    code, body = api_call("GET", f"/api/data/tables/{sample_schema}/{sample_table}?{q}")
    results.append({
        "name": "SQL-инъекция в параметре filter_col",
        "expected": "HTTP 400",
        "actual": f"HTTP {code}",
        "passed": code == 400,
    })

    # Некорректный тип в числовой колонке
    _, meta = api_call("GET", f"/api/data/tables/{sample_schema}/{sample_table}?page_size=1")
    num_col = next(
        (c["name"] for c in meta.get("columns", []) if c["type"] in ("integer", "bigint", "numeric", "smallint")),
        None,
    )
    if num_col:
        q = urllib.parse.urlencode({"filter_col": num_col, "filter_op": "gt", "filter_val": "10 OR 1=1"})
        code, _ = api_call("GET", f"/api/data/tables/{sample_schema}/{sample_table}?{q}")
        results.append({
            "name": f"Типовая валидация фильтра ({num_col} > '10 OR 1=1')",
            "expected": "HTTP 400",
            "actual": f"HTTP {code}",
            "passed": code == 400,
        })

    for r in results:
        mark = "PASS" if r["passed"] else "FAIL"
        print(f"  [{mark}] {r['name']} -> {r['actual']}")
    return results


# ---------- БЛОК 2. ИДЕМПОТЕНТНОСТЬ UPSERT ----------
def run_idempotency_test(pg_conn_id: int, src_engine, methods: dict[str, int], created_pipelines: list[int], created_src_tables: list[str], created_dwh_tables: list[str]) -> dict:
    print("\n=== 2. ТЕСТ ИДЕМПОТЕНТНОСТИ (UPSERT) ===")
    src_table = "test_idempotency"
    dwh_table = "test_idempotency"

    drop_dwh_table(dwh_table)
    create_pg_bench_table(src_engine, src_table, 100)
    created_src_tables.append(src_table)
    created_dwh_tables.append(dwh_table)

    code, pipe = api_call(
        "POST",
        "/api/pipelines/",
        {
            "connection_id": pg_conn_id,
            "source_schema": "public",
            "source_name": src_table,
            "target_table": dwh_table,
            "method_id": methods["upsert"],
            "schedule_cron": None,
            "watermark_column": None,
            "batch_size": 1000,
        },
    )
    if code != 201:
        raise RuntimeError(f"Ошибка создания пайплайна идемпотентности: {code} {pipe}")
    pid = pipe["pipeline_id"]
    created_pipelines.append(pid)

    # Запуск 1: 100 строк
    _, run1 = api_call("POST", f"/api/pipelines/{pid}/run")
    res1, _ = wait_for_run(pid, run1["run_id"])
    cnt1 = dwh_count(dwh_table)

    # Обновляем 10 строк + добавляем 20 новых (итого 120)
    with src_engine.begin() as conn:
        conn.execute(text(f'UPDATE public."{src_table}" SET amount = 9999.99 WHERE event_id <= 10'))
        conn.execute(
            text(f"""
                INSERT INTO public."{src_table}" (event_id, category, amount, is_valid, created_at)
                SELECT g, 'new_cat', 555.55, TRUE, NOW()
                FROM generate_series(101, 120) AS g
            """)
        )

    # Запуск 2: должно стать ровно 120 строк и 10 обновлённых
    _, run2 = api_call("POST", f"/api/pipelines/{pid}/run")
    res2, _ = wait_for_run(pid, run2["run_id"])
    cnt2 = dwh_count(dwh_table)

    with SessionLocal() as db:
        updated_cnt = int(
            db.execute(text(f'SELECT COUNT(*) FROM etl_raw."{dwh_table}" WHERE amount = 9999.99')).scalar() or 0
        )

    passed = (
        res1["status"] == "completed"
        and res2["status"] == "completed"
        and cnt1 == 100
        and cnt2 == 120
        and updated_cnt == 10
    )
    mark = "PASS" if passed else "FAIL"
    print(f"  [{mark}] Запуск 1: {cnt1} строк | Запуск 2 (+20 новых, 10 обновлено): {cnt2} строк, обновлено={updated_cnt}")
    return {
        "name": "Идемпотентность Upsert (100 -> обновление 10 + вставка 20)",
        "expected": "120 строк без дублей, 10 обновлённых",
        "actual": f"Запуск 1: {cnt1}, Запуск 2: {cnt2}, обновлено: {updated_cnt}",
        "passed": passed,
    }


# ---------- БЛОК 3. НАГРУЗОЧНОЕ ТЕСТИРОВАНИЕ ----------
def run_load_benchmarks(pg_conn_id: int, src_engine, methods: dict[str, int], created_pipelines: list[int], created_src_tables: list[str], created_dwh_tables: list[str]) -> list[dict]:
    print("\n=== 3. НАГРУЗОЧНОЕ ТЕСТИРОВАНИЕ (10 000 И 100 000 СТРОК) ===")
    bench_rows = []

    db_cases = [
        ("PostgreSQL -> DWH (full_reload)", "bench_10k_full", "bench_pg_10k_full", 10_000, "full_reload"),
        ("PostgreSQL -> DWH (upsert)", "bench_10k_upsert", "bench_pg_10k_upsert", 10_000, "upsert"),
        ("PostgreSQL -> DWH (full_reload)", "bench_100k_full", "bench_pg_100k_full", 100_000, "full_reload"),
    ]

    generated: set[str] = set()
    for label, src_table, dwh_table, n_rows, method_code in db_cases:
        if src_table not in generated:
            print(f"  Генерация {n_rows:,} строк в источнике public.{src_table}...")
            create_pg_bench_table(src_engine, src_table, n_rows)
            generated.add(src_table)
            created_src_tables.append(src_table)

        drop_dwh_table(dwh_table)
        created_dwh_tables.append(dwh_table)

        code, pipe = api_call(
            "POST",
            "/api/pipelines/",
            {
                "connection_id": pg_conn_id,
                "source_schema": "public",
                "source_name": src_table,
                "target_table": dwh_table,
                "method_id": methods[method_code],
                "schedule_cron": None,
                "watermark_column": None,
                "batch_size": 10000,
            },
        )
        if code != 201:
            raise RuntimeError(f"Не удалось создать бенчмарк-пайплайн {dwh_table}: {code} {pipe}")
        pid = pipe["pipeline_id"]
        created_pipelines.append(pid)

        t_start = time.perf_counter()
        _, run = api_call("POST", f"/api/pipelines/{pid}/run")
        run_res, _ = wait_for_run(pid, run["run_id"], timeout_sec=240)
        elapsed = time.perf_counter() - t_start

        actual_cnt = dwh_count(dwh_table)
        rps = round(actual_cnt / elapsed) if elapsed > 0 else 0
        ok = run_res["status"] == "completed" and actual_cnt == n_rows

        bench_rows.append({
            "scenario": label,
            "engine": "Kestra",
            "rows": n_rows,
            "loaded": actual_cnt,
            "seconds": round(elapsed, 2),
            "rps": rps,
            "status": "PASS" if ok else "FAIL",
        })
        print(f"  [{'PASS' if ok else 'FAIL'}] {label} ({n_rows:,} строк): {elapsed:.2f} с ({rps:,} строк/с)")

    # CSV-нагрузка (10k и 100k строк)
    for n_rows in (10_000, 100_000):
        dwh_table = f"csv_bench_{n_rows // 1000}k"
        drop_dwh_table(dwh_table)
        created_dwh_tables.append(dwh_table)

        csv_bytes = build_csv_bytes(n_rows)
        t_start = time.perf_counter()
        code, res = api_upload_csv(
            "/api/csv/upload",
            {
                "target_table": dwh_table,
                "load_mode": "replace",
                "delimiter": ";",
                "encoding": "utf-8-sig",
            },
            f"{dwh_table}.csv",
            csv_bytes,
        )
        elapsed = time.perf_counter() - t_start

        if code == 201:
            created_pipelines.append(int(res["pipeline_id"]))
            actual_cnt = dwh_count(dwh_table)
            rps = round(actual_cnt / elapsed) if elapsed > 0 else 0
            ok = actual_cnt == n_rows
        else:
            actual_cnt, rps, ok = 0, 0, False

        bench_rows.append({
            "scenario": "CSV -> DWH (replace)",
            "engine": "python_csv",
            "rows": n_rows,
            "loaded": actual_cnt,
            "seconds": round(elapsed, 2),
            "rps": rps,
            "status": "PASS" if ok else "FAIL",
        })
        print(f"  [{'PASS' if ok else 'FAIL'}] CSV -> DWH ({n_rows:,} строк): {elapsed:.2f} с ({rps:,} строк/с)")

    return bench_rows


# ---------- БЛОК 4. ОТКАЗОУСТОЙЧИВОСТЬ ----------
def run_fault_tolerance_tests(pg_conn_id: int, src_engine, methods: dict[str, int], created_pipelines: list[int], created_dwh_tables: list[str]) -> list[dict]:
    print("\n=== 4. ТЕСТЫ ОТКАЗОУСТОЙЧИВОСТИ ===")
    results = []

    # 4.1 Недоступный порт при проверке коннектора
    _, db_types = api_call("GET", "/api/connections/db-types")
    pg_type_id = next(t["db_type_id"] for t in db_types if t["code"] == "postgresql")
    code, body = api_call(
        "POST",
        "/api/connections/test",
        {
            "db_type_id": pg_type_id,
            "name": "Dead_Host_Test",
            "host": "127.0.0.1",
            "port": 59999,
            "database_name": "no_such_db",
            "username": "nobody",
            "password": "wrong",
        },
    )
    passed_conn = code == 400 and bool(body.get("detail"))
    results.append({
        "name": "Обработка недоступного источника (/api/connections/test)",
        "expected": "HTTP 400 + описание ошибки, сервер стабилен",
        "actual": f"HTTP {code}",
        "passed": passed_conn,
    })

    # 4.2 Исчезновение таблицы-источника перед запуском пайплайна
    src_table = "test_fault_missing"
    dwh_table = "test_fault_missing"
    drop_dwh_table(dwh_table)
    create_pg_bench_table(src_engine, src_table, 10)
    created_dwh_tables.append(dwh_table)

    code, pipe = api_call(
        "POST",
        "/api/pipelines/",
        {
            "connection_id": pg_conn_id,
            "source_schema": "public",
            "source_name": src_table,
            "target_table": dwh_table,
            "method_id": methods["full_reload"],
            "schedule_cron": None,
            "watermark_column": None,
            "batch_size": 1000,
        },
    )
    if code != 201:
        raise RuntimeError(f"Ошибка создания пайплайна для теста отказоустойчивости: {code} {pipe}")
    pid = pipe["pipeline_id"]
    created_pipelines.append(pid)

    # Удаляем таблицу в источнике, имитируя сбой схемы/источника
    with src_engine.begin() as conn:
        conn.execute(text(f'DROP TABLE IF EXISTS public."{src_table}"'))

    _, run = api_call("POST", f"/api/pipelines/{pid}/run")
    res, _ = wait_for_run(pid, run["run_id"], timeout_sec=60)
    passed_fail = res["status"] == "failed" and bool(res.get("error_message"))
    results.append({
        "name": "Фиксация сбоя при потере таблицы-источника в Kestra",
        "expected": "status='failed' и запись error_message в etl_runs",
        "actual": f"status={res['status']}, error={res.get('error_message')}",
        "passed": passed_fail,
    })

    for r in results:
        mark = "PASS" if r["passed"] else "FAIL"
        print(f"  [{mark}] {r['name']} -> {r['actual']}")
    return results


# ---------- СОХРАНЕНИЕ ОТЧЁТА ----------
def write_markdown_report(sec_results: list[dict], idem_result: dict, bench_rows: list[dict], fault_results: list[dict]):
    out_path = BASE_DIR.parent / "test_results.md"
    lines = [
        f"# Результаты тестирования ETL-платформы ({datetime.now().strftime('%d.%m.%Y %H:%M')})",
        "",
        "## 1. Функциональные тесты, безопасность и отказоустойчивость",
        "",
        "| Проверка | Ожидаемый результат | Фактический результат | Статус |",
        "| :--- | :--- | :--- | :---: |",
    ]
    for r in [*sec_results, idem_result, *fault_results]:
        st = "PASS" if r["passed"] else "FAIL"
        lines.append(f"| {r['name']} | {r['expected']} | {r['actual']} | **{st}** |")

    lines += [
        "",
        "## 2. Нагрузочное тестирование (производительность)",
        "",
        "| Сценарий | Движок | Объём (строк) | Загружено | Время (с) | Скорость (строк/с) | Статус |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | :---: |",
    ]
    for b in bench_rows:
        lines.append(
            f"| {b['scenario']} | `{b['engine']}` | {b['rows']:,} | {b['loaded']:,} | {b['seconds']:.2f} | {b['rps']:,} | **{b['status']}** |"
        )

    out_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"\nОтчёт сохранён в: {out_path}")


def main():
    parser = argparse.ArgumentParser(description="Автоматическое тестирование ETL-платформы")
    parser.add_argument("--keep", action="store_true", help="Не удалять тестовые таблицы и пайплайны после завершения")
    args = parser.parse_args()

    code, health = api_call("GET", "/health")
    if code != 200:
        print(f"FastAPI недоступен ({API_BASE}/health -> {code} {health}). Запустите uvicorn.")
        sys.exit(1)

    pg_conn_id, pg_name, src_engine = get_pg_source_connection()
    methods = get_method_ids()
    print(f"API доступен. Используется источник PostgreSQL: {pg_name} (id={pg_conn_id})")

    created_pipelines: list[int] = []
    created_src_tables: list[str] = []
    created_dwh_tables: list[str] = []

    try:
        sec_results = run_security_tests()
        idem_result = run_idempotency_test(pg_conn_id, src_engine, methods, created_pipelines, created_src_tables, created_dwh_tables)
        bench_rows = run_load_benchmarks(pg_conn_id, src_engine, methods, created_pipelines, created_src_tables, created_dwh_tables)
        fault_results = run_fault_tolerance_tests(pg_conn_id, src_engine, methods, created_pipelines, created_dwh_tables)

        write_markdown_report(sec_results, idem_result, bench_rows, fault_results)

        all_ok = (
            all(r["passed"] for r in [*sec_results, idem_result, *fault_results])
            and all(b["status"] == "PASS" for b in bench_rows)
        )
        print(f"\nИТОГ: {'ВСЕ ТЕСТЫ ПРОЙДЕНЫ' if all_ok else 'ЕСТЬ ОШИБКИ (СМ. ВЫВОД ВЫШЕ)'}")
    finally:
        if not args.keep:
            print("\nОчистка временных тестовых пайплайнов и таблиц...")
            for pid in created_pipelines:
                api_call("DELETE", f"/api/pipelines/{pid}")
            for tbl in created_dwh_tables:
                drop_dwh_table(tbl)
            with src_engine.begin() as conn:
                for tbl in created_src_tables:
                    conn.execute(text(f'DROP TABLE IF EXISTS public."{tbl}"'))
            print("Очистка завершена — дашборд возвращён в чистое состояние.")
        else:
            print("\nФлаг --keep активен: тестовые таблицы (включая 100 000 строк) оставлены для просмотра в UI.")


if __name__ == "__main__":
    main()