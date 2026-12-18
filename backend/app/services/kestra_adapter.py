import re
import httpx
import yaml

from app.config import settings
from app.services.etl_engine import BaseEtlEngine, PipelineSpec

IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str) -> str:
    if not name or not IDENTIFIER_RE.match(name):
        raise ValueError(f"Недопустимое имя SQL-идентификатора: {name!r}")
    return name


def _resolve_host_for_docker(host: str) -> str:
    if host.strip().lower() in ("127.0.0.1", "localhost"):
        return "host.docker.internal"
    return host


def build_jdbc_url_for_kestra(jdbc_template: str, host: str, port: int, db_name: str) -> str:
    resolved_host = _resolve_host_for_docker(host)
    return jdbc_template.format(host=resolved_host, port=port, db=db_name)


class KestraEngineAdapter(BaseEtlEngine):
    def __init__(self) -> None:
        self.base_url = settings.KESTRA_URL.rstrip("/")
        self.auth = (settings.KESTRA_USER, settings.KESTRA_PASSWORD)

    def build_yaml(self, spec: PipelineSpec) -> str:
        target_schema = validate_identifier(spec.target_schema)
        target_table = validate_identifier(spec.target_table)
        source_table = validate_identifier(spec.source_table)
        source_schema = validate_identifier(spec.source_schema) if spec.source_schema else None

        if not spec.columns:
            raise ValueError("Список колонок для загрузки пуст")

        col_names = [validate_identifier(c["column_name"]) for c in spec.columns]
        pk_cols = [validate_identifier(c["column_name"]) for c in spec.columns if c.get("is_primary_key")]

        # 1. DDL создания целевой таблицы в DWH
        col_defs = []
        for col in spec.columns:
            c_name = validate_identifier(col["column_name"])
            c_type = col["target_data_type"]
            col_defs.append(f"    {c_name} {c_type}")
        if pk_cols:
            col_defs.append(f"    PRIMARY KEY ({', '.join(pk_cols)})")

        create_table_sql = (
            f"CREATE TABLE IF NOT EXISTS {target_schema}.{target_table} (\n"
            + ",\n".join(col_defs)
            + "\n);"
        )

        # 2. SELECT из источника (с учётом синтаксиса СУБД и инкрементальности)
        if spec.db_code == "mysql":
            quoted_cols = ", ".join(f"`{c}`" for c in col_names)
            full_source = f"`{source_schema}`.`{source_table}`" if source_schema else f"`{source_table}`"
            query_task_type = "io.kestra.plugin.jdbc.mysql.Query"
        elif spec.db_code == "mssql":
            quoted_cols = ", ".join(f"[{c}]" for c in col_names)
            full_source = f"[{source_schema}].[{source_table}]" if source_schema else f"[{source_table}]"
            query_task_type = "io.kestra.plugin.jdbc.sqlserver.Query"
        else:
            quoted_cols = ", ".join(f'"{c}"' for c in col_names)
            full_source = f'"{source_schema}"."{source_table}"' if source_schema else f'"{source_table}"'
            query_task_type = "io.kestra.plugin.jdbc.postgresql.Query"

        select_sql = f"SELECT {quoted_cols} FROM {full_source}"
        if spec.method_code == "incremental" and spec.watermark_column and spec.last_watermark_value:
            wm_col = validate_identifier(spec.watermark_column)
            safe_wm_val = str(spec.last_watermark_value).replace("'", "''")
            if spec.db_code == "mysql":
                select_sql += f" WHERE `{wm_col}` > '{safe_wm_val}'"
            elif spec.db_code == "mssql":
                select_sql += f" WHERE [{wm_col}] > '{safe_wm_val}'"
            else:
                select_sql += f' WHERE "{wm_col}" > \'{safe_wm_val}\''
        select_sql += ";"

        # 3. SQL загрузки в DWH (INSERT или UPSERT)
        placeholders = ", ".join(["?"] * len(col_names))
        cols_joined = ", ".join(col_names)
        insert_sql = f"INSERT INTO {target_schema}.{target_table} ({cols_joined})\nVALUES ({placeholders})"

        if spec.method_code == "upsert" and pk_cols:
            non_pk_cols = [c for c in col_names if c not in pk_cols]
            if non_pk_cols:
                updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in non_pk_cols)
                insert_sql += f"\nON CONFLICT ({', '.join(pk_cols)}) DO UPDATE SET\n    {updates};"
            else:
                insert_sql += f"\nON CONFLICT ({', '.join(pk_cols)}) DO NOTHING;"
        else:
            insert_sql += ";"

        # 4. Собираем задачи Kestra
        tasks: list[dict] = [
            {
                "id": "ensure_target_table",
                "type": "io.kestra.plugin.jdbc.postgresql.Query",
                "url": "jdbc:postgresql://dwh-postgres:5432/dwh",
                "username": "dwh_admin",
                "password": "dwh_password",
                "sql": create_table_sql,
            }
        ]

        if spec.method_code == "full_reload":
            tasks.append(
                {
                    "id": "truncate_target_table",
                    "type": "io.kestra.plugin.jdbc.postgresql.Query",
                    "url": "jdbc:postgresql://dwh-postgres:5432/dwh",
                    "username": "dwh_admin",
                    "password": "dwh_password",
                    "sql": f"TRUNCATE TABLE {target_schema}.{target_table};",
                }
            )

        tasks.extend(
            [
                {
                    "id": "extract_data",
                    "type": query_task_type,
                    "url": spec.jdbc_url,
                    "username": spec.username,
                    "password": spec.password,
                    "sql": select_sql,
                    "fetchType": "STORE",
                },
                {
                    "id": "load_data",
                    "type": "io.kestra.plugin.jdbc.postgresql.Batch",
                    "url": "jdbc:postgresql://dwh-postgres:5432/dwh",
                    "username": "dwh_admin",
                    "password": "dwh_password",
                    "from": "{{ outputs.extract_data.uri }}",
                    "chunk": spec.batch_size,
                    "sql": insert_sql,
                },
            ]
        )

        flow_doc: dict = {
            "id": spec.flow_id,
            "namespace": spec.namespace,
            "disabled": not spec.is_active,
            "tasks": tasks,
        }

        if spec.schedule_cron:
            flow_doc["triggers"] = [
                {
                    "id": "cron_schedule",
                    "type": "io.kestra.plugin.core.trigger.Schedule",
                    "cron": spec.schedule_cron,
                }
            ]

        return yaml.safe_dump(flow_doc, sort_keys=False, allow_unicode=True)

    def deploy_pipeline(self, spec: PipelineSpec) -> dict:
        yaml_body = self.build_yaml(spec)
        headers = {"Content-Type": "application/x-yaml"}

        with httpx.Client(auth=self.auth, timeout=15.0) as client:
            resp = client.post(f"{self.base_url}/api/v1/flows", content=yaml_body.encode("utf-8"), headers=headers)
            if resp.status_code in (409, 422):
                resp = client.put(
                    f"{self.base_url}/api/v1/flows/{spec.namespace}/{spec.flow_id}",
                    content=yaml_body.encode("utf-8"),
                    headers=headers,
                )
            if resp.status_code not in (200, 201):
                raise RuntimeError(f"Kestra API ({resp.status_code}): {resp.text}")

        return {"namespace": spec.namespace, "flow_id": spec.flow_id, "yaml": yaml_body}

    def trigger_run(self, namespace: str, flow_id: str) -> str:
        with httpx.Client(auth=self.auth, timeout=15.0) as client:
            resp = client.post(f"{self.base_url}/api/v1/executions/{namespace}/{flow_id}")
            if resp.status_code not in (200, 201):
                raise RuntimeError(f"Не удалось запустить пайплайн в Kestra ({resp.status_code}): {resp.text}")
            return resp.json()["id"]

    def get_execution_status(self, execution_id: str) -> dict:
        with httpx.Client(auth=self.auth, timeout=10.0) as client:
            resp = client.get(f"{self.base_url}/api/v1/executions/{execution_id}")
            if resp.status_code != 200:
                return {"status": "running", "error": None}
            data = resp.json()
            state = data.get("state", {}).get("current", "RUNNING")

            if state == "SUCCESS":
                return {"status": "completed", "error": None}
            if state in ("FAILED", "KILLED", "CANCELLED"):
                err_parts = []
                for tr in data.get("taskRunList", []):
                    if tr.get("state", {}).get("current") == "FAILED":
                        err_parts.append(f"Task '{tr.get('taskId')}' failed")
                return {
                    "status": "failed",
                    "error": "; ".join(err_parts) or f"Execution ended with state {state}",
                }
            return {"status": "running", "error": None}

    def delete_pipeline(self, namespace: str, flow_id: str) -> None:
        with httpx.Client(auth=self.auth, timeout=10.0) as client:
            client.delete(f"{self.base_url}/api/v1/flows/{namespace}/{flow_id}")