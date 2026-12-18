from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass
class PipelineSpec:
    pipeline_id: int
    flow_id: str
    namespace: str
    db_code: str                  # 'postgresql', 'mysql', 'mssql'
    jdbc_url: str
    username: str
    password: str
    source_schema: str | None
    source_table: str
    target_schema: str
    target_table: str
    method_code: str              # 'full_reload', 'incremental', 'upsert'
    columns: list[dict]           # [{'column_name', 'target_data_type', 'is_primary_key'}, ...]
    schedule_cron: str | None = None
    watermark_column: str | None = None
    last_watermark_value: str | None = None
    batch_size: int = 10000
    is_active: bool = True


class BaseEtlEngine(ABC):
    @abstractmethod
    def deploy_pipeline(self, spec: PipelineSpec) -> dict:
        """Создаёт или обновляет пайплайн в оркестраторе."""

    @abstractmethod
    def trigger_run(self, namespace: str, flow_id: str) -> str:
        """Запускает выполнение и возвращает внешний execution_id."""

    @abstractmethod
    def get_execution_status(self, execution_id: str) -> dict:
        """Возвращает статус выполнения: {'status': 'running'|'completed'|'failed', 'error': str|None}."""

    @abstractmethod
    def delete_pipeline(self, namespace: str, flow_id: str) -> None:
        """Удаляет пайплайн из оркестратора."""