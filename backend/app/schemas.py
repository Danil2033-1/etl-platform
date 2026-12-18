from datetime import datetime
from pydantic import BaseModel, Field


class DbTypeOut(BaseModel):
    db_type_id: int
    code: str
    display_name: str
    default_port: int | None


class ConnectionTestRequest(BaseModel):
    db_type_id: int
    host: str = Field(..., min_length=1)
    port: int = Field(..., ge=1, le=65535)
    database_name: str = Field(..., min_length=1)
    username: str = Field(..., min_length=1)
    password: str


class ConnectionCreate(ConnectionTestRequest):
    name: str = Field(..., min_length=2, max_length=150)
    description: str | None = None


class ConnectionOut(BaseModel):
    connection_id: int
    name: str
    description: str | None
    db_type_id: int
    db_type_code: str
    db_type_name: str
    host: str | None
    port: int | None
    database_name: str | None
    username: str | None
    is_active: bool
    created_at: datetime


class TableInfo(BaseModel):
    schema_name: str
    table_name: str


class ColumnInfo(BaseModel):
    column_name: str
    source_data_type: str
    target_data_type: str
    is_nullable: bool
    is_primary_key: bool

class LoadingMethodOut(BaseModel):
    method_id: int
    code: str
    name: str
    description: str | None


class PipelineCreate(BaseModel):
    connection_id: int
    source_schema: str | None = None
    source_name: str = Field(..., min_length=1, max_length=255)
    target_table: str = Field(..., min_length=1, max_length=255)
    method_id: int = Field(default=3, description="1=full_reload, 2=incremental, 3=upsert")
    schedule_cron: str | None = Field(default=None, description="Например: '0 * * * *' или null")
    watermark_column: str | None = Field(default=None, description="Обязательно для incremental")
    batch_size: int = Field(default=10000, ge=100, le=100000)


class PipelineOut(BaseModel):
    pipeline_id: int
    connection_name: str
    db_type_code: str
    source_schema: str | None
    source_name: str
    target_schema: str
    target_table: str
    method_code: str
    method_name: str
    schedule_cron: str | None
    watermark_column: str | None
    last_watermark_value: str | None
    batch_size: int
    engine_flow_id: str | None
    is_active: bool
    last_status: str
    created_at: datetime


class RunOut(BaseModel):
    run_id: int
    pipeline_id: int
    engine_execution_id: str | None
    started_at: datetime
    finished_at: datetime | None
    status: str
    rows_loaded: int | None
    error_message: str | None
    triggered_by: str | None