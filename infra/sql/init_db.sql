-- =====================================================================
-- 1. Создание логических схем (разделение контуров ELT)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS etl_meta; -- Метаданные платформы, логи, RBAC
CREATE SCHEMA IF NOT EXISTS etl_raw;  -- Сырой слой (Staging)
CREATE SCHEMA IF NOT EXISTS etl_mart; -- Аналитические витрины (Data Marts)

-- =====================================================================
-- 2. Блок безопасности и аудита (RBAC)
-- =====================================================================
CREATE TABLE etl_meta.roles (
    role_id     SERIAL PRIMARY KEY,
    role_name   VARCHAR(50) NOT NULL UNIQUE, -- 'admin', 'engineer', 'analyst'
    description TEXT
);

CREATE TABLE etl_meta.users (
    user_id       SERIAL PRIMARY KEY,
    username      VARCHAR(100) NOT NULL UNIQUE,
    email         VARCHAR(255) NOT NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    role_id       INT NOT NULL REFERENCES etl_meta.roles(role_id) ON DELETE RESTRICT,
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE etl_meta.audit_logs (
    audit_id    BIGSERIAL PRIMARY KEY,
    user_id     INT REFERENCES etl_meta.users(user_id) ON DELETE SET NULL,
    action      VARCHAR(100) NOT NULL,       -- например: 'CREATE_CONNECTION', 'TRIGGER_PIPELINE'
    entity_type VARCHAR(50) NOT NULL,        -- 'connection', 'pipeline', 'user'
    entity_id   INT,
    details     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- =====================================================================
-- 3. Блок разнородных источников и подключений
-- =====================================================================
CREATE TABLE etl_meta.db_types (
    db_type_id        SERIAL PRIMARY KEY,
    code              VARCHAR(30) NOT NULL UNIQUE, -- 'postgresql', 'mysql', 'mssql', 'csv'
    display_name      VARCHAR(100) NOT NULL,
    jdbc_url_template VARCHAR(255),                -- 'jdbc:postgresql://{host}:{port}/{db}'
    sqlalchemy_driver VARCHAR(100),                -- 'postgresql+psycopg', 'mysql+pymysql'
    jdbc_driver_class VARCHAR(255),                -- 'org.postgresql.Driver'
    default_port      INT,
    is_enabled        BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE etl_meta.data_connections (
    connection_id      SERIAL PRIMARY KEY,
    name               VARCHAR(150) NOT NULL UNIQUE,
    description        TEXT,
    db_type_id         INT NOT NULL REFERENCES etl_meta.db_types(db_type_id) ON DELETE RESTRICT,
    host               VARCHAR(255),
    port               INT,
    database_name      VARCHAR(255),
    username           VARCHAR(255),
    encrypted_password TEXT,                        -- Хранится строго в зашифрованном виде (Fernet/AES)
    extra_params       JSONB NOT NULL DEFAULT '{}'::jsonb, -- SSL-режим, путь к папке файлов и т.д.
    is_active          BOOLEAN NOT NULL DEFAULT TRUE,
    created_by         INT REFERENCES etl_meta.users(user_id) ON DELETE SET NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- =====================================================================
-- 4. Каталог данных и маппинг типов
-- =====================================================================
CREATE TABLE etl_meta.source_objects (
    object_id     SERIAL PRIMARY KEY,
    connection_id INT NOT NULL REFERENCES etl_meta.data_connections(connection_id) ON DELETE CASCADE,
    source_schema VARCHAR(255),                    -- NULL для файловых источников
    source_name   VARCHAR(255) NOT NULL,           -- Имя таблицы или файла
    target_schema VARCHAR(100) NOT NULL DEFAULT 'etl_raw',
    target_table  VARCHAR(255) NOT NULL UNIQUE,    -- Имя целевой таблицы в DWH
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (connection_id, source_schema, source_name)
);

CREATE TABLE etl_meta.source_columns (
    column_id        SERIAL PRIMARY KEY,
    object_id        INT NOT NULL REFERENCES etl_meta.source_objects(object_id) ON DELETE CASCADE,
    column_name      VARCHAR(255) NOT NULL,
    source_data_type VARCHAR(100) NOT NULL,        -- Тип в источнике (напр., datetime2, tinyint)
    target_data_type VARCHAR(100) NOT NULL,        -- Тип в PostgreSQL (напр., timestamp, boolean)
    is_nullable      BOOLEAN NOT NULL DEFAULT TRUE,
    is_primary_key   BOOLEAN NOT NULL DEFAULT FALSE,
    is_selected      BOOLEAN NOT NULL DEFAULT TRUE, -- Можно исключить лишние колонки из выгрузки
    UNIQUE (object_id, column_name)
);

-- =====================================================================
-- 5. Конфигурация ETL-конвейеров и журнал запусков
-- =====================================================================
CREATE TABLE etl_meta.loading_methods (
    method_id   SERIAL PRIMARY KEY,
    code        VARCHAR(50) NOT NULL UNIQUE,       -- 'full_reload', 'incremental', 'upsert'
    name        VARCHAR(100) NOT NULL,
    description TEXT
);

CREATE TABLE etl_meta.pipelines (
    pipeline_id          SERIAL PRIMARY KEY,
    object_id            INT NOT NULL UNIQUE REFERENCES etl_meta.source_objects(object_id) ON DELETE CASCADE,
    method_id            INT NOT NULL REFERENCES etl_meta.loading_methods(method_id) ON DELETE RESTRICT,
    schedule_cron        VARCHAR(100),             -- NULL = только ручной запуск
    watermark_column     VARCHAR(255),             -- Колонка для инкрементальной загрузки (updated_at / id)
    last_watermark_value VARCHAR(255),             -- Последнее загруженное значение
    batch_size           INT NOT NULL DEFAULT 10000 CHECK (batch_size > 0),
    engine_type          VARCHAR(50) NOT NULL DEFAULT 'kestra', -- 'kestra' или 'custom_python'
    engine_flow_id       VARCHAR(255),             -- Внешний ID пайплайна в оркестраторе
    engine_metadata      JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_active            BOOLEAN NOT NULL DEFAULT FALSE,
    last_status          VARCHAR(30) NOT NULL DEFAULT 'idle',   -- 'idle', 'running', 'completed', 'failed'
    created_by           INT REFERENCES etl_meta.users(user_id) ON DELETE SET NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE etl_meta.etl_runs (
    run_id              BIGSERIAL PRIMARY KEY,
    pipeline_id         INT NOT NULL REFERENCES etl_meta.pipelines(pipeline_id) ON DELETE CASCADE,
    engine_execution_id VARCHAR(255),              -- ID запуска в Kestra для сверки
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ,
    status              VARCHAR(30) NOT NULL,      -- 'running', 'completed', 'failed'
    rows_extracted      BIGINT DEFAULT 0,
    rows_loaded         BIGINT DEFAULT 0,
    error_message       TEXT,
    triggered_by        VARCHAR(100) DEFAULT 'schedule' -- 'schedule' или username
);

-- Индексы для быстрого отображения логов и дашборда
CREATE INDEX idx_etl_runs_pipeline_started ON etl_meta.etl_runs (pipeline_id, started_at DESC);
CREATE INDEX idx_audit_logs_created_at ON etl_meta.audit_logs (created_at DESC);

-- =====================================================================
-- 6. Начальное заполнение справочников (Seed Data)
-- =====================================================================
INSERT INTO etl_meta.roles (role_name, description) VALUES
    ('admin', 'Полный доступ: управление пользователями, коннекторами и пайплайнами'),
    ('engineer', 'Настройка подключений, пайплайнов и запуск задач ETL'),
    ('analyst', 'Просмотр загруженных данных в DWH и журналов выполнения');

INSERT INTO etl_meta.db_types (code, display_name, jdbc_url_template, sqlalchemy_driver, jdbc_driver_class, default_port, is_enabled) VALUES
    ('postgresql', 'PostgreSQL', 'jdbc:postgresql://{host}:{port}/{db}', 'postgresql+psycopg', 'org.postgresql.Driver', 5432, TRUE),
    ('mysql', 'MySQL / MariaDB', 'jdbc:mysql://{host}:{port}/{db}', 'mysql+pymysql', 'com.mysql.cj.jdbc.Driver', 3306, TRUE),
    ('mssql', 'Microsoft SQL Server', 'jdbc:sqlserver://{host}:{port};databaseName={db}', 'mssql+pyodbc', 'com.microsoft.sqlserver.jdbc.SQLServerDriver', 1433, TRUE),
    ('csv', 'Файловый источник (CSV)', NULL, NULL, NULL, NULL, TRUE);

INSERT INTO etl_meta.loading_methods (code, name, description) VALUES
    ('full_reload', 'Полная перезагрузка', 'Очистка целевой таблицы (TRUNCATE) и полная загрузка всех строк'),
    ('incremental', 'Инкрементальная загрузка', 'Догрузка только новых строк, где watermark_column > last_watermark_value'),
    ('upsert', 'Обновление и вставка (Upsert)', 'Вставка новых строк и обновление существующих по первичному ключу (ON CONFLICT DO UPDATE)');