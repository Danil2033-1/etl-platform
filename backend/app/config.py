from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    DATABASE_URL: str
    SECRET_KEY: str
    KESTRA_URL: str = "http://127.0.0.1:8080"
    KESTRA_USER: str = "admin@etl.local"
    KESTRA_PASSWORD: str = "Admin1234!"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()