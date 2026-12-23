from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "metricspulse-engine"
    app_env: str = "development"
    log_level: str = "INFO"
    api_v1_prefix: str = "/api/v1"

    host: str = "0.0.0.0"
    port: int = 8000

    mysql_host: str = "127.0.0.1"
    mysql_port: int = 3306
    mysql_user: str = "metricspulse"
    mysql_password: str = "metricspulse_dev"
    mysql_database: str = "metricspulse"
    database_url: str | None = None

    db_pool_size: int = Field(default=15, ge=1)
    db_max_overflow: int = Field(default=25, ge=0)
    db_pool_recycle: int = Field(default=1800, ge=60)
    db_echo: bool = False

    max_batch_size: int = Field(default=5000, ge=1, le=50000)
    db_insert_chunk_size: int = Field(default=1000, ge=1, le=10000)
    compute_offload_threshold: int = Field(default=5000, ge=1)

    @property
    def async_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        url = URL.create(
            drivername="mysql+aiomysql",
            username=self.mysql_user,
            password=self.mysql_password,
            host=self.mysql_host,
            port=self.mysql_port,
            database=self.mysql_database,
            query={"charset": "utf8mb4"},
        )
        return url.render_as_string(hide_password=False)


@lru_cache
def get_settings() -> Settings:
    return Settings()
