import os
import ssl
from pathlib import Path
from typing import TypeVar

from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)


T = TypeVar("T", bound="BaseServiceConfig")

_ROOT = Path(__file__).parent.parent.parent

_ENV = os.getenv("ENV") or "dev"


class BaseServiceConfig(BaseSettings):

    __instances__: dict[str, "BaseServiceConfig"] = {}

    model_config = SettingsConfigDict(
        env_file=[
            str(_ROOT / ".env"),
            str(_ROOT / f".env.{_ENV}"),
        ],
        extra="ignore",
        case_sensitive=False,
    )

    @classmethod
    def execute(cls: type[T], **kwargs) -> T:
        if kwargs:
            return cls(**kwargs)  # if need connect to external services
        instance = cls.__instances__.get(cls.__name__)
        if not instance:
            instance = cls()
            cls.__instances__[cls.__name__] = instance
        return instance  # type: ignore

    @property
    def connection_settings(self) -> dict:
        return {}


class KafkaConfig(BaseServiceConfig):
    model_config = SettingsConfigDict(
        env_prefix="KAFKA_",
    )

    bootstrap_servers: str = "localhost:9092"
    security_protocol: str = "PLAINTEXT"
    with_sasl: bool = True
    sasl_mechanism: str = "PLAIN"
    sasl_plain_username: str = "admin"
    sasl_plain_password: str = "admin"
    timeout: int = 100
    read_timeout: int = 1000

    @property
    def connection_settings(self) -> dict:
        settings: dict = {"bootstrap_servers": self.bootstrap_servers}
        if self.with_sasl:
            ssl_context = ssl.create_default_context()
            ssl_context.check_hostname = False
            settings.update(
                {
                    "security_protocol": self.security_protocol,
                    "sasl_mechanism": self.sasl_mechanism,
                    "sasl_plain_username": self.sasl_plain_username,
                    "sasl_plain_password": self.sasl_plain_username,
                    "ssl_context": ssl_context,
                }
            )
        return settings


class ClickHouseConfig(BaseServiceConfig):
    model_config = SettingsConfigDict(
        env_prefix="CH_",
    )
    host: str = "localhost"
    port: int = 8123
    username: str = "admin"
    password: str = "password"
    database: str = "clickhouse"

    @property
    def connection_settings(self) -> dict:
        return {
            "host": self.host,
            "port": self.port,
            "username": self.username,
            "password": self.password,
            "database": self.database,
        }


class ApplicationConfig(object):
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(ApplicationConfig, cls).__new__(cls)
        return cls._instance

    dependencies: dict[str, "BaseServiceConfig"] = {
        "kafka": KafkaConfig.execute(),
        "clickhouse": ClickHouseConfig.execute(),
    }
