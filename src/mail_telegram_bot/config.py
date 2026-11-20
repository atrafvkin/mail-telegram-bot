from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from cryptography.fernet import Fernet
from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class StartupError(Exception):
    """понятная ошибка запуска, сообщение не содержит секретов."""


def schedule_times(value: str) -> list[str]:
    values = sorted(set(x.strip() for x in value.split(",")))
    if not values or len(values) > 24:
        raise ValueError("расписание: от 1 до 24 значений чч:мм")
    for item in values:
        if len(item) != 5 or item[2] != ":" or not item.replace(":", "").isdigit():
            raise ValueError("расписание: используйте чч:мм через запятую")
        h, m = map(int, item.split(":"))
        if h > 23 or m > 59:
            raise ValueError("неверное время")
    return values


class Config(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)
    database_url: SecretStr
    bot_token: SecretStr
    owner_user_id: int
    owner_chat_id: int
    token_encryption_key: SecretStr
    google_client_file: Path = Path("oauth-client.json")
    initial_timezone: str = "Europe/Moscow"
    initial_schedule: str = "10:00,12:00,14:00,16:00,18:00,20:00,22:00"
    rules_path: Path = Path("config/rules.yaml")
    port: int = 8080
    temp_dir: Path = Path(".runtime/tmp")
    content_retention_days: int = 7
    telegram_text_limit: int = 4096
    telegram_document_limit: int = 50_000_000

    gpt_enabled: bool = True
    subscriptions_enabled: bool = True
    openai_api_key: SecretStr = SecretStr("")
    openai_model: str = "gpt-6-luna"
    openai_timeout_seconds: float = Field(default=30, gt=0, le=30)
    openai_max_attempts: int = Field(default=2, ge=1, le=2)
    openai_concurrency: int = Field(default=2, ge=1, le=2)
    openai_max_input_bytes: int = Field(default=24_000, ge=1000)
    openai_max_output_tokens: int = Field(default=32_000, ge=1000, le=128_000)
    openai_token_budget: int = Field(default=60_000, ge=2000)

    @field_validator("owner_user_id", "owner_chat_id")
    @classmethod
    def owner_positive(cls, value):
        if value <= 0:
            raise ValueError("нужен положительный числовой id владельца личного чата")
        return value

    @model_validator(mode="after")
    def validate_config(self):
        if self.owner_chat_id != self.owner_user_id:
            raise ValueError("для личного чата owner_chat_id должен совпадать с owner_user_id")
        if not self.bot_token.get_secret_value():
            raise ValueError("bot_token обязателен")
        Fernet(self.token_encryption_key.get_secret_value().encode())
        database_url(self.database_url.get_secret_value())
        try:
            ZoneInfo(self.initial_timezone)
        except ZoneInfoNotFoundError as exc:
            raise ValueError("неизвестный часовой пояс") from exc
        schedule_times(self.initial_schedule)
        if not 1024 <= self.telegram_text_limit <= 4096 or self.telegram_document_limit <= 0:
            raise ValueError("неверные лимиты telegram")
        if self.content_retention_days < 1:
            raise ValueError("срок хранения должен быть положительным")
        return self


def database_url(value: str) -> str:
    if value.startswith("postgres://"):
        value = "postgresql://" + value.removeprefix("postgres://")
    if value.startswith("postgresql://"):
        value = value.replace("postgresql://", "postgresql+psycopg://", 1)
    if not value.startswith("postgresql+psycopg://"):
        raise ValueError("требуется postgresql, database_url не задан или неверен")
    return value
