"""All configuration, read once from environment variables / `.env`.

Each field maps to an upper-case env var (e.g. `producer_rate` -> PRODUCER_RATE).
This is the only module that reads the environment, so every setting is
typed, validated at startup, and listed in one place (mirrored in .env.example).
"""

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

LLMProvider = Literal["ollama", "groq", "gemini", "anthropic"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: str = "INFO"
    # json: one JSON object per line, for log shipping and querying.
    # console: the same key-value fields, coloured, for reading in a terminal.
    log_format: Literal["json", "console"] = "json"

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"

    # API and dashboard (localhost only by default: there is no authentication)
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    api_url: str = Field("http://127.0.0.1:8000", description="where the dashboard finds the API")
    dashboard_refresh_seconds: int = Field(5, ge=1)

    # Transaction producer
    producer_rate: float = Field(5.0, gt=0, description="normal transactions per second")
    producer_customers: int = Field(500, gt=0, description="size of the simulated customer base")
    producer_fraud_probability: float = Field(
        0.001, ge=0, le=1, description="chance per transaction that a fraud pattern starts"
    )
    producer_seed: int = Field(42, description="seed for the customer base (same seed = same base)")

    # LLM (only alerts ever reach the LLM, never raw transactions)
    llm_provider: LLMProvider = "ollama"
    llm_model: str | None = Field(None, description="override the provider's default model")
    llm_temperature: float = Field(0.0, ge=0, le=1, description="0 = most repeatable output")
    llm_timeout_seconds: float = Field(60, gt=0, description="per LLM request")
    llm_max_attempts: int = Field(5, ge=1, description="tries per message before dead-lettering")
    ollama_base_url: str = "http://localhost:11434"
    # SecretStr: printed or logged as '**********', so keys don't leak into logs.
    groq_api_key: SecretStr | None = None
    google_api_key: SecretStr | None = None
    anthropic_api_key: SecretStr | None = None


def get_settings() -> Settings:
    return Settings()
