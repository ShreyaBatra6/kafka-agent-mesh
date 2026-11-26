"""All configuration, read once from environment variables / `.env`.

Each field maps to an upper-case env var (e.g. `producer_rate` -> PRODUCER_RATE).
This is the only module that reads the environment, so every setting is
typed, validated at startup, and listed in one place (mirrored in .env.example).
"""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: str = "INFO"

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"

    # Transaction producer
    producer_rate: float = Field(5.0, gt=0, description="normal transactions per second")
    producer_customers: int = Field(500, gt=0, description="size of the simulated customer base")
    producer_fraud_probability: float = Field(
        0.002, ge=0, le=1, description="chance per transaction that a fraud pattern starts"
    )
    producer_seed: int = Field(42, description="seed for the customer base (same seed = same base)")


def get_settings() -> Settings:
    return Settings()
