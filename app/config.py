from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    app_name: str = "智慧教室环境调控与学情分析系统"
    app_version: str = "1.0.0"
    debug: bool = True

    host: str = "0.0.0.0"
    port: int = 8000

    database_url: str = "sqlite:///./smart_classroom.db"

    mqtt_broker: str = "localhost"
    mqtt_port: int = 1883
    mqtt_keepalive: int = 60
    mqtt_username: Optional[str] = None
    mqtt_password: Optional[str] = None

    temperature_min: float = 22.0
    temperature_max: float = 26.0
    humidity_min: float = 40.0
    humidity_max: float = 60.0
    co2_max: float = 1000.0
    light_optimal: float = 500.0

    decision_interval: int = 10
    auto_control_enabled: bool = True

    recommendation_k_neighbors: int = 5
    min_interactions: int = 3

    class Config:
        env_file = ".env"
        case_sensitive = False


settings = Settings()
