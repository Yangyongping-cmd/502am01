from pydantic_settings import BaseSettings
from typing import Optional, Dict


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

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = "smart_classroom_group"
    kafka_auto_offset_reset: str = "latest"
    kafka_session_timeout_ms: int = 30000
    kafka_heartbeat_interval_ms: int = 10000

    kafka_topic_sensor_data: str = "sensor_data"
    kafka_topic_facial_expression: str = "facial_expression"
    kafka_topic_attention_analysis: str = "attention_analysis"
    kafka_topic_decision_command: str = "decision_command"
    kafka_topic_device_status: str = "device_status"
    kafka_topic_recommendation: str = "recommendation"

    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_password: Optional[str] = None
    redis_db: int = 0
    redis_decode_responses: bool = True
    redis_socket_connect_timeout: int = 5
    redis_socket_timeout: int = 5

    redis_prefix_student_profile: str = "student:profile:"
    redis_prefix_user_item_matrix: str = "matrix:user_item:"
    redis_prefix_item_similarity: str = "sim:item:"
    redis_prefix_user_similarity: str = "sim:user:"
    redis_prefix_classroom_state: str = "classroom:state:"
    redis_prefix_device_state: str = "device:state:"
    redis_prefix_interaction: str = "interaction:"

    flink_job_manager_host: str = "localhost"
    flink_job_manager_port: int = 8081
    flink_parallelism: int = 2
    flink_checkpoint_interval: int = 60000

    stream_window_size_seconds: int = 10
    stream_slide_interval_seconds: int = 2
    attention_window_minutes: int = 5

    use_distributed_architecture: bool = True
    use_kafka: bool = True
    use_redis: bool = True
    use_flink: bool = True

    class Config:
        env_file = ".env"
        case_sensitive = False

    def get_kafka_topics(self) -> Dict[str, str]:
        return {
            "sensor_data": self.kafka_topic_sensor_data,
            "facial_expression": self.kafka_topic_facial_expression,
            "attention_analysis": self.kafka_topic_attention_analysis,
            "decision_command": self.kafka_topic_decision_command,
            "device_status": self.kafka_topic_device_status,
            "recommendation": self.kafka_topic_recommendation,
        }

    def get_redis_prefixes(self) -> Dict[str, str]:
        return {
            "student_profile": self.redis_prefix_student_profile,
            "user_item_matrix": self.redis_prefix_user_item_matrix,
            "item_similarity": self.redis_prefix_item_similarity,
            "user_similarity": self.redis_prefix_user_similarity,
            "classroom_state": self.redis_prefix_classroom_state,
            "device_state": self.redis_prefix_device_state,
            "interaction": self.redis_prefix_interaction,
        }


settings = Settings()
