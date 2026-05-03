import json
import asyncio
import threading
import time
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime
from dataclasses import dataclass, asdict
from enum import Enum
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

try:
    from confluent_kafka import Producer, Consumer, KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic
    HAS_CONFLUENT_KAFKA = True
except ImportError:
    HAS_CONFLUENT_KAFKA = False

try:
    from kafka import KafkaProducer as KProducer, KafkaConsumer as KConsumer
    from kafka.admin import KafkaAdminClient, NewTopic as KNewTopic
    from kafka.errors import KafkaError as KKafkaError
    HAS_KAFKA_PYTHON = True
except ImportError:
    HAS_KAFKA_PYTHON = False

from app.config import settings


class MessageType(Enum):
    SENSOR_DATA = "sensor_data"
    FACIAL_EXPRESSION = "facial_expression"
    ATTENTION_ANALYSIS = "attention_analysis"
    DECISION_COMMAND = "decision_command"
    DEVICE_STATUS = "device_status"
    RECOMMENDATION = "recommendation"


@dataclass
class KafkaMessage:
    message_type: MessageType
    classroom_id: str
    payload: Dict[str, Any]
    timestamp: str
    message_id: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "message_type": self.message_type.value,
            "classroom_id": self.classroom_id,
            "payload": self.payload,
            "timestamp": self.timestamp,
            "message_id": self.message_id,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "KafkaMessage":
        return cls(
            message_type=MessageType(data["message_type"]),
            classroom_id=data["classroom_id"],
            payload=data["payload"],
            timestamp=data["timestamp"],
            message_id=data["message_id"],
        )


class KafkaManager:
    def __init__(self):
        self._producer: Optional[Any] = None
        self._consumers: Dict[str, Any] = {}
        self._admin_client: Optional[Any] = None
        self._running = False
        self._message_handlers: Dict[str, List[Callable]] = defaultdict(list)
        self._lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=4)
        
        self._use_confluent = HAS_CONFLUENT_KAFKA
        self._use_kafka_python = HAS_KAFKA_PYTHON

    def _get_producer_config(self) -> Dict[str, Any]:
        if self._use_confluent:
            return {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "smart_classroom_producer",
                "acks": "all",
                "retries": 3,
                "linger.ms": 5,
                "compression.type": "gzip",
            }
        else:
            return {
                "bootstrap_servers": settings.kafka_bootstrap_servers,
                "acks": "all",
                "retries": 3,
                "value_serializer": lambda v: json.dumps(v).encode("utf-8"),
                "key_serializer": lambda k: k.encode("utf-8") if k else None,
            }

    def _get_consumer_config(self, group_id: str = None) -> Dict[str, Any]:
        group_id = group_id or settings.kafka_group_id
        
        if self._use_confluent:
            return {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": settings.kafka_auto_offset_reset,
                "enable.auto.commit": True,
                "session.timeout.ms": settings.kafka_session_timeout_ms,
                "heartbeat.interval.ms": settings.kafka_heartbeat_interval_ms,
            }
        else:
            return {
                "bootstrap_servers": settings.kafka_bootstrap_servers,
                "group_id": group_id,
                "auto_offset_reset": settings.kafka_auto_offset_reset,
                "enable_auto_commit": True,
                "value_deserializer": lambda v: json.loads(v.decode("utf-8")),
                "key_deserializer": lambda k: k.decode("utf-8") if k else None,
            }

    def create_topics(self, topics: List[str] = None):
        if topics is None:
            topics = list(settings.get_kafka_topics().values())
        
        if self._use_confluent:
            if not self._admin_client:
                self._admin_client = AdminClient({
                    "bootstrap.servers": settings.kafka_bootstrap_servers
                })
            
            new_topics = [
                NewTopic(topic, num_partitions=3, replication_factor=1)
                for topic in topics
            ]
            
            fs = self._admin_client.create_topics(new_topics)
            
            for topic, f in fs.items():
                try:
                    f.result()
                    print(f"[Kafka] Topic {topic} created")
                except Exception as e:
                    if "Topic already exists" not in str(e):
                        print(f"[Kafka] Failed to create topic {topic}: {e}")
        
        elif self._use_kafka_python:
            if not self._admin_client:
                self._admin_client = KafkaAdminClient(
                    bootstrap_servers=settings.kafka_bootstrap_servers
                )
            
            new_topics = [
                KNewTopic(name=topic, num_partitions=3, replication_factor=1)
                for topic in topics
            ]
            
            try:
                self._admin_client.create_topics(new_topics)
                print(f"[Kafka] Topics created: {topics}")
            except Exception as e:
                print(f"[Kafka] Topic creation info: {e}")

    def connect(self) -> bool:
        if not settings.use_kafka:
            print("[Kafka] Kafka disabled in config")
            return False
        
        if not self._use_confluent and not self._use_kafka_python:
            print("[Kafka] No Kafka library installed. Running in simulation mode.")
            return False
        
        try:
            self.create_topics()
            
            if self._use_confluent:
                self._producer = Producer(self._get_producer_config())
            else:
                self._producer = KProducer(**self._get_producer_config())
            
            print(f"[Kafka] Producer connected to {settings.kafka_bootstrap_servers}")
            return True
            
        except Exception as e:
            print(f"[Kafka] Connection failed: {e}")
            print("[Kafka] Running in simulation mode.")
            return False

    def _delivery_report(self, err, msg):
        if err:
            print(f"[Kafka] Delivery failed: {err}")
        else:
            if settings.debug:
                print(f"[Kafka] Message delivered to {msg.topic()} [{msg.partition()}]")

    def produce(self, topic: str, message: Dict[str, Any], key: str = None) -> bool:
        if self._producer is None:
            if settings.debug:
                print(f"[Kafka] Simulation mode - would produce to {topic}: {message}")
            return True
        
        try:
            if self._use_confluent:
                payload = json.dumps(message, ensure_ascii=False).encode("utf-8")
                key_bytes = key.encode("utf-8") if key else None
                
                self._producer.produce(
                    topic,
                    value=payload,
                    key=key_bytes,
                    on_delivery=self._delivery_report
                )
                self._producer.poll(0)
            else:
                self._producer.send(topic, value=message, key=key)
            
            return True
            
        except Exception as e:
            print(f"[Kafka] Produce error: {e}")
            return False

    def produce_sensor_data(self, classroom_id: str, sensor_type: str, 
                           value: float, unit: str = None) -> bool:
        message = KafkaMessage(
            message_type=MessageType.SENSOR_DATA,
            classroom_id=classroom_id,
            payload={
                "sensor_type": sensor_type,
                "value": value,
                "unit": unit,
            },
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"sensor_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_sensor_data,
            message.to_dict(),
            key=f"{classroom_id}_{sensor_type}"
        )

    def produce_facial_expression(self, classroom_id: str, student_id: str,
                                  expressions: Dict[str, float],
                                  attention_score: float = None) -> bool:
        message = KafkaMessage(
            message_type=MessageType.FACIAL_EXPRESSION,
            classroom_id=classroom_id,
            payload={
                "student_id": student_id,
                "expressions": expressions,
                "attention_score": attention_score,
            },
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"facial_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_facial_expression,
            message.to_dict(),
            key=f"{classroom_id}_{student_id}"
        )

    def produce_attention_analysis(self, classroom_id: str, 
                                   analysis: Dict[str, Any]) -> bool:
        message = KafkaMessage(
            message_type=MessageType.ATTENTION_ANALYSIS,
            classroom_id=classroom_id,
            payload=analysis,
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"attention_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_attention_analysis,
            message.to_dict(),
            key=classroom_id
        )

    def produce_decision_command(self, classroom_id: str, device_type: str,
                                 action: str, parameters: Dict[str, Any] = None) -> bool:
        message = KafkaMessage(
            message_type=MessageType.DECISION_COMMAND,
            classroom_id=classroom_id,
            payload={
                "device_type": device_type,
                "action": action,
                "parameters": parameters or {},
            },
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"decision_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_decision_command,
            message.to_dict(),
            key=f"{classroom_id}_{device_type}"
        )

    def produce_device_status(self, classroom_id: str, device_type: str,
                              status: str, parameters: Dict[str, Any] = None) -> bool:
        message = KafkaMessage(
            message_type=MessageType.DEVICE_STATUS,
            classroom_id=classroom_id,
            payload={
                "device_type": device_type,
                "status": status,
                "parameters": parameters or {},
            },
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"device_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_device_status,
            message.to_dict(),
            key=f"{classroom_id}_{device_type}"
        )

    def produce_recommendation(self, student_id: str,
                               recommendations: List[Dict[str, Any]]) -> bool:
        message = KafkaMessage(
            message_type=MessageType.RECOMMENDATION,
            classroom_id="",
            payload={
                "student_id": student_id,
                "recommendations": recommendations,
            },
            timestamp=datetime.utcnow().isoformat(),
            message_id=f"rec_{int(time.time() * 1000)}",
        )
        
        return self.produce(
            settings.kafka_topic_recommendation,
            message.to_dict(),
            key=student_id
        )

    def register_handler(self, topic: str, handler: Callable):
        with self._lock:
            if topic not in self._message_handlers:
                self._message_handlers[topic] = []
            self._message_handlers[topic].append(handler)
        
        print(f"[Kafka] Handler registered for topic: {topic}")

    def unregister_handler(self, topic: str, handler: Callable):
        with self._lock:
            if topic in self._message_handlers:
                if handler in self._message_handlers[topic]:
                    self._message_handlers[topic].remove(handler)

    def _handle_message(self, topic: str, message: Dict[str, Any]):
        with self._lock:
            handlers = self._message_handlers.get(topic, [])
        
        for handler in handlers:
            try:
                handler(message)
            except Exception as e:
                print(f"[Kafka] Handler error for {topic}: {e}")

    def _consume_loop(self, consumer: Any, topic: str):
        print(f"[Kafka] Consumer started for topic: {topic}")
        
        while self._running:
            try:
                if self._use_confluent:
                    msg = consumer.poll(timeout=1.0)
                    
                    if msg is None:
                        continue
                    
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            continue
                        else:
                            raise KafkaException(msg.error())
                    
                    try:
                        data = json.loads(msg.value().decode("utf-8"))
                        self._handle_message(topic, data)
                    except Exception as e:
                        print(f"[Kafka] Message parse error: {e}")
                
                else:
                    for msg in consumer:
                        if not self._running:
                            break
                        
                        try:
                            data = msg.value
                            self._handle_message(topic, data)
                        except Exception as e:
                            print(f"[Kafka] Message process error: {e}")
                            
            except Exception as e:
                if self._running:
                    print(f"[Kafka] Consumer loop error: {e}")
                    time.sleep(1)

    def start_consumer(self, topic: str, group_id: str = None):
        if self._producer is None:
            print(f"[Kafka] Simulation mode - consumer not started for {topic}")
            return
        
        if topic in self._consumers:
            print(f"[Kafka] Consumer already running for topic: {topic}")
            return
        
        try:
            if self._use_confluent:
                consumer = Consumer(self._get_consumer_config(group_id))
                consumer.subscribe([topic])
            else:
                consumer = KConsumer(topic, **self._get_consumer_config(group_id))
            
            self._consumers[topic] = consumer
            
            self._running = True
            self._executor.submit(self._consume_loop, consumer, topic)
            
            print(f"[Kafka] Consumer started for topic: {topic}")
            
        except Exception as e:
            print(f"[Kafka] Failed to start consumer: {e}")

    def stop_consumers(self):
        self._running = False
        
        for topic, consumer in self._consumers.items():
            try:
                if self._use_confluent:
                    consumer.close()
                else:
                    consumer.close()
                print(f"[Kafka] Consumer stopped for topic: {topic}")
            except Exception as e:
                print(f"[Kafka] Error stopping consumer: {e}")
        
        self._consumers.clear()

    def flush(self):
        if self._producer and self._use_confluent:
            self._producer.flush()

    def disconnect(self):
        self.stop_consumers()
        
        if self._producer:
            if self._use_confluent:
                self._producer.flush()
            else:
                self._producer.close()
            self._producer = None
        
        if self._admin_client:
            try:
                self._admin_client.close()
            except:
                pass
            self._admin_client = None
        
        self._executor.shutdown(wait=False)
        
        print("[Kafka] Disconnected")


kafka_manager = KafkaManager()


def get_kafka_manager() -> KafkaManager:
    return kafka_manager
