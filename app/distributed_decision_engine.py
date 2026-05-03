import asyncio
import threading
import json
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
from collections import defaultdict

from app.config import settings
from app.redis_manager import get_redis_manager
from app.kafka_manager import get_kafka_manager
from app.attention_analyzer import get_attention_analyzer
from app.websocket_manager import get_data_pusher


class DeviceStatus(Enum):
    OFF = "off"
    ON = "on"
    STANDBY = "standby"


class DecisionPriority(Enum):
    CRITICAL = 1
    HIGH = 2
    MEDIUM = 3
    LOW = 4


@dataclass
class EnvironmentState:
    temperature: float = 24.0
    humidity: float = 50.0
    co2_level: float = 800.0
    light_level: float = 500.0
    last_updated: datetime = field(default_factory=datetime.now)
    
    facial_expressions: Dict[str, float] = field(default_factory=dict)
    attention_score: float = 0.8
    classroom_avg_attention: float = 0.8
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "temperature": self.temperature,
            "humidity": self.humidity,
            "co2_level": self.co2_level,
            "light_level": self.light_level,
            "last_updated": self.last_updated.isoformat(),
            "facial_expressions": self.facial_expressions,
            "attention_score": self.attention_score,
            "classroom_avg_attention": self.classroom_avg_attention,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "EnvironmentState":
        last_updated = data.get("last_updated")
        if isinstance(last_updated, str):
            last_updated = datetime.fromisoformat(last_updated)
        
        return cls(
            temperature=data.get("temperature", 24.0),
            humidity=data.get("humidity", 50.0),
            co2_level=data.get("co2_level", 800.0),
            light_level=data.get("light_level", 500.0),
            last_updated=last_updated or datetime.now(),
            facial_expressions=data.get("facial_expressions", {}),
            attention_score=data.get("attention_score", 0.8),
            classroom_avg_attention=data.get("classroom_avg_attention", 0.8),
        )


@dataclass
class DeviceState:
    device_type: str
    status: DeviceStatus = DeviceStatus.OFF
    parameters: Dict[str, Any] = field(default_factory=dict)
    last_updated: datetime = field(default_factory=datetime.now)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "device_type": self.device_type,
            "status": self.status.value,
            "parameters": self.parameters,
            "last_updated": self.last_updated.isoformat(),
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DeviceState":
        last_updated = data.get("last_updated")
        if isinstance(last_updated, str):
            last_updated = datetime.fromisoformat(last_updated)
        
        status_str = data.get("status", "off")
        try:
            status = DeviceStatus(status_str.lower())
        except ValueError:
            status = DeviceStatus.STANDBY
        
        return cls(
            device_type=data["device_type"],
            status=status,
            parameters=data.get("parameters", {}),
            last_updated=last_updated or datetime.now(),
        )


@dataclass
class DecisionLog:
    timestamp: datetime
    classroom_id: str
    decision_type: str
    action: str
    reason: str
    parameters: Dict[str, Any]
    priority: DecisionPriority
    executed: bool = True
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "timestamp": self.timestamp.isoformat(),
            "classroom_id": self.classroom_id,
            "decision_type": self.decision_type,
            "action": self.action,
            "reason": self.reason,
            "parameters": self.parameters,
            "priority": self.priority.value,
            "executed": self.executed,
        }


class DistributedDecisionEngine:
    def __init__(self):
        self._redis = get_redis_manager()
        self._kafka = get_kafka_manager()
        self._attention_analyzer = get_attention_analyzer()
        self._data_pusher = get_data_pusher()
        
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._lock = threading.Lock()
        
        self._decision_history: List[DecisionLog] = []
        self._decision_handlers: Dict[str, Callable] = {}
        
        self._device_defaults: Dict[str, DeviceState] = {
            "aircon": DeviceState(device_type="aircon"),
            "lighting": DeviceState(device_type="lighting"),
            "ventilation": DeviceState(device_type="ventilation"),
        }

    def initialize_classroom(self, classroom_id: str):
        env_state = EnvironmentState()
        self._redis.save_classroom_state(classroom_id, env_state.to_dict())
        
        for device_type, default_state in self._device_defaults.items():
            self._redis.update_device_state(
                classroom_id, 
                device_type, 
                default_state.to_dict()
            )
        
        print(f"[DistributedDecision] Classroom {classroom_id} initialized in Redis")

    def _get_environment_state(self, classroom_id: str) -> EnvironmentState:
        data = self._redis.get_classroom_state(classroom_id)
        if data:
            return EnvironmentState.from_dict(data)
        
        env_state = EnvironmentState()
        self._redis.save_classroom_state(classroom_id, env_state.to_dict())
        return env_state

    def _save_environment_state(self, classroom_id: str, state: EnvironmentState):
        state.last_updated = datetime.now()
        self._redis.save_classroom_state(classroom_id, state.to_dict())

    def _get_device_states(self, classroom_id: str) -> Dict[str, DeviceState]:
        data = self._redis.get_device_state(classroom_id)
        states = {}
        
        for device_type, device_data in data.items():
            states[device_type] = DeviceState.from_dict(device_data)
        
        for device_type in ["aircon", "lighting", "ventilation"]:
            if device_type not in states:
                states[device_type] = self._device_defaults[device_type]
                self._redis.update_device_state(
                    classroom_id, 
                    device_type, 
                    states[device_type].to_dict()
                )
        
        return states

    def _update_device_state(self, classroom_id: str, device_type: str, 
                             status: DeviceStatus, parameters: Dict[str, Any] = None):
        device_state = DeviceState(
            device_type=device_type,
            status=status,
            parameters=parameters or {},
            last_updated=datetime.now()
        )
        self._redis.update_device_state(classroom_id, device_type, device_state.to_dict())

    def update_environment_data(self, classroom_id: str, data_type: str, 
                                value: float, timestamp: datetime = None):
        state = self._get_environment_state(classroom_id)
        timestamp = timestamp or datetime.now()
        
        if data_type == "temperature":
            state.temperature = value
        elif data_type == "humidity":
            state.humidity = value
        elif data_type == "co2":
            state.co2_level = value
        elif data_type == "light":
            state.light_level = value
        
        self._save_environment_state(classroom_id, state)
        
        if self._kafka:
            self._kafka.produce_sensor_data(classroom_id, data_type, value)
        
        asyncio.create_task(
            self._data_pusher.push_environment_data(
                classroom_id, {data_type: value}
            )
        )
        
        print(f"[DistributedDecision] Updated {data_type} for {classroom_id}: {value}")

    def update_facial_expression(self, classroom_id: str, 
                                  expressions: Dict[str, float], 
                                  attention_score: float = None,
                                  student_id: str = None):
        state = self._get_environment_state(classroom_id)
        state.facial_expressions = expressions
        
        if attention_score is not None:
            state.attention_score = attention_score
        
        self._save_environment_state(classroom_id, state)
        
        if self._kafka and student_id:
            self._kafka.produce_facial_expression(
                classroom_id, 
                student_id, 
                expressions, 
                attention_score
            )
        
        if self._attention_analyzer:
            pass
        
        if student_id:
            asyncio.create_task(
                self._data_pusher.push_facial_expression(
                    classroom_id, 
                    {"student_id": student_id, "expressions": expressions, "attention_score": attention_score}
                )
            )
        
        print(f"[DistributedDecision] Updated facial expressions for {classroom_id}")

    def _log_decision(self, classroom_id: str, decision_type: str, action: str,
                      reason: str, parameters: Dict[str, Any], 
                      priority: DecisionPriority = DecisionPriority.MEDIUM,
                      executed: bool = True) -> DecisionLog:
        log = DecisionLog(
            timestamp=datetime.now(),
            classroom_id=classroom_id,
            decision_type=decision_type,
            action=action,
            reason=reason,
            parameters=parameters,
            priority=priority,
            executed=executed
        )
        
        with self._lock:
            self._decision_history.append(log)
            
            if len(self._decision_history) > 1000:
                self._decision_history = self._decision_history[-500:]
        
        return log

    async def _execute_decision(self, classroom_id: str, decision_type: str,
                                 action: str, parameters: Dict[str, Any]):
        if decision_type == "aircon":
            if action in ["turn_on", "adjust"]:
                temp = parameters.get("temperature", 24.0)
                mode = parameters.get("mode", "cool")
                
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "aircon", action,
                        {"temperature": temp, "mode": mode}
                    )
                
                self._update_device_state(
                    classroom_id, "aircon", DeviceStatus.ON,
                    {"temperature": temp, "mode": mode}
                )
                
            elif action == "turn_off":
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "aircon", "off", {}
                    )
                
                self._update_device_state(classroom_id, "aircon", DeviceStatus.OFF, {})
        
        elif decision_type == "lighting":
            if action in ["turn_on", "adjust"]:
                brightness = parameters.get("brightness")
                
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "lighting", action,
                        {"brightness": brightness} if brightness else {}
                    )
                
                self._update_device_state(
                    classroom_id, "lighting", DeviceStatus.ON,
                    {"brightness": brightness} if brightness else {}
                )
                
            elif action == "turn_off":
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "lighting", "off", {}
                    )
                
                self._update_device_state(classroom_id, "lighting", DeviceStatus.OFF, {})
        
        elif decision_type == "ventilation":
            if action in ["turn_on", "boost"]:
                fan_speed = parameters.get("fan_speed", 2)
                
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "ventilation", action,
                        {"fan_speed": fan_speed}
                    )
                
                self._update_device_state(
                    classroom_id, "ventilation", DeviceStatus.ON,
                    {"fan_speed": fan_speed}
                )
                
            elif action == "turn_off":
                if self._kafka:
                    self._kafka.produce_decision_command(
                        classroom_id, "ventilation", "off", {}
                    )
                
                self._update_device_state(classroom_id, "ventilation", DeviceStatus.OFF, {})

    async def evaluate_temperature(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        state = self._get_environment_state(classroom_id)
        temp = state.temperature
        
        if temp < settings.temperature_min:
            return {
                "decision_type": "aircon",
                "action": "turn_on" if temp < settings.temperature_min - 1 else "adjust",
                "parameters": {"temperature": settings.temperature_max, "mode": "heat"},
                "reason": f"Temperature {temp}°C below minimum {settings.temperature_min}°C",
                "priority": DecisionPriority.HIGH if temp < settings.temperature_min - 2 else DecisionPriority.MEDIUM
            }
        elif temp > settings.temperature_max:
            return {
                "decision_type": "aircon",
                "action": "turn_on" if temp > settings.temperature_max + 1 else "adjust",
                "parameters": {"temperature": settings.temperature_min, "mode": "cool"},
                "reason": f"Temperature {temp}°C above maximum {settings.temperature_max}°C",
                "priority": DecisionPriority.HIGH if temp > settings.temperature_max + 2 else DecisionPriority.MEDIUM
            }
        
        return None

    async def evaluate_humidity(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        state = self._get_environment_state(classroom_id)
        humidity = state.humidity
        
        if humidity < settings.humidity_min:
            return {
                "decision_type": "ventilation",
                "action": "turn_on",
                "parameters": {"fan_speed": 1, "mode": "humidify"},
                "reason": f"Humidity {humidity}% below minimum {settings.humidity_min}%",
                "priority": DecisionPriority.LOW
            }
        elif humidity > settings.humidity_max:
            return {
                "decision_type": "ventilation",
                "action": "turn_on",
                "parameters": {"fan_speed": 2, "mode": "dehumidify"},
                "reason": f"Humidity {humidity}% above maximum {settings.humidity_max}%",
                "priority": DecisionPriority.LOW
            }
        
        return None

    async def evaluate_co2(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        state = self._get_environment_state(classroom_id)
        co2 = state.co2_level
        
        if co2 > settings.co2_max:
            if co2 > settings.co2_max * 1.5:
                return {
                    "decision_type": "ventilation",
                    "action": "boost",
                    "parameters": {"fan_speed": 3},
                    "reason": f"CO2 level {co2} ppm dangerously high",
                    "priority": DecisionPriority.CRITICAL
                }
            else:
                return {
                    "decision_type": "ventilation",
                    "action": "turn_on",
                    "parameters": {"fan_speed": 2},
                    "reason": f"CO2 level {co2} ppm exceeds threshold {settings.co2_max} ppm",
                    "priority": DecisionPriority.HIGH
                }
        
        return None

    async def evaluate_light(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        state = self._get_environment_state(classroom_id)
        light = state.light_level
        
        target_brightness = int(min(100, max(0, 
            (settings.light_optimal - light) / settings.light_optimal * 100
        )))
        
        if light < settings.light_optimal * 0.5:
            return {
                "decision_type": "lighting",
                "action": "turn_on",
                "parameters": {"brightness": target_brightness},
                "reason": f"Light level {light} lux too low",
                "priority": DecisionPriority.MEDIUM
            }
        elif light > settings.light_optimal * 1.5:
            return {
                "decision_type": "lighting",
                "action": "adjust",
                "parameters": {"brightness": target_brightness},
                "reason": f"Light level {light} lux too high",
                "priority": DecisionPriority.LOW
            }
        
        return None

    async def evaluate_attention(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        state = self._get_environment_state(classroom_id)
        
        if self._attention_analyzer:
            aggregation = self._attention_analyzer.aggregate_classroom_attention(classroom_id)
            if aggregation:
                avg_attention = aggregation.avg_attention
                low_students = aggregation.low_attention_students
            else:
                avg_attention = state.attention_score
                low_students = []
        else:
            avg_attention = state.attention_score
            low_students = []
        
        if avg_attention < 0.5:
            return {
                "decision_type": "notification",
                "action": "alert_teacher",
                "parameters": {
                    "attention_score": avg_attention,
                    "expressions": state.facial_expressions,
                    "low_attention_students": low_students
                },
                "reason": f"Low attention score: {avg_attention:.2f}",
                "priority": DecisionPriority.MEDIUM
            }
        
        return None

    async def run_decision_cycle(self, classroom_id: str):
        decisions = []
        
        temp_decision = await self.evaluate_temperature(classroom_id)
        if temp_decision:
            decisions.append(temp_decision)
        
        humidity_decision = await self.evaluate_humidity(classroom_id)
        if humidity_decision:
            decisions.append(humidity_decision)
        
        co2_decision = await self.evaluate_co2(classroom_id)
        if co2_decision:
            decisions.append(co2_decision)
        
        light_decision = await self.evaluate_light(classroom_id)
        if light_decision:
            decisions.append(light_decision)
        
        attention_decision = await self.evaluate_attention(classroom_id)
        if attention_decision:
            decisions.append(attention_decision)
        
        decisions.sort(key=lambda d: d["priority"].value)
        
        for decision in decisions:
            log = self._log_decision(
                classroom_id=classroom_id,
                decision_type=decision["decision_type"],
                action=decision["action"],
                reason=decision["reason"],
                parameters=decision["parameters"],
                priority=decision["priority"]
            )
            
            if settings.auto_control_enabled:
                await self._execute_decision(
                    classroom_id=classroom_id,
                    decision_type=decision["decision_type"],
                    action=decision["action"],
                    parameters=decision["parameters"]
                )
            
            await self._data_pusher.push_decision_log(classroom_id, log.to_dict())
            
            if self._kafka:
                self._kafka.produce_device_status(
                    classroom_id,
                    decision["decision_type"],
                    {"action": decision["action"], "parameters": decision["parameters"]}
                )

    def _get_all_classroom_ids(self) -> List[str]:
        classroom_states = self._redis.get_all_student_profiles()
        classroom_ids = set()
        
        for student_id, profile in classroom_states.items():
            if isinstance(profile, dict) and "classroom_id" in profile:
                classroom_ids.add(profile["classroom_id"])
        
        return list(classroom_ids)

    async def start(self):
        if self._running:
            return
        
        self._running = True
        print(f"[DistributedDecision] Starting distributed decision engine "
              f"(interval: {settings.decision_interval}s)")
        
        if self._kafka:
            def on_attention_analysis(message: Dict[str, Any]):
                try:
                    payload = message.get("payload", {})
                    classroom_id = message.get("classroom_id")
                    
                    if classroom_id:
                        state = self._get_environment_state(classroom_id)
                        state.classroom_avg_attention = payload.get("avg_attention", 0.8)
                        self._save_environment_state(classroom_id, state)
                        
                        print(f"[DistributedDecision] Received attention analysis for {classroom_id}")
                        
                except Exception as e:
                    print(f"[DistributedDecision] Error processing attention analysis: {e}")
            
            self._kafka.register_handler(
                settings.kafka_topic_attention_analysis,
                on_attention_analysis
            )
        
        while self._running:
            try:
                classroom_ids = self._get_all_classroom_ids()
                
                if not classroom_ids:
                    classroom_ids = ["class_101"]
                
                for classroom_id in classroom_ids:
                    await self.run_decision_cycle(classroom_id)
                
                await asyncio.sleep(settings.decision_interval)
                
            except Exception as e:
                print(f"[DistributedDecision] Error in decision cycle: {e}")
                await asyncio.sleep(1)

    def stop(self):
        self._running = False
        print("[DistributedDecision] Distributed decision engine stopped")

    def get_recent_decisions(self, classroom_id: str = None, limit: int = 50) -> List[DecisionLog]:
        with self._lock:
            if classroom_id:
                filtered = [d for d in self._decision_history if d.classroom_id == classroom_id]
                return filtered[-limit:]
            return self._decision_history[-limit:]

    def get_classroom_summary(self, classroom_id: str) -> Dict[str, Any]:
        env_state = self._get_environment_state(classroom_id)
        device_states = self._get_device_states(classroom_id)
        
        return {
            "classroom_id": classroom_id,
            "environment": {
                "temperature": env_state.temperature,
                "humidity": env_state.humidity,
                "co2_level": env_state.co2_level,
                "light_level": env_state.light_level,
                "last_updated": env_state.last_updated.isoformat()
            },
            "attention": {
                "score": env_state.attention_score,
                "classroom_avg": env_state.classroom_avg_attention,
                "expressions": env_state.facial_expressions
            },
            "devices": {
                device_type: {
                    "status": device.status.value,
                    "parameters": device.parameters,
                    "last_updated": device.last_updated.isoformat()
                }
                for device_type, device in device_states.items()
            }
        }


distributed_decision_engine = DistributedDecisionEngine()


def get_distributed_decision_engine() -> DistributedDecisionEngine:
    return distributed_decision_engine
