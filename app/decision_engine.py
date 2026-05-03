import asyncio
import threading
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
from app.config import settings
from app.mqtt_client import get_mqtt_client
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


@dataclass
class DeviceState:
    device_type: str
    status: DeviceStatus = DeviceStatus.OFF
    parameters: Dict[str, Any] = field(default_factory=dict)
    last_updated: datetime = field(default_factory=datetime.now)


@dataclass
class DecisionLog:
    timestamp: datetime
    classroom_id: str
    decision_type: str
    action: str
    reason: str
    parameters: Dict[str, Any]
    priority: DecisionPriority


class LightweightDecisionEngine:
    def __init__(self):
        self.classroom_states: Dict[str, EnvironmentState] = {}
        self.device_states: Dict[str, Dict[str, DeviceState]] = {}
        self.decision_history: List[DecisionLog] = []
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._lock = threading.Lock()
        
        self.mqtt_client = get_mqtt_client()
        self.data_pusher = get_data_pusher()
        
        self.decision_handlers: Dict[str, Callable] = {}

    def initialize_classroom(self, classroom_id: str):
        with self._lock:
            if classroom_id not in self.classroom_states:
                self.classroom_states[classroom_id] = EnvironmentState()
            
            if classroom_id not in self.device_states:
                self.device_states[classroom_id] = {
                    "aircon": DeviceState(device_type="aircon"),
                    "lighting": DeviceState(device_type="lighting"),
                    "ventilation": DeviceState(device_type="ventilation")
                }
        
        print(f"[DecisionEngine] Classroom {classroom_id} initialized")

    def update_environment_data(self, classroom_id: str, data_type: str, 
                                value: float, timestamp: datetime = None):
        with self._lock:
            if classroom_id not in self.classroom_states:
                self.initialize_classroom(classroom_id)
            
            state = self.classroom_states[classroom_id]
            timestamp = timestamp or datetime.now()
            
            if data_type == "temperature":
                state.temperature = value
            elif data_type == "humidity":
                state.humidity = value
            elif data_type == "co2":
                state.co2_level = value
            elif data_type == "light":
                state.light_level = value
            
            state.last_updated = timestamp
        
        print(f"[DecisionEngine] Updated {data_type} for {classroom_id}: {value}")

    def update_facial_expression(self, classroom_id: str, 
                                  expressions: Dict[str, float], 
                                  attention_score: float = None):
        with self._lock:
            if classroom_id not in self.classroom_states:
                self.initialize_classroom(classroom_id)
            
            state = self.classroom_states[classroom_id]
            state.facial_expressions = expressions
            
            if attention_score is not None:
                state.attention_score = attention_score
        
        print(f"[DecisionEngine] Updated facial expressions for {classroom_id}")

    def update_device_status(self, classroom_id: str, device_type: str, 
                             status: str, parameters: Dict[str, Any] = None):
        with self._lock:
            if classroom_id not in self.device_states:
                self.initialize_classroom(classroom_id)
            
            if device_type in self.device_states[classroom_id]:
                device_state = self.device_states[classroom_id][device_type]
                try:
                    device_state.status = DeviceStatus(status.lower())
                except ValueError:
                    device_state.status = DeviceStatus.STANDBY
                
                if parameters:
                    device_state.parameters.update(parameters)
                device_state.last_updated = datetime.now()
        
        print(f"[DecisionEngine] Updated {device_type} status for {classroom_id}: {status}")

    def _log_decision(self, classroom_id: str, decision_type: str, action: str,
                      reason: str, parameters: Dict[str, Any], 
                      priority: DecisionPriority = DecisionPriority.MEDIUM):
        log = DecisionLog(
            timestamp=datetime.now(),
            classroom_id=classroom_id,
            decision_type=decision_type,
            action=action,
            reason=reason,
            parameters=parameters,
            priority=priority
        )
        
        with self._lock:
            self.decision_history.append(log)
            
            if len(self.decision_history) > 1000:
                self.decision_history = self.decision_history[-500:]
        
        return log

    async def _execute_decision(self, classroom_id: str, decision_type: str,
                                 action: str, parameters: Dict[str, Any]):
        if decision_type == "aircon":
            if action == "turn_on":
                temp = parameters.get("temperature", 24.0)
                mode = parameters.get("mode", "cool")
                self.mqtt_client.control_air_conditioner(
                    classroom_id, "on", temperature=temp, mode=mode
                )
            elif action == "turn_off":
                self.mqtt_client.control_air_conditioner(classroom_id, "off")
            elif action == "adjust":
                temp = parameters.get("temperature")
                mode = parameters.get("mode")
                self.mqtt_client.control_air_conditioner(
                    classroom_id, "adjust", temperature=temp, mode=mode
                )
        
        elif decision_type == "lighting":
            if action == "turn_on":
                brightness = parameters.get("brightness")
                self.mqtt_client.control_lighting(classroom_id, "on", brightness=brightness)
            elif action == "turn_off":
                self.mqtt_client.control_lighting(classroom_id, "off")
            elif action == "adjust":
                brightness = parameters.get("brightness")
                self.mqtt_client.control_lighting(classroom_id, "adjust", brightness=brightness)
        
        elif decision_type == "ventilation":
            if action == "turn_on":
                fan_speed = parameters.get("fan_speed")
                self.mqtt_client.control_ventilation(classroom_id, "on", fan_speed=fan_speed)
            elif action == "turn_off":
                self.mqtt_client.control_ventilation(classroom_id, "off")
            elif action == "boost":
                fan_speed = parameters.get("fan_speed", 3)
                self.mqtt_client.control_ventilation(classroom_id, "boost", fan_speed=fan_speed)

    async def evaluate_temperature(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            if classroom_id not in self.classroom_states:
                return None
            
            state = self.classroom_states[classroom_id]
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
        with self._lock:
            if classroom_id not in self.classroom_states:
                return None
            
            state = self.classroom_states[classroom_id]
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
        with self._lock:
            if classroom_id not in self.classroom_states:
                return None
            
            state = self.classroom_states[classroom_id]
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
        with self._lock:
            if classroom_id not in self.classroom_states:
                return None
            
            state = self.classroom_states[classroom_id]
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
        with self._lock:
            if classroom_id not in self.classroom_states:
                return None
            
            state = self.classroom_states[classroom_id]
            attention = state.attention_score
        
        if attention < 0.5:
            return {
                "decision_type": "notification",
                "action": "alert_teacher",
                "parameters": {
                    "attention_score": attention,
                    "expressions": state.facial_expressions
                },
                "reason": f"Low attention score: {attention:.2f}",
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
            
            await self.data_pusher.push_decision_log(classroom_id, {
                "decision_type": log.decision_type,
                "action": log.action,
                "reason": log.reason,
                "parameters": log.parameters,
                "priority": log.priority.value
            })

    async def start(self):
        if self._running:
            return
        
        self._running = True
        print(f"[DecisionEngine] Starting decision engine (interval: {settings.decision_interval}s)")
        
        while self._running:
            try:
                with self._lock:
                    classrooms = list(self.classroom_states.keys())
                
                for classroom_id in classrooms:
                    await self.run_decision_cycle(classroom_id)
                
                await asyncio.sleep(settings.decision_interval)
                
            except Exception as e:
                print(f"[DecisionEngine] Error in decision cycle: {e}")
                await asyncio.sleep(1)

    def stop(self):
        self._running = False
        print("[DecisionEngine] Decision engine stopped")

    def get_recent_decisions(self, classroom_id: str = None, limit: int = 50) -> List[DecisionLog]:
        with self._lock:
            if classroom_id:
                filtered = [d for d in self.decision_history if d.classroom_id == classroom_id]
                return filtered[-limit:]
            return self.decision_history[-limit:]

    def get_classroom_summary(self, classroom_id: str) -> Dict[str, Any]:
        with self._lock:
            if classroom_id not in self.classroom_states:
                return {"error": "Classroom not found"}
            
            state = self.classroom_states[classroom_id]
            devices = self.device_states.get(classroom_id, {})
            
            return {
                "classroom_id": classroom_id,
                "environment": {
                    "temperature": state.temperature,
                    "humidity": state.humidity,
                    "co2_level": state.co2_level,
                    "light_level": state.light_level,
                    "last_updated": state.last_updated.isoformat()
                },
                "attention": {
                    "score": state.attention_score,
                    "expressions": state.facial_expressions
                },
                "devices": {
                    device_type: {
                        "status": device.status.value,
                        "parameters": device.parameters,
                        "last_updated": device.last_updated.isoformat()
                    }
                    for device_type, device in devices.items()
                }
            }


decision_engine = LightweightDecisionEngine()


def get_decision_engine() -> LightweightDecisionEngine:
    return decision_engine
