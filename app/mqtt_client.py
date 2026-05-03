import json
import time
import threading
from typing import Callable, Dict, Any, Optional
from datetime import datetime
from app.config import settings

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None


class MQTTClient:
    def __init__(self):
        self.client: Optional[mqtt.Client] = None
        self.connected = False
        self.callbacks: Dict[str, Callable] = {}
        self.message_handlers: Dict[str, Callable] = {}
        self._lock = threading.Lock()

    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.connected = True
            print(f"[MQTT] Connected to broker: {settings.mqtt_broker}")
            self._subscribe_default_topics()
        else:
            print(f"[MQTT] Connection failed with code: {rc}")

    def on_disconnect(self, client, userdata, rc):
        self.connected = False
        print(f"[MQTT] Disconnected from broker. Reason code: {rc}")

    def on_message(self, client, userdata, msg):
        try:
            payload = msg.payload.decode("utf-8")
            topic = msg.topic
            
            print(f"[MQTT] Received message on {topic}")
            
            if topic in self.message_handlers:
                try:
                    data = json.loads(payload)
                    self.message_handlers[topic](data)
                except json.JSONDecodeError:
                    self.message_handlers[topic](payload)
                    
            self._notify_callbacks(topic, payload)
            
        except Exception as e:
            print(f"[MQTT] Error processing message: {e}")

    def _subscribe_default_topics(self):
        topics = [
            ("classroom/+/sensor/temperature", 0),
            ("classroom/+/sensor/humidity", 0),
            ("classroom/+/sensor/co2", 0),
            ("classroom/+/sensor/light", 0),
            ("classroom/+/sensor/facial", 0),
            ("classroom/+/device/status", 0),
        ]
        for topic, qos in topics:
            self.client.subscribe(topic, qos)
            print(f"[MQTT] Subscribed to topic: {topic}")

    def _notify_callbacks(self, topic: str, payload: str):
        with self._lock:
            for callback in self.callbacks.values():
                try:
                    callback(topic, payload)
                except Exception as e:
                    print(f"[MQTT] Callback error: {e}")

    def connect(self):
        if mqtt is None:
            print("[MQTT] paho-mqtt not installed. Running in simulation mode.")
            self.connected = True
            return

        self.client = mqtt.Client(client_id=f"smart_classroom_backend_{time.time()}")
        
        if settings.mqtt_username and settings.mqtt_password:
            self.client.username_pw_set(
                settings.mqtt_username, 
                settings.mqtt_password
            )
        
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message

        try:
            self.client.connect(
                settings.mqtt_broker,
                settings.mqtt_port,
                settings.mqtt_keepalive
            )
            self.client.loop_start()
        except Exception as e:
            print(f"[MQTT] Connection error: {e}")
            print("[MQTT] Running in simulation mode.")
            self.connected = True

    def disconnect(self):
        if self.client:
            self.client.loop_stop()
            self.client.disconnect()
            self.connected = False

    def publish(self, topic: str, message: Dict[str, Any]) -> bool:
        if not self.connected:
            print(f"[MQTT] Not connected. Cannot publish to {topic}")
            return False

        try:
            payload = json.dumps(message, ensure_ascii=False)
            
            if self.client:
                result = self.client.publish(topic, payload)
                if result[0] == 0:
                    print(f"[MQTT] Published to {topic}: {message}")
                    return True
                else:
                    print(f"[MQTT] Publish failed with code: {result[0]}")
                    return False
            else:
                print(f"[MQTT] Simulation mode - would publish to {topic}: {message}")
                return True
                
        except Exception as e:
            print(f"[MQTT] Publish error: {e}")
            return False

    def send_device_command(self, classroom_id: str, device_type: str, 
                            command: str, parameters: Dict[str, Any] = None) -> bool:
        topic = f"classroom/{classroom_id}/device/{device_type}/command"
        message = {
            "timestamp": datetime.now().isoformat(),
            "command": command,
            "parameters": parameters or {}
        }
        return self.publish(topic, message)

    def control_air_conditioner(self, classroom_id: str, action: str, 
                                 temperature: float = None, mode: str = "cool") -> bool:
        params = {"mode": mode}
        if temperature:
            params["temperature"] = temperature
        return self.send_device_command(classroom_id, "aircon", action, params)

    def control_lighting(self, classroom_id: str, action: str, 
                         brightness: int = None) -> bool:
        params = {}
        if brightness is not None:
            params["brightness"] = brightness
        return self.send_device_command(classroom_id, "lighting", action, params)

    def control_ventilation(self, classroom_id: str, action: str, 
                            fan_speed: int = None) -> bool:
        params = {}
        if fan_speed is not None:
            params["fan_speed"] = fan_speed
        return self.send_device_command(classroom_id, "ventilation", action, params)

    def register_message_handler(self, topic_pattern: str, handler: Callable):
        self.message_handlers[topic_pattern] = handler

    def unregister_message_handler(self, topic_pattern: str):
        if topic_pattern in self.message_handlers:
            del self.message_handlers[topic_pattern]

    def register_callback(self, callback_id: str, callback: Callable):
        with self._lock:
            self.callbacks[callback_id] = callback

    def unregister_callback(self, callback_id: str):
        with self._lock:
            if callback_id in self.callbacks:
                del self.callbacks[callback_id]


mqtt_client = MQTTClient()


def get_mqtt_client() -> MQTTClient:
    return mqtt_client
