import json
import asyncio
import threading
from typing import Dict, Any, Optional, Set
from datetime import datetime
from fastapi import WebSocket
from app.config import settings


class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}
        self.classroom_subscriptions: Dict[str, Set[str]] = {}
        self._lock = threading.Lock()

    async def connect(self, websocket: WebSocket, client_id: str):
        await websocket.accept()
        with self._lock:
            self.active_connections[client_id] = websocket
        print(f"[WebSocket] Client {client_id} connected")
        
        await self.send_message(client_id, {
            "type": "system",
            "message": "Connected successfully",
            "client_id": client_id,
            "timestamp": datetime.now().isoformat()
        })

    def disconnect(self, client_id: str):
        with self._lock:
            if client_id in self.active_connections:
                del self.active_connections[client_id]
            
            for classroom_id in list(self.classroom_subscriptions.keys()):
                if client_id in self.classroom_subscriptions[classroom_id]:
                    self.classroom_subscriptions[classroom_id].remove(client_id)
                    if not self.classroom_subscriptions[classroom_id]:
                        del self.classroom_subscriptions[classroom_id]
        
        print(f"[WebSocket] Client {client_id} disconnected")

    async def subscribe_to_classroom(self, client_id: str, classroom_id: str):
        with self._lock:
            if classroom_id not in self.classroom_subscriptions:
                self.classroom_subscriptions[classroom_id] = set()
            self.classroom_subscriptions[classroom_id].add(client_id)
        
        print(f"[WebSocket] Client {client_id} subscribed to classroom {classroom_id}")
        
        await self.send_message(client_id, {
            "type": "subscription",
            "classroom_id": classroom_id,
            "status": "subscribed",
            "timestamp": datetime.now().isoformat()
        })

    async def unsubscribe_from_classroom(self, client_id: str, classroom_id: str):
        with self._lock:
            if classroom_id in self.classroom_subscriptions:
                if client_id in self.classroom_subscriptions[classroom_id]:
                    self.classroom_subscriptions[classroom_id].remove(client_id)
                    if not self.classroom_subscriptions[classroom_id]:
                        del self.classroom_subscriptions[classroom_id]
        
        print(f"[WebSocket] Client {client_id} unsubscribed from classroom {classroom_id}")

    async def send_message(self, client_id: str, message: Dict[str, Any]):
        with self._lock:
            websocket = self.active_connections.get(client_id)
        
        if websocket:
            try:
                await websocket.send_json(message)
            except Exception as e:
                print(f"[WebSocket] Error sending message to {client_id}: {e}")
                self.disconnect(client_id)

    async def broadcast_to_classroom(self, classroom_id: str, message: Dict[str, Any]):
        with self._lock:
            clients = self.classroom_subscriptions.get(classroom_id, set())
            clients = list(clients)
        
        for client_id in clients:
            await self.send_message(client_id, message)

    async def broadcast_to_all(self, message: Dict[str, Any]):
        with self._lock:
            clients = list(self.active_connections.keys())
        
        for client_id in clients:
            await self.send_message(client_id, message)

    def get_connected_clients(self) -> int:
        with self._lock:
            return len(self.active_connections)

    def get_classroom_subscribers(self, classroom_id: str) -> int:
        with self._lock:
            return len(self.classroom_subscriptions.get(classroom_id, set()))


class RealTimeDataPusher:
    def __init__(self, manager: ConnectionManager):
        self.manager = manager
        self._running = False
        self._task: Optional[asyncio.Task] = None

    async def push_environment_data(self, classroom_id: str, data: Dict[str, Any]):
        message = {
            "type": "environment",
            "classroom_id": classroom_id,
            "data": data,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.broadcast_to_classroom(classroom_id, message)

    async def push_device_status(self, classroom_id: str, device_type: str, 
                                  status: Dict[str, Any]):
        message = {
            "type": "device",
            "classroom_id": classroom_id,
            "device_type": device_type,
            "status": status,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.broadcast_to_classroom(classroom_id, message)

    async def push_facial_expression(self, classroom_id: str, 
                                      expression_data: Dict[str, Any]):
        message = {
            "type": "facial",
            "classroom_id": classroom_id,
            "data": expression_data,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.broadcast_to_classroom(classroom_id, message)

    async def push_attention_analysis(self, classroom_id: str, 
                                       analysis: Dict[str, Any]):
        message = {
            "type": "attention",
            "classroom_id": classroom_id,
            "analysis": analysis,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.broadcast_to_classroom(classroom_id, message)

    async def push_recommendation(self, student_id: str, client_id: str,
                                    recommendation: Dict[str, Any]):
        message = {
            "type": "recommendation",
            "student_id": student_id,
            "recommendation": recommendation,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.send_message(client_id, message)

    async def push_decision_log(self, classroom_id: str, log: Dict[str, Any]):
        message = {
            "type": "decision_log",
            "classroom_id": classroom_id,
            "log": log,
            "timestamp": datetime.now().isoformat()
        }
        await self.manager.broadcast_to_classroom(classroom_id, message)


manager = ConnectionManager()
data_pusher = RealTimeDataPusher(manager)


def get_connection_manager() -> ConnectionManager:
    return manager


def get_data_pusher() -> RealTimeDataPusher:
    return data_pusher
