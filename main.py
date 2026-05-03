import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Dict, Any, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.config import settings
from app.mqtt_client import get_mqtt_client
from app.websocket_manager import get_connection_manager, get_data_pusher
from app.decision_engine import get_decision_engine
from app.recommendation_engine import get_recommendation_engine, initialize_sample_data


@asynccontextmanager
async def lifespan(app: FastAPI):
    mqtt_client = get_mqtt_client()
    mqtt_client.connect()
    
    decision_engine = get_decision_engine()
    decision_task = asyncio.create_task(decision_engine.start())
    
    def on_mqtt_message(topic: str, payload: str):
        try:
            parts = topic.split("/")
            if len(parts) >= 4:
                classroom_id = parts[1]
                data_type = parts[3]
                
                data = json.loads(payload)
                
                decision_engine = get_decision_engine()
                
                if data_type == "temperature" and "value" in data:
                    decision_engine.update_environment_data(
                        classroom_id, "temperature", data["value"]
                    )
                    asyncio.create_task(
                        get_data_pusher().push_environment_data(
                            classroom_id, {"temperature": data["value"]}
                        )
                    )
                elif data_type == "humidity" and "value" in data:
                    decision_engine.update_environment_data(
                        classroom_id, "humidity", data["value"]
                    )
                    asyncio.create_task(
                        get_data_pusher().push_environment_data(
                            classroom_id, {"humidity": data["value"]}
                        )
                    )
                elif data_type == "co2" and "value" in data:
                    decision_engine.update_environment_data(
                        classroom_id, "co2", data["value"]
                    )
                    asyncio.create_task(
                        get_data_pusher().push_environment_data(
                            classroom_id, {"co2_level": data["value"]}
                        )
                    )
                elif data_type == "light" and "value" in data:
                    decision_engine.update_environment_data(
                        classroom_id, "light", data["value"]
                    )
                    asyncio.create_task(
                        get_data_pusher().push_environment_data(
                            classroom_id, {"light_level": data["value"]}
                        )
                    )
                elif data_type == "facial":
                    expressions = data.get("expressions", {})
                    attention = data.get("attention_score")
                    decision_engine.update_facial_expression(
                        classroom_id, expressions, attention
                    )
                    asyncio.create_task(
                        get_data_pusher().push_facial_expression(classroom_id, data)
                    )
        except Exception as e:
            print(f"[MQTT Handler] Error processing message: {e}")
    
    mqtt_client.register_callback("main_handler", on_mqtt_message)
    
    initialize_sample_data()
    
    print(f"[Server] {settings.app_name} v{settings.app_version} starting...")
    
    yield
    
    mqtt_client.unregister_callback("main_handler")
    mqtt_client.disconnect()
    
    get_decision_engine().stop()
    decision_task.cancel()
    
    print(f"[Server] {settings.app_name} stopped")


app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class DeviceCommand(BaseModel):
    classroom_id: str
    device_type: str
    action: str
    parameters: Optional[Dict[str, Any]] = None


class EnvironmentThresholds(BaseModel):
    temperature_min: Optional[float] = None
    temperature_max: Optional[float] = None
    humidity_min: Optional[float] = None
    humidity_max: Optional[float] = None
    co2_max: Optional[float] = None
    light_optimal: Optional[float] = None


@app.get("/")
async def root():
    return {
        "name": settings.app_name,
        "version": settings.app_version,
        "status": "running",
        "timestamp": datetime.now().isoformat()
    }


@app.get("/health")
async def health_check():
    mqtt_status = "connected" if get_mqtt_client().connected else "disconnected"
    decision_engine = get_decision_engine()
    
    return {
        "status": "healthy",
        "mqtt": mqtt_status,
        "connected_clients": get_connection_manager().get_connected_clients(),
        "timestamp": datetime.now().isoformat()
    }


@app.get("/classroom/{classroom_id}/status")
async def get_classroom_status(classroom_id: str):
    decision_engine = get_decision_engine()
    summary = decision_engine.get_classroom_summary(classroom_id)
    
    if "error" in summary:
        raise HTTPException(status_code=404, detail=summary["error"])
    
    return summary


@app.get("/classroom/{classroom_id}/decisions")
async def get_recent_decisions(classroom_id: str, limit: int = 50):
    decision_engine = get_decision_engine()
    decisions = decision_engine.get_recent_decisions(classroom_id, limit)
    
    return {
        "classroom_id": classroom_id,
        "count": len(decisions),
        "decisions": [
            {
                "timestamp": d.timestamp.isoformat(),
                "decision_type": d.decision_type,
                "action": d.action,
                "reason": d.reason,
                "parameters": d.parameters,
                "priority": d.priority.value
            }
            for d in decisions
        ]
    }


@app.post("/device/control")
async def control_device(command: DeviceCommand):
    mqtt_client = get_mqtt_client()
    decision_engine = get_decision_engine()
    
    success = mqtt_client.send_device_command(
        command.classroom_id,
        command.device_type,
        command.action,
        command.parameters
    )
    
    if success:
        decision_engine.update_device_status(
            command.classroom_id,
            command.device_type,
            "on" if command.action in ["on", "turn_on", "boost"] else "off",
            command.parameters
        )
        
        await get_data_pusher().push_device_status(
            command.classroom_id,
            command.device_type,
            {"status": command.action, "parameters": command.parameters or {}}
        )
        
        return {"status": "success", "message": "Command sent"}
    else:
        raise HTTPException(status_code=500, detail="Failed to send command")


@app.post("/classroom/{classroom_id}/initialize")
async def initialize_classroom(classroom_id: str):
    decision_engine = get_decision_engine()
    decision_engine.initialize_classroom(classroom_id)
    
    return {
        "status": "success",
        "message": f"Classroom {classroom_id} initialized",
        "classroom_id": classroom_id
    }


@app.get("/settings/thresholds")
async def get_thresholds():
    return {
        "temperature": {
            "min": settings.temperature_min,
            "max": settings.temperature_max
        },
        "humidity": {
            "min": settings.humidity_min,
            "max": settings.humidity_max
        },
        "co2": {
            "max": settings.co2_max
        },
        "light": {
            "optimal": settings.light_optimal
        }
    }


@app.put("/settings/thresholds")
async def update_thresholds(thresholds: EnvironmentThresholds):
    updated = []
    
    if thresholds.temperature_min is not None:
        settings.temperature_min = thresholds.temperature_min
        updated.append("temperature_min")
    
    if thresholds.temperature_max is not None:
        settings.temperature_max = thresholds.temperature_max
        updated.append("temperature_max")
    
    if thresholds.humidity_min is not None:
        settings.humidity_min = thresholds.humidity_min
        updated.append("humidity_min")
    
    if thresholds.humidity_max is not None:
        settings.humidity_max = thresholds.humidity_max
        updated.append("humidity_max")
    
    if thresholds.co2_max is not None:
        settings.co2_max = thresholds.co2_max
        updated.append("co2_max")
    
    if thresholds.light_optimal is not None:
        settings.light_optimal = thresholds.light_optimal
        updated.append("light_optimal")
    
    return {
        "status": "success",
        "message": f"Updated: {', '.join(updated)}" if updated else "No changes"
    }


@app.post("/simulate/sensor")
async def simulate_sensor_data(classroom_id: str, sensor_type: str, value: float):
    decision_engine = get_decision_engine()
    data_pusher = get_data_pusher()
    
    valid_types = ["temperature", "humidity", "co2", "light"]
    if sensor_type not in valid_types:
        raise HTTPException(
            status_code=400, 
            detail=f"Invalid sensor type. Must be one of: {valid_types}"
        )
    
    decision_engine.update_environment_data(classroom_id, sensor_type, value)
    
    await data_pusher.push_environment_data(classroom_id, {sensor_type: value})
    
    return {
        "status": "success",
        "message": f"Simulated {sensor_type} data: {value}",
        "classroom_id": classroom_id,
        "sensor_type": sensor_type,
        "value": value
    }


@app.get("/student/{student_id}/insights")
async def get_student_insights(student_id: str):
    engine = get_recommendation_engine()
    insights = engine.get_student_insights(student_id)
    
    if "error" in insights:
        raise HTTPException(status_code=404, detail=insights["error"])
    
    return insights


@app.get("/student/{student_id}/recommendations")
async def get_recommendations(student_id: str, method: str = "hybrid"):
    engine = get_recommendation_engine()
    
    if method == "user_based":
        recs = engine.user_based_recommendation(student_id)
    elif method == "item_based":
        recs = engine.item_based_recommendation(student_id)
    else:
        recs = engine.hybrid_recommendation(student_id)
    
    personalized = engine.personalize_recommendations(student_id, recs)
    
    return {
        "student_id": student_id,
        "method": method,
        "count": len(personalized),
        "recommendations": personalized
    }


@app.get("/student/{student_id}/learning-path")
async def get_learning_path(student_id: str, subject: str, topic: str = None):
    engine = get_recommendation_engine()
    path = engine.generate_learning_path(student_id, subject, topic)
    
    if "error" in path:
        raise HTTPException(status_code=404, detail=path["error"])
    
    return path


@app.get("/resource/{resource_id}/similar")
async def get_similar_resources(resource_id: str, limit: int = 10):
    engine = get_recommendation_engine()
    similar = engine.get_similar_items(resource_id, limit)
    
    resources = []
    for rid, score in similar:
        resource = engine.resources.get(rid)
        if resource:
            resources.append({
                "resource_id": rid,
                "title": resource.title,
                "type": resource.resource_type.value,
                "subject": resource.subject,
                "topic": resource.topic,
                "difficulty": resource.difficulty.value,
                "similarity_score": score
            })
    
    return {
        "resource_id": resource_id,
        "similar_count": len(resources),
        "similar_resources": resources
    }


@app.get("/student/{student_id}/similar-students")
async def get_similar_students(student_id: str, limit: int = 5):
    engine = get_recommendation_engine()
    similar = engine.get_similar_users(student_id, limit)
    
    students = []
    for sid, score in similar:
        student = engine.students.get(sid)
        if student:
            students.append({
                "student_id": sid,
                "name": student.name,
                "similarity_score": score,
                "subjects": student.subjects
            })
    
    return {
        "student_id": student_id,
        "similar_count": len(students),
        "similar_students": students
    }


@app.websocket("/ws/{client_id}")
async def websocket_endpoint(websocket: WebSocket, client_id: str):
    manager = get_connection_manager()
    await manager.connect(websocket, client_id)
    
    try:
        while True:
            data = await websocket.receive_text()
            try:
                message = json.loads(data)
                action = message.get("action")
                
                if action == "subscribe":
                    classroom_id = message.get("classroom_id")
                    if classroom_id:
                        await manager.subscribe_to_classroom(client_id, classroom_id)
                
                elif action == "unsubscribe":
                    classroom_id = message.get("classroom_id")
                    if classroom_id:
                        await manager.unsubscribe_from_classroom(client_id, classroom_id)
                
                elif action == "ping":
                    await manager.send_message(client_id, {
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    })
                
            except json.JSONDecodeError:
                await manager.send_message(client_id, {
                    "type": "error",
                    "message": "Invalid JSON format"
                })
                
    except WebSocketDisconnect:
        manager.disconnect(client_id)
    except Exception as e:
        print(f"[WebSocket] Error: {e}")
        manager.disconnect(client_id)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.debug
    )
