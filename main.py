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

if settings.use_distributed_architecture:
    from app.distributed_decision_engine import get_distributed_decision_engine
    from app.distributed_recommendation_engine import get_distributed_recommendation_engine, initialize_sample_data as initialize_distributed_sample_data
    from app.kafka_manager import get_kafka_manager
    from app.redis_manager import get_redis_manager
    from app.attention_analyzer import get_attention_analyzer
else:
    from app.decision_engine import get_decision_engine
    from app.recommendation_engine import get_recommendation_engine, initialize_sample_data


@asynccontextmanager
async def lifespan(app: FastAPI):
    mqtt_client = get_mqtt_client()
    mqtt_client.connect()
    
    if settings.use_distributed_architecture:
        kafka_manager = get_kafka_manager()
        kafka_connected = kafka_manager.connect()
        
        redis_manager = get_redis_manager()
        redis_connected = redis_manager.connect()
        
        attention_analyzer = get_attention_analyzer()
        attention_analyzer.start()
        
        decision_engine = get_distributed_decision_engine()
        initialize_distributed_sample_data()
        
        recommendation_engine = get_distributed_recommendation_engine()
        
    else:
        decision_engine = get_decision_engine()
        initialize_sample_data()
        recommendation_engine = get_recommendation_engine()
    
    decision_task = asyncio.create_task(decision_engine.start())
    
    def on_mqtt_message(topic: str, payload: str):
        try:
            parts = topic.split("/")
            if len(parts) >= 4:
                classroom_id = parts[1]
                data_type = parts[3]
                
                data = json.loads(payload)
                
                if settings.use_distributed_architecture:
                    decision_engine = get_distributed_decision_engine()
                else:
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
                    student_id = data.get("student_id")
                    
                    decision_engine.update_facial_expression(
                        classroom_id, expressions, attention, student_id
                    )
                    asyncio.create_task(
                        get_data_pusher().push_facial_expression(classroom_id, data)
                    )
        except Exception as e:
            print(f"[MQTT Handler] Error processing message: {e}")
    
    mqtt_client.register_callback("main_handler", on_mqtt_message)
    
    print(f"[Server] {settings.app_name} v{settings.app_version} starting...")
    print(f"[Server] Distributed Architecture: {settings.use_distributed_architecture}")
    if settings.use_distributed_architecture:
        print(f"[Server] Kafka Enabled: {settings.use_kafka}")
        print(f"[Server] Redis Enabled: {settings.use_redis}")
        print(f"[Server] Flink/Python Streaming: {settings.use_flink}")
    
    yield
    
    mqtt_client.unregister_callback("main_handler")
    mqtt_client.disconnect()
    
    decision_engine.stop()
    decision_task.cancel()
    
    if settings.use_distributed_architecture:
        attention_analyzer = get_attention_analyzer()
        attention_analyzer.stop()
        
        kafka_manager = get_kafka_manager()
        kafka_manager.disconnect()
        
        redis_manager = get_redis_manager()
        redis_manager.disconnect()
    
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


class KafkaMessagePublish(BaseModel):
    topic: str
    message: Dict[str, Any]
    key: Optional[str] = None


@app.get("/")
async def root():
    return {
        "name": settings.app_name,
        "version": settings.app_version,
        "status": "running",
        "distributed_architecture": settings.use_distributed_architecture,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/health")
async def health_check():
    mqtt_status = "connected" if get_mqtt_client().connected else "disconnected"
    
    health_info = {
        "status": "healthy",
        "mqtt": mqtt_status,
        "connected_clients": get_connection_manager().get_connected_clients(),
        "distributed_architecture": settings.use_distributed_architecture,
        "timestamp": datetime.now().isoformat()
    }
    
    if settings.use_distributed_architecture:
        kafka_manager = get_kafka_manager()
        redis_manager = get_redis_manager()
        
        health_info["kafka"] = "connected" if kafka_manager._producer else "disconnected"
        health_info["redis"] = "connected" if redis_manager.is_connected() else "disconnected"
    
    return health_info


@app.get("/api/architecture/status")
async def get_architecture_status():
    return {
        "distributed_architecture": settings.use_distributed_architecture,
        "components": {
            "kafka": {
                "enabled": settings.use_kafka,
                "bootstrap_servers": settings.kafka_bootstrap_servers,
                "topics": settings.get_kafka_topics()
            },
            "redis": {
                "enabled": settings.use_redis,
                "host": settings.redis_host,
                "port": settings.redis_port,
                "prefixes": settings.get_redis_prefixes()
            },
            "flink": {
                "enabled": settings.use_flink,
                "job_manager": f"{settings.flink_job_manager_host}:{settings.flink_job_manager_port}",
                "parallelism": settings.flink_parallelism
            }
        },
        "streaming": {
            "window_size_seconds": settings.stream_window_size_seconds,
            "slide_interval_seconds": settings.stream_slide_interval_seconds,
            "attention_window_minutes": settings.attention_window_minutes
        }
    }


@app.get("/classroom/{classroom_id}/status")
async def get_classroom_status(classroom_id: str):
    if settings.use_distributed_architecture:
        decision_engine = get_distributed_decision_engine()
    else:
        decision_engine = get_decision_engine()
    
    summary = decision_engine.get_classroom_summary(classroom_id)
    
    if "error" in summary:
        raise HTTPException(status_code=404, detail=summary["error"])
    
    return summary


@app.get("/classroom/{classroom_id}/decisions")
async def get_recent_decisions(classroom_id: str, limit: int = 50):
    if settings.use_distributed_architecture:
        decision_engine = get_distributed_decision_engine()
    else:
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
    
    if settings.use_distributed_architecture:
        decision_engine = get_distributed_decision_engine()
        kafka_manager = get_kafka_manager()
    else:
        decision_engine = get_decision_engine()
    
    success = mqtt_client.send_device_command(
        command.classroom_id,
        command.device_type,
        command.action,
        command.parameters
    )
    
    if success:
        if settings.use_distributed_architecture:
            from app.distributed_decision_engine import DeviceStatus as DDeviceStatus
            status = DDeviceStatus.ON if command.action in ["on", "turn_on", "boost"] else DDeviceStatus.OFF
            decision_engine._update_device_state(
                command.classroom_id,
                command.device_type,
                status,
                command.parameters
            )
            
            if kafka_manager:
                kafka_manager.produce_decision_command(
                    command.classroom_id,
                    command.device_type,
                    command.action,
                    command.parameters
                )
        else:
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
    if settings.use_distributed_architecture:
        decision_engine = get_distributed_decision_engine()
    else:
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
    if settings.use_distributed_architecture:
        decision_engine = get_distributed_decision_engine()
    else:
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
        "value": value,
        "distributed": settings.use_distributed_architecture
    }


@app.post("/api/kafka/publish")
async def publish_kafka_message(msg: KafkaMessagePublish):
    if not settings.use_kafka:
        raise HTTPException(status_code=400, detail="Kafka is not enabled")
    
    kafka_manager = get_kafka_manager()
    
    if not kafka_manager._producer:
        raise HTTPException(status_code=500, detail="Kafka producer not connected")
    
    success = kafka_manager.produce(msg.topic, msg.message, msg.key)
    
    if success:
        return {
            "status": "success",
            "message": "Message published to Kafka",
            "topic": msg.topic,
            "key": msg.key
        }
    else:
        raise HTTPException(status_code=500, detail="Failed to publish message")


@app.get("/api/redis/student/{student_id}")
async def get_redis_student_profile(student_id: str):
    if not settings.use_redis:
        raise HTTPException(status_code=400, detail="Redis is not enabled")
    
    redis_manager = get_redis_manager()
    profile = redis_manager.get_student_profile(student_id)
    
    if profile:
        return profile
    else:
        raise HTTPException(status_code=404, detail="Student profile not found in Redis")


@app.get("/api/redis/matrix/user-item/{student_id}")
async def get_redis_user_item_matrix(student_id: str):
    if not settings.use_redis:
        raise HTTPException(status_code=400, detail="Redis is not enabled")
    
    redis_manager = get_redis_manager()
    matrix = redis_manager.get_user_item_matrix(student_id)
    
    return {
        "student_id": student_id,
        "ratings": matrix
    }


@app.get("/api/attention/{classroom_id}/trend")
async def get_attention_trend(classroom_id: str, minutes: int = 30):
    if settings.use_distributed_architecture:
        analyzer = get_attention_analyzer()
        
        if analyzer:
            return {
                "classroom_id": classroom_id,
                "window_minutes": minutes,
                "analyzer_running": analyzer._running,
                "message": "Real-time attention analyzer active. Use student-specific endpoints for trends."
            }
    
    return {
        "classroom_id": classroom_id,
        "window_minutes": minutes,
        "message": "Distributed streaming not enabled. Using legacy mode."
    }


@app.get("/student/{student_id}/insights")
async def get_student_insights(student_id: str):
    if settings.use_distributed_architecture:
        engine = get_distributed_recommendation_engine()
    else:
        engine = get_recommendation_engine()
    
    insights = engine.get_student_insights(student_id)
    
    if "error" in insights:
        raise HTTPException(status_code=404, detail=insights["error"])
    
    return insights


@app.get("/student/{student_id}/recommendations")
async def get_recommendations(student_id: str, method: str = "hybrid"):
    if settings.use_distributed_architecture:
        engine = get_distributed_recommendation_engine()
    else:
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
        "recommendations": personalized,
        "distributed": settings.use_distributed_architecture
    }


@app.get("/student/{student_id}/learning-path")
async def get_learning_path(student_id: str, subject: str, topic: str = None):
    if settings.use_distributed_architecture:
        engine = get_distributed_recommendation_engine()
    else:
        engine = get_recommendation_engine()
    
    path = engine.generate_learning_path(student_id, subject, topic)
    
    if "error" in path:
        raise HTTPException(status_code=404, detail=path["error"])
    
    return path


@app.get("/resource/{resource_id}/similar")
async def get_similar_resources(resource_id: str, limit: int = 10):
    if settings.use_distributed_architecture:
        engine = get_distributed_recommendation_engine()
    else:
        engine = get_recommendation_engine()
    
    similar = engine.get_similar_items(resource_id, limit)
    
    resources = []
    for rid, score in similar:
        if settings.use_distributed_architecture:
            resource = engine._resources.get(rid)
        else:
            resource = engine.resources.get(rid)
        
        if resource:
            resources.append({
                "resource_id": rid,
                "title": resource.title,
                "type": resource.resource_type.value if hasattr(resource.resource_type, 'value') else resource.resource_type,
                "subject": resource.subject,
                "topic": resource.topic,
                "difficulty": resource.difficulty.value if hasattr(resource.difficulty, 'value') else resource.difficulty,
                "similarity_score": score
            })
    
    return {
        "resource_id": resource_id,
        "similar_count": len(resources),
        "similar_resources": resources
    }


@app.get("/student/{student_id}/similar-students")
async def get_similar_students(student_id: str, limit: int = 5):
    if settings.use_distributed_architecture:
        engine = get_distributed_recommendation_engine()
    else:
        engine = get_recommendation_engine()
    
    similar = engine.get_similar_users(student_id, limit)
    
    students = []
    for sid, score in similar:
        if settings.use_distributed_architecture:
            student = engine.get_student(sid)
        else:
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
