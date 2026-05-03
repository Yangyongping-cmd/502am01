import json
import threading
from typing import Dict, Any, Optional, List, Set
from datetime import datetime
from contextlib import contextmanager
from collections import defaultdict

try:
    import redis
    from redis import Redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False

from app.config import settings


class RedisManager:
    def __init__(self):
        self._client: Optional[Redis] = None
        self._pool = None
        self._connected = False
        self._lock = threading.Lock()
        
        self._in_memory_fallback: Dict[str, Any] = {
            "student_profile": {},
            "user_item_matrix": defaultdict(dict),
            "item_similarity": defaultdict(dict),
            "user_similarity": defaultdict(dict),
            "classroom_state": {},
            "device_state": defaultdict(dict),
            "interaction": [],
        }

    def _get_connection_params(self) -> Dict[str, Any]:
        params = {
            "host": settings.redis_host,
            "port": settings.redis_port,
            "db": settings.redis_db,
            "decode_responses": settings.redis_decode_responses,
            "socket_connect_timeout": settings.redis_socket_connect_timeout,
            "socket_timeout": settings.redis_socket_timeout,
        }
        
        if settings.redis_password:
            params["password"] = settings.redis_password
        
        return params

    def connect(self) -> bool:
        if not settings.use_redis:
            print("[Redis] Redis disabled in config. Using in-memory fallback.")
            return False
        
        if not HAS_REDIS:
            print("[Redis] redis-py not installed. Using in-memory fallback.")
            return False
        
        with self._lock:
            try:
                self._pool = redis.ConnectionPool(**self._get_connection_params())
                self._client = redis.Redis(connection_pool=self._pool)
                
                self._client.ping()
                
                self._connected = True
                print(f"[Redis] Connected to {settings.redis_host}:{settings.redis_port}")
                return True
                
            except Exception as e:
                print(f"[Redis] Connection failed: {e}")
                print("[Redis] Using in-memory fallback.")
                return False

    @contextmanager
    def _get_client(self):
        if self._connected and self._client:
            yield self._client
        else:
            yield None

    def _key(self, prefix_type: str, key: str = "") -> str:
        prefixes = settings.get_redis_prefixes()
        prefix = prefixes.get(prefix_type, f"{prefix_type}:")
        return f"{prefix}{key}"

    def _serialize(self, data: Any) -> str:
        if isinstance(data, (dict, list, tuple)):
            return json.dumps(data, ensure_ascii=False, default=str)
        return str(data)

    def _deserialize(self, data: str) -> Any:
        try:
            return json.loads(data)
        except (json.JSONDecodeError, TypeError):
            return data

    def save_student_profile(self, student_id: str, profile: Dict[str, Any]) -> bool:
        key = self._key("student_profile", student_id)
        
        with self._get_client() as client:
            if client:
                try:
                    profile["_last_updated"] = datetime.utcnow().isoformat()
                    client.set(key, self._serialize(profile))
                    return True
                except Exception as e:
                    print(f"[Redis] Save student profile error: {e}")
                    return False
            else:
                with self._lock:
                    profile["_last_updated"] = datetime.utcnow().isoformat()
                    self._in_memory_fallback["student_profile"][student_id] = profile.copy()
                    return True

    def get_student_profile(self, student_id: str) -> Optional[Dict[str, Any]]:
        key = self._key("student_profile", student_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.get(key)
                    if data:
                        return self._deserialize(data)
                    return None
                except Exception as e:
                    print(f"[Redis] Get student profile error: {e}")
                    return None
            else:
                with self._lock:
                    return self._in_memory_fallback["student_profile"].get(student_id)

    def get_all_student_profiles(self) -> Dict[str, Dict[str, Any]]:
        with self._get_client() as client:
            if client:
                try:
                    prefix = self._key("student_profile", "")
                    keys = client.keys(f"{prefix}*")
                    profiles = {}
                    
                    for key in keys:
                        data = client.get(key)
                        if data:
                            student_id = key[len(prefix):]
                            profiles[student_id] = self._deserialize(data)
                    
                    return profiles
                except Exception as e:
                    print(f"[Redis] Get all student profiles error: {e}")
                    return {}
            else:
                with self._lock:
                    return self._in_memory_fallback["student_profile"].copy()

    def update_user_item_matrix(self, student_id: str, resource_id: str, rating: float) -> bool:
        key = self._key("user_item_matrix", student_id)
        
        with self._get_client() as client:
            if client:
                try:
                    client.hset(key, resource_id, str(rating))
                    return True
                except Exception as e:
                    print(f"[Redis] Update user-item matrix error: {e}")
                    return False
            else:
                with self._lock:
                    self._in_memory_fallback["user_item_matrix"][student_id][resource_id] = rating
                    return True

    def get_user_item_matrix(self, student_id: str) -> Dict[str, float]:
        key = self._key("user_item_matrix", student_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.hgetall(key)
                    return {k: float(v) for k, v in data.items()}
                except Exception as e:
                    print(f"[Redis] Get user-item matrix error: {e}")
                    return {}
            else:
                with self._lock:
                    return self._in_memory_fallback["user_item_matrix"].get(student_id, {}).copy()

    def get_all_user_item_matrices(self) -> Dict[str, Dict[str, float]]:
        with self._get_client() as client:
            if client:
                try:
                    prefix = self._key("user_item_matrix", "")
                    keys = client.keys(f"{prefix}*")
                    matrices = {}
                    
                    for key in keys:
                        data = client.hgetall(key)
                        student_id = key[len(prefix):]
                        matrices[student_id] = {k: float(v) for k, v in data.items()}
                    
                    return matrices
                except Exception as e:
                    print(f"[Redis] Get all user-item matrices error: {e}")
                    return {}
            else:
                with self._lock:
                    return {
                        k: v.copy() 
                        for k, v in self._in_memory_fallback["user_item_matrix"].items()
                    }

    def update_item_similarity(self, resource_id_1: str, resource_id_2: str, similarity: float) -> bool:
        key = self._key("item_similarity", resource_id_1)
        
        with self._get_client() as client:
            if client:
                try:
                    client.hset(key, resource_id_2, str(similarity))
                    return True
                except Exception as e:
                    print(f"[Redis] Update item similarity error: {e}")
                    return False
            else:
                with self._lock:
                    self._in_memory_fallback["item_similarity"][resource_id_1][resource_id_2] = similarity
                    return True

    def get_item_similarity(self, resource_id: str) -> Dict[str, float]:
        key = self._key("item_similarity", resource_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.hgetall(key)
                    return {k: float(v) for k, v in data.items()}
                except Exception as e:
                    print(f"[Redis] Get item similarity error: {e}")
                    return {}
            else:
                with self._lock:
                    return self._in_memory_fallback["item_similarity"].get(resource_id, {}).copy()

    def get_all_item_similarities(self) -> Dict[str, Dict[str, float]]:
        with self._get_client() as client:
            if client:
                try:
                    prefix = self._key("item_similarity", "")
                    keys = client.keys(f"{prefix}*")
                    similarities = {}
                    
                    for key in keys:
                        data = client.hgetall(key)
                        resource_id = key[len(prefix):]
                        similarities[resource_id] = {k: float(v) for k, v in data.items()}
                    
                    return similarities
                except Exception as e:
                    print(f"[Redis] Get all item similarities error: {e}")
                    return {}
            else:
                with self._lock:
                    return {
                        k: v.copy() 
                        for k, v in self._in_memory_fallback["item_similarity"].items()
                    }

    def update_user_similarity(self, student_id_1: str, student_id_2: str, similarity: float) -> bool:
        key = self._key("user_similarity", student_id_1)
        
        with self._get_client() as client:
            if client:
                try:
                    client.hset(key, student_id_2, str(similarity))
                    return True
                except Exception as e:
                    print(f"[Redis] Update user similarity error: {e}")
                    return False
            else:
                with self._lock:
                    self._in_memory_fallback["user_similarity"][student_id_1][student_id_2] = similarity
                    return True

    def get_user_similarity(self, student_id: str) -> Dict[str, float]:
        key = self._key("user_similarity", student_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.hgetall(key)
                    return {k: float(v) for k, v in data.items()}
                except Exception as e:
                    print(f"[Redis] Get user similarity error: {e}")
                    return {}
            else:
                with self._lock:
                    return self._in_memory_fallback["user_similarity"].get(student_id, {}).copy()

    def get_all_user_similarities(self) -> Dict[str, Dict[str, float]]:
        with self._get_client() as client:
            if client:
                try:
                    prefix = self._key("user_similarity", "")
                    keys = client.keys(f"{prefix}*")
                    similarities = {}
                    
                    for key in keys:
                        data = client.hgetall(key)
                        student_id = key[len(prefix):]
                        similarities[student_id] = {k: float(v) for k, v in data.items()}
                    
                    return similarities
                except Exception as e:
                    print(f"[Redis] Get all user similarities error: {e}")
                    return {}
            else:
                with self._lock:
                    return {
                        k: v.copy() 
                        for k, v in self._in_memory_fallback["user_similarity"].items()
                    }

    def save_classroom_state(self, classroom_id: str, state: Dict[str, Any]) -> bool:
        key = self._key("classroom_state", classroom_id)
        
        with self._get_client() as client:
            if client:
                try:
                    state["_last_updated"] = datetime.utcnow().isoformat()
                    client.set(key, self._serialize(state))
                    return True
                except Exception as e:
                    print(f"[Redis] Save classroom state error: {e}")
                    return False
            else:
                with self._lock:
                    state["_last_updated"] = datetime.utcnow().isoformat()
                    self._in_memory_fallback["classroom_state"][classroom_id] = state.copy()
                    return True

    def get_classroom_state(self, classroom_id: str) -> Optional[Dict[str, Any]]:
        key = self._key("classroom_state", classroom_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.get(key)
                    if data:
                        return self._deserialize(data)
                    return None
                except Exception as e:
                    print(f"[Redis] Get classroom state error: {e}")
                    return None
            else:
                with self._lock:
                    return self._in_memory_fallback["classroom_state"].get(classroom_id)

    def update_device_state(self, classroom_id: str, device_type: str, 
                            state: Dict[str, Any]) -> bool:
        key = self._key("device_state", classroom_id)
        
        with self._get_client() as client:
            if client:
                try:
                    state["_last_updated"] = datetime.utcnow().isoformat()
                    client.hset(key, device_type, self._serialize(state))
                    return True
                except Exception as e:
                    print(f"[Redis] Update device state error: {e}")
                    return False
            else:
                with self._lock:
                    state["_last_updated"] = datetime.utcnow().isoformat()
                    self._in_memory_fallback["device_state"][classroom_id][device_type] = state.copy()
                    return True

    def get_device_state(self, classroom_id: str) -> Dict[str, Dict[str, Any]]:
        key = self._key("device_state", classroom_id)
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.hgetall(key)
                    return {k: self._deserialize(v) for k, v in data.items()}
                except Exception as e:
                    print(f"[Redis] Get device state error: {e}")
                    return {}
            else:
                with self._lock:
                    return {
                        k: v.copy() 
                        for k, v in self._in_memory_fallback["device_state"].get(classroom_id, {}).items()
                    }

    def add_interaction(self, interaction: Dict[str, Any]) -> bool:
        key = self._key("interaction", "")
        
        with self._get_client() as client:
            if client:
                try:
                    interaction["_timestamp"] = datetime.utcnow().isoformat()
                    client.rpush(key, self._serialize(interaction))
                    return True
                except Exception as e:
                    print(f"[Redis] Add interaction error: {e}")
                    return False
            else:
                with self._lock:
                    interaction["_timestamp"] = datetime.utcnow().isoformat()
                    self._in_memory_fallback["interaction"].append(interaction.copy())
                    return True

    def get_interactions(self, limit: int = 100) -> List[Dict[str, Any]]:
        key = self._key("interaction", "")
        
        with self._get_client() as client:
            if client:
                try:
                    data = client.lrange(key, -limit, -1)
                    return [self._deserialize(item) for item in data]
                except Exception as e:
                    print(f"[Redis] Get interactions error: {e}")
                    return []
            else:
                with self._lock:
                    return self._in_memory_fallback["interaction"][-limit:].copy()

    def delete_key(self, key_type: str, key: str) -> bool:
        full_key = self._key(key_type, key)
        
        with self._get_client() as client:
            if client:
                try:
                    client.delete(full_key)
                    return True
                except Exception as e:
                    print(f"[Redis] Delete key error: {e}")
                    return False
            else:
                with self._lock:
                    if key_type in self._in_memory_fallback:
                        if isinstance(self._in_memory_fallback[key_type], dict):
                            if key in self._in_memory_fallback[key_type]:
                                del self._in_memory_fallback[key_type][key]
                                return True
                        elif isinstance(self._in_memory_fallback[key_type], list):
                            self._in_memory_fallback[key_type].clear()
                            return True
                    return False

    def flush_all(self) -> bool:
        with self._get_client() as client:
            if client:
                try:
                    client.flushdb()
                    return True
                except Exception as e:
                    print(f"[Redis] Flush error: {e}")
                    return False
            else:
                with self._lock:
                    self._in_memory_fallback = {
                        "student_profile": {},
                        "user_item_matrix": defaultdict(dict),
                        "item_similarity": defaultdict(dict),
                        "user_similarity": defaultdict(dict),
                        "classroom_state": {},
                        "device_state": defaultdict(dict),
                        "interaction": [],
                    }
                    return True

    def is_connected(self) -> bool:
        return self._connected

    def disconnect(self):
        if self._client:
            try:
                self._client.close()
            except:
                pass
        
        if self._pool:
            try:
                self._pool.disconnect()
            except:
                pass
        
        self._client = None
        self._pool = None
        self._connected = False
        print("[Redis] Disconnected")


redis_manager = RedisManager()


def get_redis_manager() -> RedisManager:
    return redis_manager
