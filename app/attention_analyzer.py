import json
import asyncio
import threading
from typing import Dict, Any, Optional, List, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from collections import defaultdict, deque
from enum import Enum
import statistics

try:
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.functions import (
        MapFunction, ReduceFunction, WindowFunction, ProcessWindowFunction
    )
    from pyflink.datastream.window import (
        TumblingProcessingTimeWindows, SlidingProcessingTimeWindows,
        Time, CountWindow
    )
    from pyflink.common.typeinfo import Types
    from pyflink.common.serialization import SimpleStringSchema
    HAS_PYFLINK = True
except ImportError:
    HAS_PYFLINK = False

from app.config import settings
from app.kafka_manager import get_kafka_manager, KafkaMessage, MessageType


class AttentionLevel(Enum):
    VERY_LOW = 0.2
    LOW = 0.4
    MEDIUM = 0.6
    HIGH = 0.8
    VERY_HIGH = 1.0


class EmotionType(Enum):
    HAPPY = "happy"
    SAD = "sad"
    ANGRY = "angry"
    SURPRISED = "surprised"
    FEAR = "fear"
    DISGUST = "disgust"
    NEUTRAL = "neutral"


@dataclass
class AttentionSnapshot:
    student_id: str
    classroom_id: str
    attention_score: float
    expressions: Dict[str, float]
    timestamp: datetime
    window_start: Optional[datetime] = None
    window_end: Optional[datetime] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "student_id": self.student_id,
            "classroom_id": self.classroom_id,
            "attention_score": self.attention_score,
            "expressions": self.expressions,
            "timestamp": self.timestamp.isoformat(),
            "window_start": self.window_start.isoformat() if self.window_start else None,
            "window_end": self.window_end.isoformat() if self.window_end else None,
        }


@dataclass
class AttentionAggregation:
    classroom_id: str
    window_start: datetime
    window_end: datetime
    avg_attention: float
    min_attention: float
    max_attention: float
    attention_distribution: Dict[str, int]
    emotion_distribution: Dict[str, int]
    low_attention_students: List[str]
    total_students: int
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "classroom_id": self.classroom_id,
            "window_start": self.window_start.isoformat(),
            "window_end": self.window_end.isoformat(),
            "avg_attention": self.avg_attention,
            "min_attention": self.min_attention,
            "max_attention": self.max_attention,
            "attention_distribution": self.attention_distribution,
            "emotion_distribution": self.emotion_distribution,
            "low_attention_students": self.low_attention_students,
            "total_students": self.total_students,
        }


class RealTimeAttentionAnalyzer:
    def __init__(self):
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._lock = threading.Lock()
        
        self._student_buffers: Dict[str, deque] = defaultdict(
            lambda: deque(maxlen=100)
        )
        self._classroom_aggregations: Dict[str, deque] = defaultdict(
            lambda: deque(maxlen=50)
        )
        self._classroom_windows: Dict[str, datetime] = {}
        
        self._alert_callbacks: List = []
        self._kafka_manager = get_kafka_manager()

    def _calculate_attention_from_expressions(self, expressions: Dict[str, float]) -> float:
        if not expressions:
            return 0.5
        
        attention_weights = {
            EmotionType.NEUTRAL.value: 0.6,
            EmotionType.HAPPY.value: 0.7,
            EmotionType.SURPRISED.value: 0.5,
            EmotionType.SAD.value: 0.3,
            EmotionType.ANGRY.value: 0.2,
            EmotionType.FEAR.value: 0.3,
            EmotionType.DISGUST.value: 0.25,
        }
        
        weighted_sum = 0.0
        total_weight = 0.0
        
        for emotion, probability in expressions.items():
            if probability > 0:
                weight = attention_weights.get(emotion, 0.5)
                weighted_sum += weight * probability
                total_weight += probability
        
        if total_weight > 0:
            return min(1.0, max(0.0, weighted_sum / total_weight))
        
        return 0.5

    def _classify_attention_level(self, score: float) -> str:
        if score < AttentionLevel.VERY_LOW.value:
            return "very_low"
        elif score < AttentionLevel.LOW.value:
            return "low"
        elif score < AttentionLevel.MEDIUM.value:
            return "medium"
        elif score < AttentionLevel.HIGH.value:
            return "high"
        else:
            return "very_high"

    def _get_dominant_emotion(self, expressions: Dict[str, float]) -> Optional[str]:
        if not expressions:
            return None
        
        max_prob = -1
        dominant = None
        
        for emotion, prob in expressions.items():
            if prob > max_prob:
                max_prob = prob
                dominant = emotion
        
        return dominant

    def process_facial_expression(self, message: Dict[str, Any]) -> AttentionSnapshot:
        payload = message.get("payload", {})
        student_id = payload.get("student_id", "unknown")
        classroom_id = message.get("classroom_id", "unknown")
        expressions = payload.get("expressions", {})
        explicit_attention = payload.get("attention_score")
        
        if explicit_attention is not None:
            attention_score = explicit_attention
        else:
            attention_score = self._calculate_attention_from_expressions(expressions)
        
        snapshot = AttentionSnapshot(
            student_id=student_id,
            classroom_id=classroom_id,
            attention_score=attention_score,
            expressions=expressions,
            timestamp=datetime.now()
        )
        
        with self._lock:
            self._student_buffers[student_id].append(snapshot)
        
        return snapshot

    def aggregate_classroom_attention(self, classroom_id: str,
                                       window_minutes: int = None) -> Optional[AttentionAggregation]:
        if window_minutes is None:
            window_minutes = settings.attention_window_minutes
        
        now = datetime.now()
        window_start = now - timedelta(minutes=window_minutes)
        
        student_scores: Dict[str, List[float]] = defaultdict(list)
        student_expressions: Dict[str, List[str]] = defaultdict(list)
        
        with self._lock:
            for student_id, snapshots in self._student_buffers.items():
                for snapshot in snapshots:
                    if (snapshot.classroom_id == classroom_id and 
                        snapshot.timestamp >= window_start):
                        student_scores[student_id].append(snapshot.attention_score)
                        dominant = self._get_dominant_emotion(snapshot.expressions)
                        if dominant:
                            student_expressions[student_id].append(dominant)
        
        if not student_scores:
            return None
        
        all_scores: List[float] = []
        attention_distribution: Dict[str, int] = defaultdict(int)
        emotion_distribution: Dict[str, int] = defaultdict(int)
        low_attention_students: List[str] = []
        
        for student_id, scores in student_scores.items():
            avg_score = statistics.mean(scores)
            all_scores.append(avg_score)
            
            level = self._classify_attention_level(avg_score)
            attention_distribution[level] += 1
            
            if avg_score < AttentionLevel.LOW.value:
                low_attention_students.append(student_id)
            
            if student_id in student_expressions:
                exprs = student_expressions[student_id]
                if exprs:
                    from collections import Counter
                    dominant = Counter(exprs).most_common(1)[0][0]
                    emotion_distribution[dominant] += 1
        
        aggregation = AttentionAggregation(
            classroom_id=classroom_id,
            window_start=window_start,
            window_end=now,
            avg_attention=statistics.mean(all_scores) if all_scores else 0.5,
            min_attention=min(all_scores) if all_scores else 0.0,
            max_attention=max(all_scores) if all_scores else 1.0,
            attention_distribution=dict(attention_distribution),
            emotion_distribution=dict(emotion_distribution),
            low_attention_students=low_attention_students,
            total_students=len(student_scores)
        )
        
        with self._lock:
            self._classroom_aggregations[classroom_id].append(aggregation)
        
        return aggregation

    def get_student_attention_trend(self, student_id: str,
                                      minutes: int = 30) -> Dict[str, Any]:
        now = datetime.now()
        start_time = now - timedelta(minutes=minutes)
        
        with self._lock:
            snapshots = [
                s for s in self._student_buffers.get(student_id, [])
                if s.timestamp >= start_time
            ]
        
        if not snapshots:
            return {
                "student_id": student_id,
                "has_data": False,
                "message": "No attention data available"
            }
        
        scores = [s.attention_score for s in snapshots]
        timestamps = [s.timestamp.isoformat() for s in snapshots]
        
        return {
            "student_id": student_id,
            "has_data": True,
            "count": len(snapshots),
            "time_range": {
                "start": start_time.isoformat(),
                "end": now.isoformat()
            },
            "trend": {
                "scores": scores,
                "timestamps": timestamps,
                "avg": statistics.mean(scores),
                "min": min(scores),
                "max": max(scores),
                "trend_direction": (
                    "improving" if scores[-1] > scores[0] else 
                    "declining" if scores[-1] < scores[0] else "stable"
                )
            }
        }

    def register_alert_callback(self, callback):
        with self._lock:
            self._alert_callbacks.append(callback)

    def _check_alerts(self, aggregation: AttentionAggregation):
        if aggregation.avg_attention < AttentionLevel.LOW.value:
            alert = {
                "type": "low_attention_classroom",
                "classroom_id": aggregation.classroom_id,
                "avg_attention": aggregation.avg_attention,
                "low_attention_students": aggregation.low_attention_students,
                "timestamp": datetime.now().isoformat()
            }
            
            for callback in self._alert_callbacks:
                try:
                    callback(alert)
                except Exception as e:
                    print(f"[AttentionAnalyzer] Alert callback error: {e}")

    async def _analysis_loop(self):
        print("[AttentionAnalyzer] Starting real-time analysis loop...")
        
        while self._running:
            try:
                now = datetime.now()
                
                for classroom_id in list(self._classroom_windows.keys()):
                    last_agg = self._classroom_windows[classroom_id]
                    
                    if (now - last_agg).total_seconds() >= settings.stream_slide_interval_seconds:
                        aggregation = self.aggregate_classroom_attention(classroom_id)
                        
                        if aggregation:
                            self._check_alerts(aggregation)
                            
                            if self._kafka_manager:
                                self._kafka_manager.produce_attention_analysis(
                                    classroom_id,
                                    aggregation.to_dict()
                                )
                            
                            print(f"[AttentionAnalyzer] Aggregated {classroom_id}: "
                                  f"avg={aggregation.avg_attention:.2f}, "
                                  f"low_students={len(aggregation.low_attention_students)}")
                        
                        self._classroom_windows[classroom_id] = now
                
                await asyncio.sleep(1)
                
            except Exception as e:
                print(f"[AttentionAnalyzer] Analysis loop error: {e}")
                await asyncio.sleep(1)

    def start(self):
        if self._running:
            return
        
        self._running = True
        
        def on_facial_message(message: Dict[str, Any]):
            try:
                snapshot = self.process_facial_expression(message)
                
                classroom_id = snapshot.classroom_id
                if classroom_id not in self._classroom_windows:
                    self._classroom_windows[classroom_id] = datetime.now()
                
                print(f"[AttentionAnalyzer] Processed {snapshot.student_id}: "
                      f"attention={snapshot.attention_score:.2f}")
                      
            except Exception as e:
                print(f"[AttentionAnalyzer] Message processing error: {e}")
        
        if self._kafka_manager:
            self._kafka_manager.register_handler(
                settings.kafka_topic_facial_expression,
                on_facial_message
            )
        
        self._task = asyncio.create_task(self._analysis_loop())
        print("[AttentionAnalyzer] Real-time analyzer started")

    def stop(self):
        self._running = False
        
        if self._task:
            self._task.cancel()
            self._task = None
        
        print("[AttentionAnalyzer] Real-time analyzer stopped")


attention_analyzer = RealTimeAttentionAnalyzer()


def get_attention_analyzer() -> RealTimeAttentionAnalyzer:
    return attention_analyzer


class FlinkAttentionJob:
    def __init__(self):
        self.env = None

    def create_job(self):
        if not HAS_PYFLINK:
            print("[Flink] PyFlink not available. Use RealTimeAttentionAnalyzer instead.")
            return None
        
        self.env = StreamExecutionEnvironment.get_execution_environment()
        self.env.set_parallelism(settings.flink_parallelism)
        
        return self.env

    def submit_job(self):
        if not HAS_PYFLINK or not self.env:
            return False
        
        try:
            self.env.execute("Smart Classroom Attention Analysis")
            return True
        except Exception as e:
            print(f"[Flink] Job submission error: {e}")
            return False


def create_flink_job():
    if not HAS_PYFLINK:
        print("[Flink] PyFlink not installed. Using Python-native analyzer.")
        return None
    
    job = FlinkAttentionJob()
    env = job.create_job()
    
    if env:
        print("[Flink] Flink job created. Use RealTimeAttentionAnalyzer for Python mode.")
    
    return job
