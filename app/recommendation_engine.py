import math
import threading
from typing import Dict, List, Any, Optional, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
from collections import defaultdict

try:
    import numpy as np
    import pandas as pd
    from sklearn.metrics.pairwise import cosine_similarity
    HAS_SCIKIT = True
except ImportError:
    HAS_SCIKIT = False

from app.config import settings


class ResourceType(Enum):
    VIDEO = "video"
    DOCUMENT = "document"
    QUIZ = "quiz"
    EXERCISE = "exercise"
    TUTORIAL = "tutorial"


class DifficultyLevel(Enum):
    BEGINNER = 1
    INTERMEDIATE = 2
    ADVANCED = 3


@dataclass
class LearningResource:
    resource_id: str
    title: str
    resource_type: ResourceType
    subject: str
    topic: str
    difficulty: DifficultyLevel
    duration_minutes: int
    tags: List[str] = field(default_factory=list)
    avg_rating: float = 5.0
    total_completions: int = 0


@dataclass
class StudentProfile:
    student_id: str
    name: str
    classroom_id: str
    subjects: List[str] = field(default_factory=list)
    skill_levels: Dict[str, float] = field(default_factory=dict)
    preferred_learning_types: List[ResourceType] = field(default_factory=list)
    attention_scores: List[float] = field(default_factory=list)
    last_active: datetime = field(default_factory=datetime.now)


@dataclass
class Interaction:
    interaction_id: str
    student_id: str
    resource_id: str
    interaction_type: str
    rating: Optional[float] = None
    completion_percentage: float = 0.0
    time_spent_seconds: int = 0
    timestamp: datetime = field(default_factory=datetime.now)


class CollaborativeFilteringEngine:
    def __init__(self):
        self.resources: Dict[str, LearningResource] = {}
        self.students: Dict[str, StudentProfile] = {}
        self.interactions: List[Interaction] = []
        self.user_item_matrix: Dict[str, Dict[str, float]] = defaultdict(dict)
        self.item_similarity: Dict[str, Dict[str, float]] = {}
        self.user_similarity: Dict[str, Dict[str, float]] = {}
        
        self._lock = threading.Lock()
        self._built = False

    def add_resource(self, resource: LearningResource):
        with self._lock:
            self.resources[resource.resource_id] = resource

    def add_student(self, student: StudentProfile):
        with self._lock:
            self.students[student.student_id] = student

    def add_interaction(self, interaction: Interaction):
        with self._lock:
            self.interactions.append(interaction)
            
            score = self._calculate_implicit_rating(interaction)
            self.user_item_matrix[interaction.student_id][interaction.resource_id] = score
            
            if interaction.resource_id in self.resources:
                self.resources[interaction.resource_id].total_completions += 1

    def _calculate_implicit_rating(self, interaction: Interaction) -> float:
        if interaction.rating is not None:
            return interaction.rating
        
        score = 0.0
        
        score += min(5.0, interaction.completion_percentage / 20.0)
        
        if interaction.completion_percentage >= 80:
            score += 1.0
        
        resource = self.resources.get(interaction.resource_id)
        if resource and resource.duration_minutes > 0:
            time_ratio = interaction.time_spent_seconds / (resource.duration_minutes * 60)
            score += min(2.0, time_ratio)
        
        return min(5.0, max(0.0, score))

    def _cosine_similarity(self, vec1: Dict[str, float], vec2: Dict[str, float]) -> float:
        common_items = set(vec1.keys()) & set(vec2.keys())
        if not common_items:
            return 0.0
        
        dot_product = sum(vec1[item] * vec2[item] for item in common_items)
        
        norm1 = math.sqrt(sum(v * v for v in vec1.values()))
        norm2 = math.sqrt(sum(v * v for v in vec2.values()))
        
        if norm1 == 0 or norm2 == 0:
            return 0.0
        
        return dot_product / (norm1 * norm2)

    def _pearson_correlation(self, vec1: Dict[str, float], vec2: Dict[str, float]) -> float:
        common_items = set(vec1.keys()) & set(vec2.keys())
        if len(common_items) < 2:
            return 0.0
        
        n = len(common_items)
        
        sum1 = sum(vec1[item] for item in common_items)
        sum2 = sum(vec2[item] for item in common_items)
        
        sum1_sq = sum(vec1[item] ** 2 for item in common_items)
        sum2_sq = sum(vec2[item] ** 2 for item in common_items)
        
        dot_product = sum(vec1[item] * vec2[item] for item in common_items)
        
        numerator = dot_product - (sum1 * sum2) / n
        denominator = math.sqrt(
            (sum1_sq - (sum1 ** 2) / n) * (sum2_sq - (sum2 ** 2) / n)
        )
        
        if denominator == 0:
            return 0.0
        
        return numerator / denominator

    def build_user_similarity_matrix(self):
        with self._lock:
            user_ids = list(self.user_item_matrix.keys())
            self.user_similarity = {}
            
            for i, user1 in enumerate(user_ids):
                self.user_similarity[user1] = {}
                for user2 in user_ids:
                    if user1 != user2:
                        sim = self._pearson_correlation(
                            self.user_item_matrix[user1],
                            self.user_item_matrix[user2]
                        )
                        if sim > 0:
                            self.user_similarity[user1][user2] = sim
            
            self._built = True
            print("[Recommendation] User similarity matrix built")

    def build_item_similarity_matrix(self):
        with self._lock:
            all_items = set()
            for user_items in self.user_item_matrix.values():
                all_items.update(user_items.keys())
            
            item_users: Dict[str, Dict[str, float]] = defaultdict(dict)
            for user, items in self.user_item_matrix.items():
                for item, rating in items.items():
                    item_users[item][user] = rating
            
            self.item_similarity = {}
            item_list = list(all_items)
            
            for i, item1 in enumerate(item_list):
                self.item_similarity[item1] = {}
                for item2 in item_list:
                    if item1 != item2:
                        sim = self._cosine_similarity(
                            item_users[item1],
                            item_users[item2]
                        )
                        if sim > 0:
                            self.item_similarity[item1][item2] = sim
            
            print("[Recommendation] Item similarity matrix built")

    def get_similar_users(self, student_id: str, k: int = None) -> List[Tuple[str, float]]:
        if k is None:
            k = settings.recommendation_k_neighbors
        
        if student_id not in self.user_similarity:
            return []
        
        similar = sorted(
            self.user_similarity[student_id].items(),
            key=lambda x: x[1],
            reverse=True
        )
        
        return similar[:k]

    def get_similar_items(self, resource_id: str, k: int = 10) -> List[Tuple[str, float]]:
        if resource_id not in self.item_similarity:
            return []
        
        similar = sorted(
            self.item_similarity[resource_id].items(),
            key=lambda x: x[1],
            reverse=True
        )
        
        return similar[:k]

    def user_based_recommendation(self, student_id: str, 
                                   k: int = None,
                                   exclude_interacted: bool = True) -> List[Tuple[str, float]]:
        if k is None:
            k = settings.recommendation_k_neighbors
        
        if student_id not in self.user_item_matrix:
            return []
        
        similar_users = self.get_similar_users(student_id, k)
        if not similar_users:
            return []
        
        scores: Dict[str, float] = defaultdict(float)
        similarity_sums: Dict[str, float] = defaultdict(float)
        
        for similar_user, similarity in similar_users:
            for resource_id, rating in self.user_item_matrix[similar_user].items():
                if exclude_interacted and resource_id in self.user_item_matrix[student_id]:
                    continue
                
                scores[resource_id] += rating * similarity
                similarity_sums[resource_id] += similarity
        
        predictions = []
        for resource_id, total_score in scores.items():
            if similarity_sums[resource_id] > 0:
                predicted_rating = total_score / similarity_sums[resource_id]
                predictions.append((resource_id, predicted_rating))
        
        predictions.sort(key=lambda x: x[1], reverse=True)
        
        return predictions[:20]

    def item_based_recommendation(self, student_id: str,
                                   exclude_interacted: bool = True) -> List[Tuple[str, float]]:
        if student_id not in self.user_item_matrix:
            return []
        
        user_ratings = self.user_item_matrix[student_id]
        
        scores: Dict[str, float] = defaultdict(float)
        similarity_sums: Dict[str, float] = defaultdict(float)
        
        for rated_item, user_rating in user_ratings.items():
            similar_items = self.get_similar_items(rated_item, 10)
            
            for similar_item, similarity in similar_items:
                if exclude_interacted and similar_item in user_ratings:
                    continue
                
                scores[similar_item] += user_rating * similarity
                similarity_sums[similar_item] += similarity
        
        predictions = []
        for resource_id, total_score in scores.items():
            if similarity_sums[resource_id] > 0:
                predicted_rating = total_score / similarity_sums[resource_id]
                predictions.append((resource_id, predicted_rating))
        
        predictions.sort(key=lambda x: x[1], reverse=True)
        
        return predictions[:20]

    def hybrid_recommendation(self, student_id: str,
                              user_weight: float = 0.5,
                              item_weight: float = 0.5) -> List[Tuple[str, float]]:
        user_recs = dict(self.user_based_recommendation(student_id))
        item_recs = dict(self.item_based_recommendation(student_id))
        
        all_items = set(user_recs.keys()) | set(item_recs.keys())
        
        hybrid_scores = {}
        for item in all_items:
            user_score = user_recs.get(item, 0)
            item_score = item_recs.get(item, 0)
            
            if item in user_recs and item in item_recs:
                hybrid_scores[item] = user_score * user_weight + item_score * item_weight
            elif item in user_recs:
                hybrid_scores[item] = user_score
            else:
                hybrid_scores[item] = item_score
        
        sorted_recs = sorted(hybrid_scores.items(), key=lambda x: x[1], reverse=True)
        
        return sorted_recs[:15]

    def personalize_recommendations(self, student_id: str,
                                     recommendations: List[Tuple[str, float]]) -> List[Dict[str, Any]]:
        student = self.students.get(student_id)
        if not student:
            return [
                {
                    "resource_id": rid,
                    "score": score,
                    "resource": self.resources.get(rid, None)
                }
                for rid, score in recommendations
            ]
        
        personalized = []
        for resource_id, base_score in recommendations:
            resource = self.resources.get(resource_id)
            if not resource:
                continue
            
            adjusted_score = base_score
            
            if resource.resource_type in student.preferred_learning_types:
                adjusted_score += 0.5
            
            if resource.subject in student.skill_levels:
                skill = student.skill_levels[resource.subject]
                difficulty = resource.difficulty.value
                
                if skill < 3 and difficulty == 3:
                    adjusted_score -= 1.0
                elif skill > 7 and difficulty == 1:
                    adjusted_score -= 0.5
            
            if resource.topic in student.subjects:
                adjusted_score += 0.3
            
            if student.attention_scores:
                avg_attention = sum(student.attention_scores[-10:]) / min(10, len(student.attention_scores))
                if avg_attention < 0.5:
                    if resource.duration_minutes > 30:
                        adjusted_score -= 0.3
                    elif resource.duration_minutes < 10:
                        adjusted_score += 0.2
            
            personalized.append({
                "resource_id": resource_id,
                "score": max(0.0, adjusted_score),
                "base_score": base_score,
                "resource": {
                    "title": resource.title,
                    "type": resource.resource_type.value,
                    "subject": resource.subject,
                    "topic": resource.topic,
                    "difficulty": resource.difficulty.value,
                    "duration_minutes": resource.duration_minutes,
                    "tags": resource.tags,
                    "avg_rating": resource.avg_rating
                }
            })
        
        personalized.sort(key=lambda x: x["score"], reverse=True)
        
        return personalized

    def generate_learning_path(self, student_id: str, subject: str,
                                target_topic: str = None) -> Dict[str, Any]:
        student = self.students.get(student_id)
        if not student:
            return {"error": "Student not found"}
        
        current_skill = student.skill_levels.get(subject, 5.0)
        
        subject_resources = [
            r for r in self.resources.values()
            if r.subject == subject
        ]
        
        if not subject_resources:
            return {"error": f"No resources found for subject: {subject}"}
        
        if target_topic:
            subject_resources = [
                r for r in subject_resources
                if target_topic in r.tags or r.topic == target_topic
            ]
        
        learning_path = []
        
        if current_skill < 4:
            beginner_resources = [
                r for r in subject_resources
                if r.difficulty == DifficultyLevel.BEGINNER
            ]
            beginner_resources.sort(key=lambda r: r.avg_rating, reverse=True)
            learning_path.extend(beginner_resources[:3])
        
        if 3 <= current_skill < 7:
            intermediate_resources = [
                r for r in subject_resources
                if r.difficulty == DifficultyLevel.INTERMEDIATE
            ]
            intermediate_resources.sort(key=lambda r: r.avg_rating, reverse=True)
            learning_path.extend(intermediate_resources[:4])
        
        if current_skill >= 6:
            advanced_resources = [
                r for r in subject_resources
                if r.difficulty == DifficultyLevel.ADVANCED
            ]
            advanced_resources.sort(key=lambda r: r.avg_rating, reverse=True)
            learning_path.extend(advanced_resources[:3])
        
        seen = set()
        unique_path = []
        for r in learning_path:
            if r.resource_id not in seen:
                seen.add(r.resource_id)
                unique_path.append({
                    "resource_id": r.resource_id,
                    "title": r.title,
                    "type": r.resource_type.value,
                    "difficulty": r.difficulty.value,
                    "duration_minutes": r.duration_minutes,
                    "estimated_order": len(unique_path) + 1
                })
        
        return {
            "student_id": student_id,
            "subject": subject,
            "current_skill_level": current_skill,
            "learning_path": unique_path,
            "total_estimated_minutes": sum(r["duration_minutes"] for r in unique_path),
            "generated_at": datetime.now().isoformat()
        }

    def get_student_insights(self, student_id: str) -> Dict[str, Any]:
        student = self.students.get(student_id)
        if not student:
            return {"error": "Student not found"}
        
        recent_interactions = [
            i for i in self.interactions
            if i.student_id == student_id
        ]
        recent_interactions.sort(key=lambda x: x.timestamp, reverse=True)
        recent_10 = recent_interactions[:10]
        
        avg_completion = (
            sum(i.completion_percentage for i in recent_10) / len(recent_10)
            if recent_10 else 0
        )
        
        total_time = sum(i.time_spent_seconds for i in recent_10)
        
        avg_attention = (
            sum(student.attention_scores[-10:]) / min(10, len(student.attention_scores))
            if student.attention_scores else 0.8
        )
        
        engagement_level = "high"
        if avg_completion < 50 or avg_attention < 0.4:
            engagement_level = "low"
        elif avg_completion < 75 or avg_attention < 0.6:
            engagement_level = "medium"
        
        return {
            "student_id": student_id,
            "name": student.name,
            "classroom_id": student.classroom_id,
            "insights": {
                "recent_engagement": engagement_level,
                "avg_completion_rate": avg_completion,
                "avg_attention_score": avg_attention,
                "total_time_spent_recent": total_time,
                "interactions_last_10": len(recent_10)
            },
            "skill_levels": student.skill_levels,
            "preferred_learning_types": [t.value for t in student.preferred_learning_types],
            "last_active": student.last_active.isoformat()
        }


recommendation_engine = CollaborativeFilteringEngine()


def get_recommendation_engine() -> CollaborativeFilteringEngine:
    return recommendation_engine


def initialize_sample_data():
    engine = get_recommendation_engine()
    
    sample_resources = [
        LearningResource(
            resource_id="res_001",
            title="数学基础：代数入门",
            resource_type=ResourceType.VIDEO,
            subject="数学",
            topic="代数",
            difficulty=DifficultyLevel.BEGINNER,
            duration_minutes=15,
            tags=["基础", "代数", "数学"],
            avg_rating=4.5
        ),
        LearningResource(
            resource_id="res_002",
            title="一元一次方程练习",
            resource_type=ResourceType.EXERCISE,
            subject="数学",
            topic="代数",
            difficulty=DifficultyLevel.BEGINNER,
            duration_minutes=20,
            tags=["练习", "方程", "数学"],
            avg_rating=4.3
        ),
        LearningResource(
            resource_id="res_003",
            title="二次函数深度解析",
            resource_type=ResourceType.VIDEO,
            subject="数学",
            topic="函数",
            difficulty=DifficultyLevel.INTERMEDIATE,
            duration_minutes=25,
            tags=["函数", "二次", "数学"],
            avg_rating=4.7
        ),
        LearningResource(
            resource_id="res_004",
            title="三角函数综合测验",
            resource_type=ResourceType.QUIZ,
            subject="数学",
            topic="三角函数",
            difficulty=DifficultyLevel.ADVANCED,
            duration_minutes=30,
            tags=["测验", "三角函数", "数学"],
            avg_rating=4.2
        ),
        LearningResource(
            resource_id="res_005",
            title="物理基础：牛顿运动定律",
            resource_type=ResourceType.VIDEO,
            subject="物理",
            topic="力学",
            difficulty=DifficultyLevel.BEGINNER,
            duration_minutes=20,
            tags=["力学", "牛顿", "物理"],
            avg_rating=4.6
        ),
        LearningResource(
            resource_id="res_006",
            title="电路分析入门教程",
            resource_type=ResourceType.TUTORIAL,
            subject="物理",
            topic="电学",
            difficulty=DifficultyLevel.INTERMEDIATE,
            duration_minutes=35,
            tags=["电路", "电学", "物理"],
            avg_rating=4.4
        ),
        LearningResource(
            resource_id="res_007",
            title="英语语法：时态详解",
            resource_type=ResourceType.DOCUMENT,
            subject="英语",
            topic="语法",
            difficulty=DifficultyLevel.BEGINNER,
            duration_minutes=15,
            tags=["语法", "时态", "英语"],
            avg_rating=4.1
        ),
        LearningResource(
            resource_id="res_008",
            title="英语听力练习：日常对话",
            resource_type=ResourceType.VIDEO,
            subject="英语",
            topic="听力",
            difficulty=DifficultyLevel.INTERMEDIATE,
            duration_minutes=25,
            tags=["听力", "对话", "英语"],
            avg_rating=4.5
        ),
    ]
    
    for resource in sample_resources:
        engine.add_resource(resource)
    
    sample_students = [
        StudentProfile(
            student_id="stu_001",
            name="张三",
            classroom_id="class_101",
            subjects=["数学", "物理"],
            skill_levels={"数学": 7.5, "物理": 6.0, "英语": 4.0},
            preferred_learning_types=[ResourceType.VIDEO, ResourceType.EXERCISE],
            attention_scores=[0.85, 0.78, 0.92, 0.88, 0.75]
        ),
        StudentProfile(
            student_id="stu_002",
            name="李四",
            classroom_id="class_101",
            subjects=["数学", "英语"],
            skill_levels={"数学": 4.5, "物理": 3.0, "英语": 8.0},
            preferred_learning_types=[ResourceType.DOCUMENT, ResourceType.QUIZ],
            attention_scores=[0.90, 0.85, 0.88, 0.92, 0.89]
        ),
        StudentProfile(
            student_id="stu_003",
            name="王五",
            classroom_id="class_101",
            subjects=["物理", "英语"],
            skill_levels={"数学": 6.0, "物理": 8.5, "英语": 5.5},
            preferred_learning_types=[ResourceType.TUTORIAL, ResourceType.VIDEO],
            attention_scores=[0.65, 0.70, 0.55, 0.60, 0.58]
        ),
    ]
    
    for student in sample_students:
        engine.add_student(student)
    
    sample_interactions = [
        Interaction(
            interaction_id="int_001",
            student_id="stu_001",
            resource_id="res_001",
            interaction_type="completed",
            rating=4.5,
            completion_percentage=100,
            time_spent_seconds=900
        ),
        Interaction(
            interaction_id="int_002",
            student_id="stu_001",
            resource_id="res_003",
            interaction_type="completed",
            rating=5.0,
            completion_percentage=100,
            time_spent_seconds=1500
        ),
        Interaction(
            interaction_id="int_003",
            student_id="stu_001",
            resource_id="res_005",
            interaction_type="in_progress",
            completion_percentage=60,
            time_spent_seconds=720
        ),
        Interaction(
            interaction_id="int_004",
            student_id="stu_002",
            resource_id="res_007",
            interaction_type="completed",
            rating=4.0,
            completion_percentage=100,
            time_spent_seconds=900
        ),
        Interaction(
            interaction_id="int_005",
            student_id="stu_002",
            resource_id="res_008",
            interaction_type="completed",
            rating=4.8,
            completion_percentage=100,
            time_spent_seconds=1500
        ),
        Interaction(
            interaction_id="int_006",
            student_id="stu_002",
            resource_id="res_001",
            interaction_type="started",
            completion_percentage=20,
            time_spent_seconds=180
        ),
        Interaction(
            interaction_id="int_007",
            student_id="stu_003",
            resource_id="res_005",
            interaction_type="completed",
            rating=4.7,
            completion_percentage=100,
            time_spent_seconds=1200
        ),
        Interaction(
            interaction_id="int_008",
            student_id="stu_003",
            resource_id="res_006",
            interaction_type="completed",
            rating=4.9,
            completion_percentage=100,
            time_spent_seconds=2100
        ),
    ]
    
    for interaction in sample_interactions:
        engine.add_interaction(interaction)
    
    engine.build_user_similarity_matrix()
    engine.build_item_similarity_matrix()
    
    print("[Recommendation] Sample data initialized")
