from datetime import datetime
from typing import Optional, List
from sqlalchemy import (
    create_engine, Column, Integer, String, Float, DateTime, 
    Text, Boolean, ForeignKey, Enum as SQLEnum
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship
from app.config import settings

engine = create_engine(
    settings.database_url,
    connect_args={"check_same_thread": False}
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class Classroom(Base):
    __tablename__ = "classrooms"
    
    id = Column(String(50), primary_key=True, index=True)
    name = Column(String(100), nullable=False)
    building = Column(String(100))
    floor = Column(Integer)
    capacity = Column(Integer, default=50)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    sensor_data = relationship("SensorData", back_populates="classroom")
    device_status = relationship("DeviceStatus", back_populates="classroom")
    decision_logs = relationship("DecisionLog", back_populates="classroom")


class SensorData(Base):
    __tablename__ = "sensor_data"
    
    id = Column(Integer, primary_key=True, index=True)
    classroom_id = Column(String(50), ForeignKey("classrooms.id"), index=True)
    sensor_type = Column(String(50), nullable=False, index=True)
    value = Column(Float, nullable=False)
    unit = Column(String(20))
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    
    classroom = relationship("Classroom", back_populates="sensor_data")


class DeviceStatus(Base):
    __tablename__ = "device_status"
    
    id = Column(Integer, primary_key=True, index=True)
    classroom_id = Column(String(50), ForeignKey("classrooms.id"), index=True)
    device_type = Column(String(50), nullable=False, index=True)
    status = Column(String(20), default="off")
    parameters = Column(Text)
    last_updated = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    classroom = relationship("Classroom", back_populates="device_status")


class DecisionLog(Base):
    __tablename__ = "decision_logs"
    
    id = Column(Integer, primary_key=True, index=True)
    classroom_id = Column(String(50), ForeignKey("classrooms.id"), index=True)
    decision_type = Column(String(50), nullable=False)
    action = Column(String(100), nullable=False)
    reason = Column(Text)
    parameters = Column(Text)
    priority = Column(Integer, default=3)
    executed = Column(Boolean, default=True)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    
    classroom = relationship("Classroom", back_populates="decision_logs")


class Student(Base):
    __tablename__ = "students"
    
    id = Column(String(50), primary_key=True, index=True)
    name = Column(String(100), nullable=False)
    classroom_id = Column(String(50), ForeignKey("classrooms.id"), index=True)
    grade = Column(Integer)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    attention_records = relationship("AttentionRecord", back_populates="student")
    interactions = relationship("LearningInteraction", back_populates="student")


class AttentionRecord(Base):
    __tablename__ = "attention_records"
    
    id = Column(Integer, primary_key=True, index=True)
    student_id = Column(String(50), ForeignKey("students.id"), index=True)
    classroom_id = Column(String(50), ForeignKey("classrooms.id"), index=True)
    attention_score = Column(Float, default=0.8)
    facial_expressions = Column(Text)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    
    student = relationship("Student", back_populates="attention_records")


class LearningResource(Base):
    __tablename__ = "learning_resources"
    
    id = Column(String(50), primary_key=True, index=True)
    title = Column(String(200), nullable=False)
    resource_type = Column(String(50), nullable=False)
    subject = Column(String(50), nullable=False, index=True)
    topic = Column(String(100))
    difficulty = Column(Integer, default=2)
    duration_minutes = Column(Integer, default=15)
    tags = Column(Text)
    avg_rating = Column(Float, default=5.0)
    total_completions = Column(Integer, default=0)
    created_at = Column(DateTime, default=datetime.utcnow)
    
    interactions = relationship("LearningInteraction", back_populates="resource")


class LearningInteraction(Base):
    __tablename__ = "learning_interactions"
    
    id = Column(Integer, primary_key=True, index=True)
    student_id = Column(String(50), ForeignKey("students.id"), index=True)
    resource_id = Column(String(50), ForeignKey("learning_resources.id"), index=True)
    interaction_type = Column(String(50), nullable=False)
    rating = Column(Float, nullable=True)
    completion_percentage = Column(Float, default=0.0)
    time_spent_seconds = Column(Integer, default=0)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    
    student = relationship("Student", back_populates="interactions")
    resource = relationship("LearningResource", back_populates="interactions")


class RecommendationLog(Base):
    __tablename__ = "recommendation_logs"
    
    id = Column(Integer, primary_key=True, index=True)
    student_id = Column(String(50), ForeignKey("students.id"), index=True)
    resource_id = Column(String(50), ForeignKey("learning_resources.id"), nullable=True)
    recommendation_type = Column(String(50), nullable=False)
    score = Column(Float, nullable=False)
    clicked = Column(Boolean, default=False)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    Base.metadata.create_all(bind=engine)
    print("[Database] Database initialized")


def get_session():
    return SessionLocal()
