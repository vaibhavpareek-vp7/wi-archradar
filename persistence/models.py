"""
SQLAlchemy models for AIP database schema
CAT-441
"""
from datetime import datetime
from typing import Dict, Any, Optional, List
from uuid import uuid4

from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    Column, String, DateTime, JSON, Text, Integer, Float, Boolean,
    ForeignKey, UniqueConstraint, Index
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import relationship

from .database import Base


def generate_uuid():
    """Generate UUID for primary keys."""
    return str(uuid4())


class CodeSnapshot(Base):
    """Represents a snapshot of code at a specific commit."""
    __tablename__ = "code_snapshots"

    id = Column(String, primary_key=True, default=generate_uuid)
    repo_name = Column(String, nullable=False, index=True)
    commit_sha = Column(String, nullable=False, index=True)
    branch = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    
    # Relationships
    scan_runs = relationship("ScanRun", back_populates="code_snapshot")
    
    __table_args__ = (
        UniqueConstraint('repo_name', 'commit_sha', name='uq_repo_commit'),
        Index('ix_code_snapshots_repo_commit', 'repo_name', 'commit_sha'),
    )


class RuntimeSnapshot(Base):
    """Represents a runtime snapshot from APM."""
    __tablename__ = "runtime_snapshots"

    id = Column(String, primary_key=True, default=generate_uuid)
    service_name = Column(String, nullable=False, index=True)
    window_start = Column(DateTime, nullable=False)
    window_end = Column(DateTime, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

    # APM data
    service_map_data = Column(JSON, nullable=False)

    # Parsed runtime architecture graph and metrics
    runtime_graph = Column(JSON, nullable=True)
    
    # Relationships
    scan_runs = relationship("ScanRun", back_populates="runtime_snapshot")
    
    __table_args__ = (
        Index('ix_runtime_snapshots_service_window', 'service_name', 'window_start', 'window_end'),
    )


class ScanRun(Base):
    """Represents a complete scan execution."""
    __tablename__ = "scan_runs"

    id = Column(String, primary_key=True, default=generate_uuid)
    code_snapshot_id = Column(String, ForeignKey("code_snapshots.id"), nullable=False)
    runtime_snapshot_id = Column(String, ForeignKey("runtime_snapshots.id"), nullable=True)
    
    # Status tracking
    status = Column(String, nullable=False, default="running")  # running, completed, failed
    stage_status = Column(JSON, nullable=False, default=dict)  # Track individual stage progress
    
    # Timing
    created_at = Column(DateTime, default=datetime.utcnow)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    
    # Configuration
    target_service = Column(String, nullable=False)
    config = Column(JSON, nullable=True)
    
    # Error tracking
    error_message = Column(Text, nullable=True)
    
    # Relationships
    code_snapshot = relationship("CodeSnapshot", back_populates="scan_runs")
    runtime_snapshot = relationship("RuntimeSnapshot", back_populates="scan_runs")
    services = relationship("Service", back_populates="scan_run")
    modules = relationship("Module", back_populates="scan_run")
    edges = relationship("Edge", back_populates="scan_run")
    mapping_issues = relationship("MappingIssue", back_populates="scan_run")
    module_summaries = relationship("ModuleSummary", back_populates="scan_run")
    ai_service_roadmaps = relationship("AIServiceRoadmap", back_populates="scan_run")
    graph_snapshots = relationship("GraphSnapshot", back_populates="scan_run")


class Service(Base):
    """Represents a service in the architecture."""
    __tablename__ = "services"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    
    # Service identification
    name = Column(String, nullable=False)
    is_target = Column(Boolean, default=False)
    is_external = Column(Boolean, default=False)
    
    # Static analysis results
    config_data = Column(JSON, nullable=True)  # Parsed from production.py, etc.
    
    # Risk scores
    static_risk_score = Column(Float, nullable=True)
    runtime_risk_score = Column(Float, nullable=True)
    combined_risk_score = Column(Float, nullable=True)
    
    # Runtime metrics
    runtime_betweenness_centrality = Column(Float, nullable=True)
    runtime_max_trace_depth = Column(Integer, nullable=True)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="services")
    modules = relationship("Module", back_populates="service")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'name', name='uq_scan_service'),
        Index('ix_services_scan_name', 'scan_run_id', 'name'),
    )


class Module(Base):
    """Represents a module within a service."""
    __tablename__ = "modules"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    service_id = Column(String, ForeignKey("services.id"), nullable=False)
    
    # Module identification
    name = Column(String, nullable=False)  # Module name
    file_path = Column(String, nullable=False)  # Relative path to file
    
    # Static analysis
    ast_data = Column(JSON, nullable=True)  # Parsed AST data
    dependencies = Column(JSON, nullable=False, default=list)  # List of imported modules
    
    # Detected patterns
    http_calls = Column(JSON, nullable=False, default=list)
    kafka_consumers = Column(JSON, nullable=False, default=list)
    kafka_producers = Column(JSON, nullable=False, default=list)
    celery_tasks = Column(JSON, nullable=False, default=list)

    # CAT-411: code choke-point data
    line_count = Column(Integer, nullable=True)                    # total lines in file
    endpoints = Column(JSON, nullable=False, default=list)         # detected API endpoints
    code_quality_metrics = Column(JSON, nullable=True)             # anti-pattern / complexity signals

    # Risk scoring
    risk_score = Column(Float, nullable=True)
    risk_factors = Column(JSON, nullable=True)  # Breakdown of risk components
    
    # Embeddings for AI processing
    embedding = Column(Vector(384), nullable=True)  # all-MiniLM-L6-v2 embedding dimension
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="modules")
    service = relationship("Service", back_populates="modules")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'file_path', name='uq_scan_module'),
        Index('ix_modules_scan_service', 'scan_run_id', 'service_id'),
    )


class Edge(Base):
    """Represents edges in the service/module graph."""
    __tablename__ = "edges"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    
    # Edge definition
    source_type = Column(String, nullable=False)  # 'service' or 'module'
    source_id = Column(String, nullable=False)  # service.name or module.name
    target_type = Column(String, nullable=False)  # 'service' or 'module'
    target_id = Column(String, nullable=False)  # service.name or module.name
    
    # Edge metadata
    edge_type = Column(String, nullable=False)  # 'http', 'kafka', 'import', etc.
    is_static = Column(Boolean, default=True)
    is_runtime = Column(Boolean, default=False)
    
    # Static analysis data
    static_data = Column(JSON, nullable=True)  # Method calls, endpoints, etc.
    
    # Runtime metrics
    call_count = Column(Integer, nullable=True)
    p95_latency = Column(Float, nullable=True)
    error_rate = Column(Float, nullable=True)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="edges")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'source_type', 'source_id', 'target_type', 'target_id', 'edge_type', 
                        name='uq_scan_edge'),
        Index('ix_edges_scan_source', 'scan_run_id', 'source_type', 'source_id'),
        Index('ix_edges_scan_target', 'scan_run_id', 'target_type', 'target_id'),
    )


class MappingIssue(Base):
    """Tracks unresolved service/module mappings."""
    __tablename__ = "mapping_issues"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    
    # Issue details
    issue_type = Column(String, nullable=False)  # 'unresolved_service', 'unresolved_module', etc.
    description = Column(Text, nullable=False)
    context = Column(JSON, nullable=True)  # Additional context data
    
    # Location information
    file_path = Column(String, nullable=True)
    line_number = Column(Integer, nullable=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="mapping_issues")
    
    __table_args__ = (
        Index('ix_mapping_issues_scan_type', 'scan_run_id', 'issue_type'),
    )


class ModuleSummary(Base):
    """AI-generated summaries for high-risk modules."""
    __tablename__ = "module_summaries"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    module_id = Column(String, ForeignKey("modules.id"), nullable=False)
    
    # AI summary
    summary = Column(JSON, nullable=False)  # Structured JSON summary
    model_used = Column(String, nullable=False)
    
    # Timing
    created_at = Column(DateTime, default=datetime.utcnow)
    generation_time_seconds = Column(Float, nullable=True)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="module_summaries")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'module_id', name='uq_scan_module_summary'),
    )


class AIServiceRoadmap(Base):
    """AI-generated service roadmaps."""
    __tablename__ = "ai_service_roadmaps"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    service_id = Column(String, ForeignKey("services.id"), nullable=False)
    
    # AI roadmap
    roadmap = Column(JSON, nullable=False)  # Structured JSON roadmap
    model_used = Column(String, nullable=False)
    
    # Input context
    compressed_graph_context = Column(JSON, nullable=False)
    
    # Timing
    created_at = Column(DateTime, default=datetime.utcnow)
    generation_time_seconds = Column(Float, nullable=True)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="ai_service_roadmaps")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'service_id', name='uq_scan_service_roadmap'),
    )


class GraphSnapshot(Base):
    """Compressed graph snapshots for efficient querying."""
    __tablename__ = "graph_snapshots"

    id = Column(String, primary_key=True, default=generate_uuid)
    scan_run_id = Column(String, ForeignKey("scan_runs.id"), nullable=False)
    
    # Graph data
    graph_type = Column(String, nullable=False)  # 'service', 'module', 'combined'
    nodes = Column(JSON, nullable=False)
    edges = Column(JSON, nullable=False)
    
    # Graph metrics
    node_count = Column(Integer, nullable=False)
    edge_count = Column(Integer, nullable=False)
    
    # Graph analysis results
    strongly_connected_components = Column(JSON, nullable=True)
    betweenness_centrality = Column(JSON, nullable=True)
    pagerank = Column(JSON, nullable=True)
    in_degree_centrality = Column(JSON, nullable=True)
    out_degree_centrality = Column(JSON, nullable=True)
    max_trace_depth = Column(Integer, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    
    # Relationships
    scan_run = relationship("ScanRun", back_populates="graph_snapshots")
    
    __table_args__ = (
        UniqueConstraint('scan_run_id', 'graph_type', name='uq_scan_graph_type'),
    )


class ModuleEmbedding(Base):
    """Semantic embeddings for module code chunks."""
    __tablename__ = "module_embeddings"

    id = Column(String, primary_key=True, default=generate_uuid)
    code_snapshot_id = Column(String, ForeignKey("code_snapshots.id"), nullable=False)
    
    # Module identification
    module_path = Column(String, nullable=False, index=True)  # Relative file path
    module_name = Column(String, nullable=False)
    
    # Embedding data — 384 dims matches local all-MiniLM-L6-v2
    embedding_vector = Column(Vector(384), nullable=False)
    
    # Chunking metadata
    chunk_index = Column(Integer, nullable=False, default=0)  # 0 if not chunked
    chunk_count = Column(Integer, nullable=False, default=1)  # Total chunks for this module
    
    # Code metadata
    file_size = Column(Integer, nullable=False)  # Size in bytes
    detected_imports = Column(JSON, nullable=True)  # List of imports
    detected_service_calls = Column(JSON, nullable=True)  # HTTP/Kafka/Celery calls
    
    created_at = Column(DateTime, default=datetime.utcnow)
    
    # Relationships
    code_snapshot = relationship("CodeSnapshot")
    
    __table_args__ = (
        Index('ix_module_embeddings_path_snapshot', 'module_path', 'code_snapshot_id'),
        Index('ix_module_embeddings_snapshot', 'code_snapshot_id'),
    )