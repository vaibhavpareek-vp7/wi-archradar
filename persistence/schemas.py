"""
Pydantic schemas for API serialization
CAT-441
"""
from datetime import datetime
from typing import Dict, Any, Optional, List
from uuid import UUID

from pydantic import BaseModel, Field


class ScanRequest(BaseModel):
    """Request model for creating a new scan."""
    repo_url: str = Field(..., description="GitHub repository URL")
    branch: str = Field(default="main", description="Git branch to scan")
    target_service: str = Field(..., description="Target service name to analyze")
    apm_service_name: Optional[str] = Field(default=None, description="Elastic APM SERVICE_NAME (from ELASTIC_APM dict in production.py)")
    config: Optional[Dict[str, Any]] = Field(default=None, description="Additional configuration")


class ScanStatus(BaseModel):
    """Scan status information."""
    id: str
    status: str  # running, completed, failed
    target_service: str
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    stage_status: Dict[str, Any] = Field(default_factory=dict)
    error_message: Optional[str] = None


class ServiceInfo(BaseModel):
    """Service information."""
    id: str
    name: str
    is_target: bool
    is_external: bool
    static_risk_score: Optional[float] = None
    runtime_risk_score: Optional[float] = None
    combined_risk_score: Optional[float] = None
    runtime_betweenness_centrality: Optional[float] = None
    runtime_max_trace_depth: Optional[int] = None
    module_count: int = 0


class ModuleInfo(BaseModel):
    """Module information."""
    id: str
    name: str
    file_path: str
    risk_score: Optional[float] = None
    risk_factors: Optional[Dict[str, Any]] = None
    dependencies: List[str] = Field(default_factory=list)
    http_calls: List[Dict[str, Any]] = Field(default_factory=list)
    kafka_consumers: List[Dict[str, Any]] = Field(default_factory=list)
    kafka_producers: List[Dict[str, Any]] = Field(default_factory=list)
    celery_tasks: List[Dict[str, Any]] = Field(default_factory=list)


class EdgeInfo(BaseModel):
    """Edge information."""
    id: str
    source_type: str
    source_id: str
    target_type: str
    target_id: str
    edge_type: str
    is_static: bool
    is_runtime: bool
    call_count: Optional[int] = None
    p95_latency: Optional[float] = None
    error_rate: Optional[float] = None
    static_data: Optional[Dict[str, Any]] = None


class GraphInfo(BaseModel):
    """Graph information."""
    nodes: List[Dict[str, Any]]
    edges: List[EdgeInfo]
    node_count: int
    edge_count: int
    strongly_connected_components: Optional[List[List[str]]] = None
    betweenness_centrality: Optional[Dict[str, float]] = None


class MappingIssueInfo(BaseModel):
    """Mapping issue information."""
    id: str
    issue_type: str
    description: str
    context: Optional[Dict[str, Any]] = None
    file_path: Optional[str] = None
    line_number: Optional[int] = None
    created_at: datetime


class ModuleSummaryInfo(BaseModel):
    """Module summary information."""
    module_id: str
    module_name: str
    module_file_path: str
    summary: Dict[str, Any]
    model_used: str
    created_at: datetime
    generation_time_seconds: Optional[float] = None


class ServiceRoadmapInfo(BaseModel):
    """Service roadmap information."""
    service_id: str
    service_name: str
    roadmap: Dict[str, Any]
    model_used: str
    created_at: datetime
    generation_time_seconds: Optional[float] = None


class ScanResponse(BaseModel):
    """Response model for scan operations."""
    scan: ScanStatus
    services: List[ServiceInfo] = Field(default_factory=list)
    total_modules: int = 0
    total_edges: int = 0
    total_mapping_issues: int = 0


class ServiceDetailResponse(BaseModel):
    """Detailed service response."""
    service: ServiceInfo
    modules: List[ModuleInfo]
    edges: List[EdgeInfo]
    mapping_issues: List[MappingIssueInfo]


class RuntimeServiceInfo(BaseModel):
    """Per-service metrics from the runtime graph."""
    service_name: str
    fan_in: int
    fan_out: int
    betweenness: float
    in_circular_cluster: bool


class RuntimeEdgeInfo(BaseModel):
    """Service-to-service runtime edge."""
    source: str
    target: str
    edge_type: str
    bidirectional: bool = False
    is_inverse_edge: bool = False


class ExternalDependencyInfo(BaseModel):
    """External infrastructure dependency."""
    service: str
    dependency: str


class RuntimeGraphResponse(BaseModel):
    """Runtime architecture graph for a scan."""
    scan_id: str
    service_name: str
    window_start: datetime
    window_end: datetime
    services: List[RuntimeServiceInfo]
    edges: List[RuntimeEdgeInfo]
    external_dependencies: List[ExternalDependencyInfo]
    max_trace_depth: int