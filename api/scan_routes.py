"""
API routes for scan operations
CAT-441
"""
import structlog
from datetime import datetime

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, delete as sql_delete
from typing import List, Optional

from persistence.database import get_db, AsyncSessionLocal
from persistence.models import (
    ScanRun, Service, Module, Edge, MappingIssue,
    ModuleSummary, AIServiceRoadmap, GraphSnapshot, RuntimeSnapshot,
)
from persistence.schemas import (
    ScanRequest, ScanResponse, ScanStatus, ServiceInfo,
    ServiceDetailResponse, ModuleInfo, EdgeInfo, GraphInfo,
    MappingIssueInfo, ServiceRoadmapInfo, RuntimeGraphResponse,
    RuntimeServiceInfo, RuntimeEdgeInfo, ExternalDependencyInfo,
)
from orchestrator.scan_orchestrator import ScanOrchestrator
from api.dependencies import get_scan_orchestrator, get_ai_pipeline
from ai.pipeline import AIPipeline

router = APIRouter()
_logger = structlog.get_logger().bind(component="roadmap_regen")


@router.post("/", response_model=ScanResponse)
async def create_scan(
    scan_request: ScanRequest,
    db: AsyncSession = Depends(get_db),
    orchestrator: ScanOrchestrator = Depends(get_scan_orchestrator)
):
    """Create a new architecture scan."""
    
    try:
        # Start scan
        scan_id = await orchestrator.start_scan(
            repo_url=scan_request.repo_url,
            branch=scan_request.branch,
            target_service=scan_request.target_service,
            apm_service_name=scan_request.apm_service_name,
            config=scan_request.config
        )
        
        # Get scan details
        scan_run = await db.get(ScanRun, scan_id)
        if not scan_run:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Scan not found"
            )
        
        # Return initial response
        return ScanResponse(
            scan=ScanStatus(
                id=scan_run.id,
                status=scan_run.status,
                target_service=scan_run.target_service,
                created_at=scan_run.created_at,
                started_at=scan_run.started_at,
                completed_at=scan_run.completed_at,
                stage_status=scan_run.stage_status,
                error_message=scan_run.error_message
            )
        )
        
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to create scan: {str(e)}"
        )


@router.get("/{scan_id}", response_model=ScanResponse)
async def get_scan(
    scan_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Get scan status and summary."""
    
    # Get scan run
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found"
        )
    
    # Get services
    services_query = select(Service).where(Service.scan_run_id == scan_id)
    services_result = await db.execute(services_query)
    services = services_result.scalars().all()
    
    # Get counts
    modules_query = select(Module).where(Module.scan_run_id == scan_id)
    modules_result = await db.execute(modules_query)
    modules_count = len(modules_result.scalars().all())
    
    edges_query = select(Edge).where(Edge.scan_run_id == scan_id)
    edges_result = await db.execute(edges_query)
    edges_count = len(edges_result.scalars().all())
    
    mapping_issues_query = select(MappingIssue).where(MappingIssue.scan_run_id == scan_id)
    mapping_issues_result = await db.execute(mapping_issues_query)
    mapping_issues_count = len(mapping_issues_result.scalars().all())
    
    # Convert services to response format
    service_infos = []
    for service in services:
        # Count modules for this service
        service_modules_query = select(Module).where(Module.service_id == service.id)
        service_modules_result = await db.execute(service_modules_query)
        service_module_count = len(service_modules_result.scalars().all())
        
        service_infos.append(ServiceInfo(
            id=service.id,
            name=service.name,
            is_target=service.is_target,
            is_external=service.is_external,
            static_risk_score=service.static_risk_score,
            runtime_risk_score=service.runtime_risk_score,
            combined_risk_score=service.combined_risk_score,
            runtime_betweenness_centrality=service.runtime_betweenness_centrality,
            runtime_max_trace_depth=service.runtime_max_trace_depth,
            module_count=service_module_count
        ))
    
    return ScanResponse(
        scan=ScanStatus(
            id=scan_run.id,
            status=scan_run.status,
            target_service=scan_run.target_service,
            created_at=scan_run.created_at,
            started_at=scan_run.started_at,
            completed_at=scan_run.completed_at,
            stage_status=scan_run.stage_status,
            error_message=scan_run.error_message
        ),
        services=service_infos,
        total_modules=modules_count,
        total_edges=edges_count,
        total_mapping_issues=mapping_issues_count
    )


@router.get("/{scan_id}/services", response_model=List[ServiceInfo])
async def get_scan_services(
    scan_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Get all services in a scan."""
    
    # Verify scan exists
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found"
        )
    
    # Get services
    services_query = select(Service).where(Service.scan_run_id == scan_id)
    services_result = await db.execute(services_query)
    services = services_result.scalars().all()
    
    service_infos = []
    for service in services:
        # Count modules for this service
        service_modules_query = select(Module).where(Module.service_id == service.id)
        service_modules_result = await db.execute(service_modules_query)
        service_module_count = len(service_modules_result.scalars().all())
        
        service_infos.append(ServiceInfo(
            id=service.id,
            name=service.name,
            is_target=service.is_target,
            is_external=service.is_external,
            static_risk_score=service.static_risk_score,
            runtime_risk_score=service.runtime_risk_score,
            combined_risk_score=service.combined_risk_score,
            runtime_betweenness_centrality=service.runtime_betweenness_centrality,
            runtime_max_trace_depth=service.runtime_max_trace_depth,
            module_count=service_module_count
        ))
    
    return service_infos


@router.get("/{scan_id}/services/{service_name}", response_model=ServiceDetailResponse)
async def get_service_detail(
    scan_id: str,
    service_name: str,
    db: AsyncSession = Depends(get_db)
):
    """Get detailed information about a specific service."""
    
    # Get service
    service_query = select(Service).where(
        Service.scan_run_id == scan_id,
        Service.name == service_name
    )
    service_result = await db.execute(service_query)
    service = service_result.scalar_one_or_none()
    
    if not service:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Service not found"
        )
    
    # Get modules
    modules_query = select(Module).where(Module.service_id == service.id)
    modules_result = await db.execute(modules_query)
    modules = modules_result.scalars().all()
    
    module_infos = [
        ModuleInfo(
            id=module.id,
            name=module.name,
            file_path=module.file_path,
            risk_score=module.risk_score,
            risk_factors=module.risk_factors,
            dependencies=module.dependencies or [],
            http_calls=module.http_calls or [],
            kafka_consumers=module.kafka_consumers or [],
            kafka_producers=module.kafka_producers or [],
            celery_tasks=module.celery_tasks or []
        )
        for module in modules
    ]
    
    # Get edges involving this service
    edges_query = select(Edge).where(
        (Edge.scan_run_id == scan_id) &
        ((Edge.source_id == service_name) | (Edge.target_id == service_name)) &
        (Edge.source_type == "service") &
        (Edge.target_type == "service")
    )
    edges_result = await db.execute(edges_query)
    edges = edges_result.scalars().all()
    
    edge_infos = [
        EdgeInfo(
            id=edge.id,
            source_type=edge.source_type,
            source_id=edge.source_id,
            target_type=edge.target_type,
            target_id=edge.target_id,
            edge_type=edge.edge_type,
            is_static=edge.is_static,
            is_runtime=edge.is_runtime,
            call_count=edge.call_count,
            p95_latency=edge.p95_latency,
            error_rate=edge.error_rate,
            static_data=edge.static_data
        )
        for edge in edges
    ]
    
    # Get mapping issues for this service
    mapping_issues_query = select(MappingIssue).where(
        MappingIssue.scan_run_id == scan_id
        # You might want to filter by service context here
    )
    mapping_issues_result = await db.execute(mapping_issues_query)
    mapping_issues = mapping_issues_result.scalars().all()
    
    mapping_issue_infos = [
        MappingIssueInfo(
            id=issue.id,
            issue_type=issue.issue_type,
            description=issue.description,
            context=issue.context,
            file_path=issue.file_path,
            line_number=issue.line_number,
            created_at=issue.created_at
        )
        for issue in mapping_issues
    ]
    
    # Count modules for service info
    service_info = ServiceInfo(
        id=service.id,
        name=service.name,
        is_target=service.is_target,
        is_external=service.is_external,
        static_risk_score=service.static_risk_score,
        runtime_risk_score=service.runtime_risk_score,
        combined_risk_score=service.combined_risk_score,
        runtime_betweenness_centrality=service.runtime_betweenness_centrality,
        runtime_max_trace_depth=service.runtime_max_trace_depth,
        module_count=len(modules)
    )
    
    return ServiceDetailResponse(
        service=service_info,
        modules=module_infos,
        edges=edge_infos,
        mapping_issues=mapping_issue_infos
    )


@router.get("/{scan_id}/services/{service_name}/roadmap", response_model=ServiceRoadmapInfo)
async def get_service_roadmap(
    scan_id: str,
    service_name: str,
    db: AsyncSession = Depends(get_db)
):
    """Get AI-generated roadmap for a service."""
    
    # Get service
    service_query = select(Service).where(
        Service.scan_run_id == scan_id,
        Service.name == service_name
    )
    service_result = await db.execute(service_query)
    service = service_result.scalar_one_or_none()
    
    if not service:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Service not found"
        )
    
    # Get roadmap
    roadmap_query = select(AIServiceRoadmap).where(
        AIServiceRoadmap.scan_run_id == scan_id,
        AIServiceRoadmap.service_id == service.id
    )
    roadmap_result = await db.execute(roadmap_query)
    roadmap = roadmap_result.scalar_one_or_none()
    
    if not roadmap:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Roadmap not found. Make sure the scan is completed."
        )
    
    return ServiceRoadmapInfo(
        service_id=service.id,
        service_name=service.name,
        roadmap=roadmap.roadmap,
        model_used=roadmap.model_used,
        created_at=roadmap.created_at,
        generation_time_seconds=roadmap.generation_time_seconds
    )


@router.get("/{scan_id}/graph", response_model=GraphInfo)
async def get_scan_graph(
    scan_id: str,
    graph_type: str = "service",
    db: AsyncSession = Depends(get_db)
):
    """Get graph visualization data."""
    
    # Verify scan exists
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found"
        )
    
    # Get graph snapshot
    graph_query = select(GraphSnapshot).where(
        GraphSnapshot.scan_run_id == scan_id,
        GraphSnapshot.graph_type == graph_type
    )
    graph_result = await db.execute(graph_query)
    graph_snapshot = graph_result.scalar_one_or_none()
    
    if not graph_snapshot:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Graph snapshot of type '{graph_type}' not found"
        )
    
    # Convert edges to EdgeInfo format
    edge_infos = []
    for edge_data in graph_snapshot.edges:
        edge_infos.append(EdgeInfo(
            id=edge_data.get("id", ""),
            source_type=graph_type,
            source_id=edge_data["source"],
            target_type=graph_type,
            target_id=edge_data["target"],
            edge_type=edge_data.get("edge_type", "unknown"),
            is_static=edge_data.get("is_static", False),
            is_runtime=edge_data.get("is_runtime", False),
            call_count=edge_data.get("call_count"),
            p95_latency=edge_data.get("p95_latency"),
            error_rate=edge_data.get("error_rate"),
            static_data=edge_data.get("static_data")
        ))
    
    return GraphInfo(
        nodes=graph_snapshot.nodes,
        edges=edge_infos,
        node_count=graph_snapshot.node_count,
        edge_count=graph_snapshot.edge_count,
        strongly_connected_components=graph_snapshot.strongly_connected_components,
        betweenness_centrality=graph_snapshot.betweenness_centrality
    )


@router.get("/{scan_id}/mapping-issues", response_model=List[MappingIssueInfo])
async def get_mapping_issues(
    scan_id: str,
    issue_type: Optional[str] = None,
    db: AsyncSession = Depends(get_db)
):
    """Get mapping issues found during analysis."""
    
    # Verify scan exists
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found"
        )
    
    # Build query
    query = select(MappingIssue).where(MappingIssue.scan_run_id == scan_id)
    
    if issue_type:
        query = query.where(MappingIssue.issue_type == issue_type)
    
    # Execute query
    result = await db.execute(query)
    mapping_issues = result.scalars().all()
    
    return [
        MappingIssueInfo(
            id=issue.id,
            issue_type=issue.issue_type,
            description=issue.description,
            context=issue.context,
            file_path=issue.file_path,
            line_number=issue.line_number,
            created_at=issue.created_at
        )
        for issue in mapping_issues
    ]


@router.delete("/{scan_id}")
async def delete_scan(
    scan_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Delete a scan and all its associated data."""
    
    # Get scan run
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found"
        )
    
    # Delete scan (cascade should handle related records)
    await db.delete(scan_run)
    await db.commit()
    
    return {"message": f"Scan {scan_id} deleted successfully"}


@router.get("/{scan_id}/runtime-graph", response_model=RuntimeGraphResponse)
async def get_runtime_graph(
    scan_id: str,
    db: AsyncSession = Depends(get_db),
):
    """Get the runtime architecture graph for a completed scan."""

    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Scan not found",
        )

    if not scan_run.runtime_snapshot_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Runtime analysis has not completed for this scan",
        )

    snapshot = await db.get(RuntimeSnapshot, scan_run.runtime_snapshot_id)
    if not snapshot or not snapshot.runtime_graph:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Runtime graph data not found. Ensure the scan has completed successfully.",
        )

    graph = snapshot.runtime_graph

    return RuntimeGraphResponse(
        scan_id=scan_id,
        service_name=snapshot.service_name,
        window_start=snapshot.window_start,
        window_end=snapshot.window_end,
        services=[
            RuntimeServiceInfo(
                service_name=s["service_name"],
                fan_in=s["fan_in"],
                fan_out=s["fan_out"],
                betweenness=s["betweenness"],
                in_circular_cluster=s["in_circular_cluster"],
            )
            for s in graph.get("services", [])
        ],
        edges=[
            RuntimeEdgeInfo(
                source=e["source"],
                target=e["target"],
                edge_type=e["edge_type"],
                bidirectional=e.get("bidirectional", False),
                is_inverse_edge=e.get("is_inverse_edge", False),
            )
            for e in graph.get("edges", [])
        ],
        external_dependencies=[
            ExternalDependencyInfo(
                service=d["service"],
                dependency=d["dependency"],
            )
            for d in graph.get("external_dependencies", [])
        ],
        max_trace_depth=graph.get("max_trace_depth", 0),
    )


# ── Roadmap regeneration ──────────────────────────────────────────────────────

async def _regen_roadmaps_background(
    scan_id: str,
    service_name: Optional[str],
    ai_pipeline: AIPipeline,
):
    """Background task: wipe stale roadmap(s) and regenerate via AI pipeline.

    Opens its own DB session so it is fully decoupled from the request session.
    Updates ai_stage_2 in stage_status throughout (queued → running → completed/failed).
    """
    log = _logger.bind(scan_id=scan_id, service=service_name or "all")

    async with AsyncSessionLocal() as db:
        scan_run = await db.get(ScanRun, scan_id)
        if not scan_run:
            log.error("Scan not found during roadmap regeneration")
            return

        def _patch_stage(status_val: str, *, error: Optional[str] = None):
            """Return an updated copy of stage_status with ai_stage_2 patched."""
            ss = dict(scan_run.stage_status or {})
            entry = dict(ss.get("ai_stage_2", {}))
            entry["status"] = status_val
            entry["error"] = error
            if status_val == "running":
                entry["started_at"] = datetime.utcnow().isoformat()
                entry["completed_at"] = None
            elif status_val in ("completed", "failed"):
                entry["completed_at"] = datetime.utcnow().isoformat()
            ss["ai_stage_2"] = entry
            return ss

        try:
            # ── 1. delete stale roadmaps ──────────────────────────────────
            if service_name:
                svc_result = await db.execute(
                    select(Service).where(
                        Service.scan_run_id == scan_id,
                        Service.name == service_name,
                    )
                )
                svc = svc_result.scalar_one_or_none()
                if svc:
                    await db.execute(
                        sql_delete(AIServiceRoadmap).where(
                            AIServiceRoadmap.scan_run_id == scan_id,
                            AIServiceRoadmap.service_id == svc.id,
                        )
                    )
            else:
                await db.execute(
                    sql_delete(AIServiceRoadmap).where(
                        AIServiceRoadmap.scan_run_id == scan_id
                    )
                )
            await db.commit()

            # ── 2. mark running ───────────────────────────────────────────
            scan_run.stage_status = _patch_stage("running")
            await db.commit()
            log.info("Roadmap regeneration running")

            # ── 3. regenerate ─────────────────────────────────────────────
            service_filter = [service_name] if service_name else None
            await ai_pipeline.generate_service_roadmaps(db, scan_run, service_names=service_filter)

            # ── 4. mark completed ─────────────────────────────────────────
            scan_run.stage_status = _patch_stage("completed")
            await db.commit()
            log.info("Roadmap regeneration completed")

        except Exception as exc:
            await db.rollback()
            log.error("Roadmap regeneration failed", error=str(exc), exc_info=True)
            try:
                scan_run.stage_status = _patch_stage("failed", error=str(exc))
                await db.commit()
            except Exception:
                pass


@router.post(
    "/{scan_id}/regenerate-roadmap",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Regenerate service roadmaps",
    tags=["scans"],
)
async def regenerate_roadmap(
    scan_id: str,
    background_tasks: BackgroundTasks,
    service_name: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    ai_pipeline: AIPipeline = Depends(get_ai_pipeline),
):
    """Trigger background regeneration of AI service roadmap(s) for a scan.

    Use this when the `ai_stage_2` stage failed or produced incomplete results.

    - **scan_id** — the scan to regenerate roadmaps for.
    - **service_name** *(optional query param)* — scope regeneration to a single
      service.  When omitted, all target services are regenerated.

    Returns **202 Accepted** immediately.  Poll `GET /scans/{scan_id}` and
    inspect `stage_status.ai_stage_2` to track progress.
    """
    # ── validate scan ─────────────────────────────────────────────────────────
    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scan not found")

    stage_status = scan_run.stage_status or {}

    # Require prerequisite stages to have completed
    for prereq in ("risk_scoring", "module_embeddings", "ai_stage_1"):
        if (stage_status.get(prereq) or {}).get("status") != "completed":
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Cannot regenerate roadmap: prerequisite stage '{prereq}' has not completed.",
            )

    # Reject if already running
    if (stage_status.get("ai_stage_2") or {}).get("status") == "running":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Roadmap regeneration is already in progress for this scan.",
        )

    # ── validate service_name if scoped ──────────────────────────────────────
    if service_name:
        svc_result = await db.execute(
            select(Service).where(
                Service.scan_run_id == scan_id,
                Service.name == service_name,
            )
        )
        if not svc_result.scalar_one_or_none():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Service '{service_name}' not found in scan '{scan_id}'.",
            )

    # ── mark queued so callers can see the request was accepted ───────────────
    ss = dict(stage_status)
    ss["ai_stage_2"] = {
        **ss.get("ai_stage_2", {}),
        "status": "queued",
        "started_at": None,
        "error": None,
    }
    scan_run.stage_status = ss
    await db.commit()

    # ── fire background task ──────────────────────────────────────────────────
    background_tasks.add_task(_regen_roadmaps_background, scan_id, service_name, ai_pipeline)

    scope = f"service '{service_name}'" if service_name else "all target services"
    return {
        "scan_id": scan_id,
        "message": f"Roadmap regeneration queued for {scope}.",
        "service": service_name,
        "ai_stage_2_status": "queued",
    }