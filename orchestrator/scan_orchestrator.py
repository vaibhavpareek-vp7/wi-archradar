"""
Core scan orchestrator for AIP
Manages the complete scan workflow with stage tracking and resume logic
CAT-441
"""
import asyncio
import structlog
from datetime import datetime
from typing import Dict, Any, Optional, List
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy import select

from persistence.models import ScanRun, CodeSnapshot, RuntimeSnapshot
from utils.github_client import GitHubClient
from static_analysis.graph_engine import StaticGraphEngine
from runtime_analysis.elastic_client import ElasticClient
from graph.analyzer import GraphAnalyzer
from risk.scorer import RiskScorer
from ai.pipeline import AIPipeline

logger = structlog.get_logger()


class ScanStage:
    """Enum for scan stages."""
    GITHUB_CLONE = "github_clone"
    STATIC_ANALYSIS = "static_analysis"
    RUNTIME_ANALYSIS = "runtime_analysis"
    GRAPH_CONSTRUCTION = "graph_construction"
    RISK_SCORING = "risk_scoring"
    AI_STAGE_1 = "ai_stage_1"  # Module summaries
    AI_STAGE_2 = "ai_stage_2"  # Service roadmaps
    FINALIZATION = "finalization"


class ScanOrchestrator:
    """Orchestrates the complete scan workflow."""
    
    def __init__(
        self,
        session_factory: async_sessionmaker,
        github_client: GitHubClient,
        static_engine: StaticGraphEngine,
        elastic_client: ElasticClient,
        graph_analyzer: GraphAnalyzer,
        risk_scorer: RiskScorer,
        ai_pipeline: AIPipeline
    ):
        self.session_factory = session_factory
        self.github_client = github_client
        self.static_engine = static_engine
        self.elastic_client = elastic_client
        self.graph_analyzer = graph_analyzer
        self.risk_scorer = risk_scorer
        self.ai_pipeline = ai_pipeline
        self.logger = logger.bind(component="scan_orchestrator")

    async def start_scan(
        self,
        repo_url: str,
        branch: str,
        target_service: str,
        apm_service_name: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None
    ) -> str:
        """Start a new scan or resume an existing one."""

        async with self.session_factory() as db:
            # First, try to get or create code snapshot
            code_snapshot = await self._get_or_create_code_snapshot(db, repo_url, branch)

            # Check for existing incomplete scan
            scan_run = await self._get_incomplete_scan(db, code_snapshot.id, target_service)

            if scan_run:
                scan_id = scan_run.id
                self.logger.info(
                    "Resuming existing scan",
                    scan_id=scan_id,
                    repo_name=code_snapshot.repo_name,
                    commit_sha=code_snapshot.commit_sha
                )
            else:
                # Create new scan run
                merged_config = {**(config or {})}
                if apm_service_name:
                    merged_config["apm_service_name"] = apm_service_name

                scan_run = ScanRun(
                    code_snapshot_id=code_snapshot.id,
                    target_service=target_service,
                    config=merged_config,
                    status="running",
                    started_at=datetime.utcnow(),
                    stage_status=self._initialize_stage_status()
                )
                db.add(scan_run)
                await db.commit()
                await db.refresh(scan_run)
                scan_id = scan_run.id

                self.logger.info(
                    "Started new scan",
                    scan_id=scan_id,
                    repo_name=code_snapshot.repo_name,
                    commit_sha=code_snapshot.commit_sha
                )

        # Background task opens its own fresh session
        asyncio.create_task(self._execute_scan(scan_id))

        return scan_id

    async def _execute_scan(self, scan_id: str):
        """Execute the complete scan workflow in its own session."""
        scan_logger = self.logger.bind(scan_id=scan_id)

        async with self.session_factory() as db:
            scan_run = await db.get(ScanRun, scan_id)
            if not scan_run:
                scan_logger.error("Scan run not found")
                return

            try:
                stages = [
                    (ScanStage.GITHUB_CLONE, self._execute_github_clone),
                    (ScanStage.STATIC_ANALYSIS, self._execute_static_analysis),
                    (ScanStage.RUNTIME_ANALYSIS, self._execute_runtime_analysis),
                    (ScanStage.GRAPH_CONSTRUCTION, self._execute_graph_construction),
                    (ScanStage.RISK_SCORING, self._execute_risk_scoring),
                    ("module_embeddings", self._execute_module_embeddings),
                    (ScanStage.AI_STAGE_1, self._execute_ai_stage_1),
                    (ScanStage.AI_STAGE_2, self._execute_ai_stage_2),
                    (ScanStage.FINALIZATION, self._execute_finalization)
                ]

                for stage_name, stage_func in stages:
                    if await self._is_stage_completed(scan_run, stage_name):
                        scan_logger.info(f"Skipping completed stage: {stage_name}")
                        continue

                    scan_logger.info(f"Starting stage: {stage_name}")
                    await self._mark_stage_started(db, scan_run, stage_name)

                    try:
                        await stage_func(db, scan_run)
                        await self._mark_stage_completed(db, scan_run, stage_name)
                        scan_logger.info(f"Completed stage: {stage_name}")

                    except Exception as e:
                        error_msg = str(e) or f"{type(e).__name__}"
                        await self._mark_stage_failed(db, scan_run, stage_name, error_msg)
                        scan_logger.error(f"Stage failed: {stage_name}", error=error_msg, exc_info=True)
                        raise

                scan_run.status = "completed"
                scan_run.completed_at = datetime.utcnow()
                await db.commit()
                scan_logger.info("Scan completed successfully")

            except Exception as e:
                # Rollback any pending/failed transaction before writing failure status
                await db.rollback()
                error_msg = str(e) or f"{type(e).__name__}"
                scan_run.status = "failed"
                scan_run.error_message = error_msg
                scan_run.completed_at = datetime.utcnow()
                await db.commit()
                scan_logger.error("Scan failed", error=error_msg, exc_info=True)

    async def _get_or_create_code_snapshot(self, db: AsyncSession, repo_url: str, branch: str) -> CodeSnapshot:
        """Get existing code snapshot or create a new one."""
        repo_name = self.github_client.extract_repo_name(repo_url)
        commit_sha = await self.github_client.get_commit_sha(repo_url, branch)

        result = await db.execute(
            select(CodeSnapshot).where(
                CodeSnapshot.repo_name == repo_name,
                CodeSnapshot.commit_sha == commit_sha
            )
        )
        existing = result.scalar_one_or_none()

        if existing:
            return existing

        snapshot = CodeSnapshot(
            repo_name=repo_name,
            commit_sha=commit_sha,
            branch=branch
        )
        db.add(snapshot)
        await db.commit()
        await db.refresh(snapshot)

        return snapshot

    async def _get_incomplete_scan(self, db: AsyncSession, code_snapshot_id: str, target_service: str) -> Optional[ScanRun]:
        """Get existing incomplete scan for the same snapshot and service."""
        return None

    def _initialize_stage_status(self) -> Dict[str, Any]:
        """Initialize stage status tracking."""
        stages = [
            ScanStage.GITHUB_CLONE,
            ScanStage.STATIC_ANALYSIS,
            ScanStage.RUNTIME_ANALYSIS,
            ScanStage.GRAPH_CONSTRUCTION,
            ScanStage.RISK_SCORING,
            "module_embeddings",
            ScanStage.AI_STAGE_1,
            ScanStage.AI_STAGE_2,
            ScanStage.FINALIZATION
        ]
        
        return {
            stage: {
                "status": "pending",
                "started_at": None,
                "completed_at": None,
                "error": None
            }
            for stage in stages
        }

    async def _is_stage_completed(self, scan_run: ScanRun, stage: str) -> bool:
        """Check if a stage is already completed."""
        stage_info = scan_run.stage_status.get(stage, {})
        return stage_info.get("status") == "completed"

    async def _mark_stage_started(self, db: AsyncSession, scan_run: ScanRun, stage: str):
        """Mark a stage as started."""
        stage_status = scan_run.stage_status.copy()
        stage_status[stage] = {
            **stage_status.get(stage, {}),
            "status": "running",
            "started_at": datetime.utcnow().isoformat(),
            "error": None
        }
        scan_run.stage_status = stage_status
        await db.commit()

    async def _mark_stage_completed(self, db: AsyncSession, scan_run: ScanRun, stage: str):
        """Mark a stage as completed."""
        stage_status = scan_run.stage_status.copy()
        stage_status[stage] = {
            **stage_status.get(stage, {}),
            "status": "completed",
            "completed_at": datetime.utcnow().isoformat()
        }
        scan_run.stage_status = stage_status
        await db.commit()

    async def _mark_stage_failed(self, db: AsyncSession, scan_run: ScanRun, stage: str, error: str):
        """Mark a stage as failed."""
        await db.rollback()
        stage_status = scan_run.stage_status.copy()
        stage_status[stage] = {
            **stage_status.get(stage, {}),
            "status": "failed",
            "completed_at": datetime.utcnow().isoformat(),
            "error": error
        }
        scan_run.stage_status = stage_status
        await db.commit()

    # Stage execution methods — each receives the active db session

    async def _execute_github_clone(self, db: AsyncSession, scan_run: ScanRun):
        """Execute GitHub clone stage."""
        from persistence.models import CodeSnapshot
        code_snapshot = await db.get(CodeSnapshot, scan_run.code_snapshot_id)
        await self.github_client.clone_repo(
            code_snapshot.repo_name,
            code_snapshot.commit_sha
        )

    async def _execute_static_analysis(self, db: AsyncSession, scan_run: ScanRun):
        """Execute static analysis stage."""
        await self.static_engine.analyze_repository(db, scan_run)

    async def _execute_runtime_analysis(self, db: AsyncSession, scan_run: ScanRun):
        """Execute runtime analysis stage."""
        apm_service_name = (scan_run.config or {}).get("apm_service_name") or scan_run.target_service

        runtime_snapshot = await self.elastic_client.get_service_map(
            apm_service_name
        )
        db.add(runtime_snapshot)
        await db.flush()
        scan_run.runtime_snapshot_id = runtime_snapshot.id
        await db.commit()

        await self.elastic_client.create_runtime_edges(db, scan_run.id, runtime_snapshot)

    async def _execute_graph_construction(self, db: AsyncSession, scan_run: ScanRun):
        """Execute graph construction stage."""
        await self.graph_analyzer.build_graphs(db, scan_run)

    async def _execute_risk_scoring(self, db: AsyncSession, scan_run: ScanRun):
        """Execute risk scoring stage."""
        await self.risk_scorer.calculate_risk_scores(db, scan_run)

    async def _execute_module_embeddings(self, db: AsyncSession, scan_run: ScanRun):
        """Execute module embedding generation."""
        await self.ai_pipeline.generate_module_embeddings(db, scan_run)

    async def _execute_ai_stage_1(self, db: AsyncSession, scan_run: ScanRun):
        """Execute AI stage 1 - module summaries."""
        await self.ai_pipeline.generate_module_summaries(db, scan_run)

    async def _execute_ai_stage_2(self, db: AsyncSession, scan_run: ScanRun):
        """Execute AI stage 2 - service roadmaps."""
        await self.ai_pipeline.generate_service_roadmaps(db, scan_run)

    async def _execute_finalization(self, db: AsyncSession, scan_run: ScanRun):
        """Execute finalization stage."""
        await self.graph_analyzer.create_graph_snapshots(db, scan_run)