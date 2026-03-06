"""
API dependencies for AIP
CAT-441
"""
from functools import lru_cache

from orchestrator.scan_orchestrator import ScanOrchestrator
from utils.github_client import GitHubClient
from static_analysis.graph_engine import StaticGraphEngine
from runtime_analysis.elastic_client import ElasticClient
from graph.analyzer import GraphAnalyzer
from risk.scorer import RiskScorer
from ai.pipeline import AIPipeline
from persistence.database import AsyncSessionLocal, async_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, AsyncSession


@lru_cache()
def get_github_client() -> GitHubClient:
    """Get GitHub client instance."""
    return GitHubClient()


@lru_cache()
def get_static_graph_engine() -> StaticGraphEngine:
    """Get static graph engine instance."""
    github_client = get_github_client()
    return StaticGraphEngine(github_client)


@lru_cache()
def get_elastic_client() -> ElasticClient:
    """Get Elastic client instance."""
    return ElasticClient()


@lru_cache()
def get_graph_analyzer() -> GraphAnalyzer:
    """Get graph analyzer instance."""
    return GraphAnalyzer()


@lru_cache()
def get_risk_scorer() -> RiskScorer:
    """Get risk scorer instance."""
    return RiskScorer()


@lru_cache()
def get_ai_pipeline() -> AIPipeline:
    """Get AI pipeline instance."""
    risk_scorer = get_risk_scorer()
    github_client = get_github_client()
    return AIPipeline(risk_scorer, github_client)


@lru_cache()
def get_scan_orchestrator() -> ScanOrchestrator:
    """Get scan orchestrator instance (session factory injected, not a session)."""
    return ScanOrchestrator(
        session_factory=AsyncSessionLocal,
        github_client=get_github_client(),
        static_engine=get_static_graph_engine(),
        elastic_client=get_elastic_client(),
        graph_analyzer=get_graph_analyzer(),
        risk_scorer=get_risk_scorer(),
        ai_pipeline=get_ai_pipeline()
    )