"""
Risk scoring algorithms for services and modules
CAT-441
"""
import structlog
from typing import Dict, Any, List, Tuple
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from persistence.models import ScanRun, Service, Module, Edge

logger = structlog.get_logger()


@dataclass
class RiskFactors:
    """Risk factors for scoring."""
    complexity_score: float = 0.0
    dependency_score: float = 0.0
    external_calls_score: float = 0.0
    centrality_score: float = 0.0
    runtime_score: float = 0.0
    error_rate_score: float = 0.0


class RiskScorer:
    """Risk scoring engine for services and modules."""
    
    def __init__(self):
        self.logger = logger.bind(component="risk_scorer")

    async def calculate_risk_scores(self, db: AsyncSession, scan_run: ScanRun):
        """Calculate risk scores for all services and modules."""
        self.logger.info("Calculating risk scores", scan_id=scan_run.id)
        await self._calculate_module_risk_scores(db, scan_run)
        await self._calculate_service_risk_scores(db, scan_run)
        self.logger.info("Risk scoring completed", scan_id=scan_run.id)

    async def _calculate_module_risk_scores(self, db: AsyncSession, scan_run: ScanRun):
        """Calculate risk scores for modules."""
        modules = await self._get_modules(db, scan_run.id)

        for module in modules:
            risk_factors = self._calculate_module_risk_factors(module)
            risk_score = self._compute_module_risk_score(risk_factors)
            module.risk_score = risk_score
            module.risk_factors = {
                'complexity_score': risk_factors.complexity_score,
                'dependency_score': risk_factors.dependency_score,
                'external_calls_score': risk_factors.external_calls_score,
                'total_score': risk_score
            }
            self.logger.debug(
                "Module risk calculated",
                module_name=module.name,
                risk_score=risk_score,
            )

        await db.commit()

    async def _calculate_service_risk_scores(self, db: AsyncSession, scan_run: ScanRun):
        """Calculate risk scores for services."""
        services = await self._get_services(db, scan_run.id)

        for service in services:
            static_risk_factors = await self._calculate_service_static_risk_factors(db, service, scan_run)
            runtime_risk_factors = await self._calculate_service_runtime_risk_factors(db, service, scan_run)
            static_score = self._compute_service_static_score(static_risk_factors)
            runtime_score = self._compute_service_runtime_score(runtime_risk_factors)
            combined_score = self._compute_combined_service_score(static_score, runtime_score)
            service.static_risk_score = static_score
            service.runtime_risk_score = runtime_score
            service.combined_risk_score = combined_score
            self.logger.debug(
                "Service risk calculated",
                service_name=service.name,
                combined_score=combined_score,
            )

        await db.commit()

    def _calculate_module_risk_factors(self, module: Module) -> RiskFactors:
        """Calculate risk factors for a module."""
        risk_factors = RiskFactors()
        
        # Complexity score based on AST analysis
        ast_data = module.ast_data or {}
        classes_count = len(ast_data.get('classes', []))
        functions_count = len(ast_data.get('functions', []))
        
        # Higher complexity = higher risk
        risk_factors.complexity_score = min(1.0, (classes_count + functions_count) / 20.0)
        
        # Dependency score
        dependencies_count = len(module.dependencies or [])
        risk_factors.dependency_score = min(1.0, dependencies_count / 10.0)
        
        # External calls score
        http_calls_count = len(module.http_calls or [])
        kafka_calls_count = len(module.kafka_consumers or []) + len(module.kafka_producers or [])
        celery_tasks_count = len(module.celery_tasks or [])
        
        total_external_calls = http_calls_count + kafka_calls_count + celery_tasks_count
        risk_factors.external_calls_score = min(1.0, total_external_calls / 5.0)
        
        return risk_factors

    async def _calculate_service_static_risk_factors(self, db: AsyncSession, service: Service, scan_run: ScanRun) -> RiskFactors:
        """Calculate static risk factors for a service."""
        risk_factors = RiskFactors()
        modules = await self._get_service_modules(db, service.id)
        
        if not modules:
            return risk_factors
        
        # Aggregate module complexity
        total_complexity = sum(module.risk_score or 0.0 for module in modules)
        avg_complexity = total_complexity / len(modules)
        risk_factors.complexity_score = min(1.0, avg_complexity)
        
        # Count total external dependencies
        all_dependencies = set()
        total_external_calls = 0
        
        for module in modules:
            all_dependencies.update(module.dependencies or [])
            total_external_calls += (
                len(module.http_calls or []) +
                len(module.kafka_consumers or []) +
                len(module.kafka_producers or []) +
                len(module.celery_tasks or [])
            )
        
        risk_factors.dependency_score = min(1.0, len(all_dependencies) / 20.0)
        risk_factors.external_calls_score = min(1.0, total_external_calls / 10.0)
        
        return risk_factors

    async def _calculate_service_runtime_risk_factors(self, db: AsyncSession, service: Service, scan_run: ScanRun) -> RiskFactors:
        """Calculate runtime risk factors for a service."""
        risk_factors = RiskFactors()
        risk_factors.centrality_score = service.runtime_betweenness_centrality or 0.0
        runtime_edges = await self._get_service_runtime_edges(db, service.name, scan_run.id)
        
        if runtime_edges:
            # Calculate average error rate
            total_error_rate = sum(edge.error_rate or 0.0 for edge in runtime_edges)
            avg_error_rate = total_error_rate / len(runtime_edges)
            risk_factors.error_rate_score = min(1.0, avg_error_rate * 10.0)  # Scale error rate
            
            # Calculate latency-based risk
            total_latency = sum(edge.p95_latency or 0.0 for edge in runtime_edges)
            avg_latency = total_latency / len(runtime_edges)
            risk_factors.runtime_score = min(1.0, avg_latency / 1000000.0)  # Convert from microseconds
        
        return risk_factors

    def _compute_module_risk_score(self, risk_factors: RiskFactors) -> float:
        """Compute overall module risk score."""
        # Weighted combination of risk factors
        weights = {
            'complexity': 0.3,
            'dependencies': 0.3,
            'external_calls': 0.4
        }
        
        score = (
            weights['complexity'] * risk_factors.complexity_score +
            weights['dependencies'] * risk_factors.dependency_score +
            weights['external_calls'] * risk_factors.external_calls_score
        )
        
        return min(1.0, score)

    def _compute_service_static_score(self, risk_factors: RiskFactors) -> float:
        """Compute static risk score for service."""
        weights = {
            'complexity': 0.4,
            'dependencies': 0.3,
            'external_calls': 0.3
        }
        
        score = (
            weights['complexity'] * risk_factors.complexity_score +
            weights['dependencies'] * risk_factors.dependency_score +
            weights['external_calls'] * risk_factors.external_calls_score
        )
        
        return min(1.0, score)

    def _compute_service_runtime_score(self, risk_factors: RiskFactors) -> float:
        """Compute runtime risk score for service."""
        weights = {
            'centrality': 0.4,
            'error_rate': 0.4,
            'latency': 0.2
        }
        
        score = (
            weights['centrality'] * risk_factors.centrality_score +
            weights['error_rate'] * risk_factors.error_rate_score +
            weights['latency'] * risk_factors.runtime_score
        )
        
        return min(1.0, score)

    def _compute_combined_service_score(self, static_score: float, runtime_score: float) -> float:
        """Compute combined service risk score."""
        # Weighted combination favoring runtime data when available
        static_weight = 0.3 if runtime_score > 0 else 1.0
        runtime_weight = 0.7 if runtime_score > 0 else 0.0
        
        combined = static_weight * static_score + runtime_weight * runtime_score
        return min(1.0, combined)

    async def get_top_risky_modules(self, db: AsyncSession, scan_run_id: str, limit: int = 5) -> List[Module]:
        """Get top risky modules for AI summarization."""
        modules = await self._get_modules(db, scan_run_id)
        
        # Sort by risk score descending
        sorted_modules = sorted(
            modules, 
            key=lambda m: m.risk_score or 0.0, 
            reverse=True
        )
        
        return sorted_modules[:limit]

    async def get_service_risk_summary(self, service_id: str) -> Dict[str, Any]:
        """Get risk summary for a service."""
        service = await self._get_service(service_id)
        modules = await self._get_service_modules(service_id)
        
        # Calculate risk distribution
        risk_distribution = {
            'low': 0,    # 0.0 - 0.3
            'medium': 0, # 0.3 - 0.7
            'high': 0    # 0.7 - 1.0
        }
        
        for module in modules:
            risk_score = module.risk_score or 0.0
            if risk_score < 0.3:
                risk_distribution['low'] += 1
            elif risk_score < 0.7:
                risk_distribution['medium'] += 1
            else:
                risk_distribution['high'] += 1
        
        return {
            'service_name': service.name,
            'static_risk_score': service.static_risk_score,
            'runtime_risk_score': service.runtime_risk_score,
            'combined_risk_score': service.combined_risk_score,
            'total_modules': len(modules),
            'risk_distribution': risk_distribution,
            'top_risky_modules': [
                {
                    'name': module.name,
                    'file_path': module.file_path,
                    'risk_score': module.risk_score
                }
                for module in sorted(modules, key=lambda m: m.risk_score or 0.0, reverse=True)[:5]
            ]
        }

    async def _get_modules(self, db: AsyncSession, scan_run_id: str) -> List[Module]:
        result = await db.execute(select(Module).where(Module.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_services(self, db: AsyncSession, scan_run_id: str) -> List[Service]:
        result = await db.execute(select(Service).where(Service.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_service_modules(self, db: AsyncSession, service_id: str) -> List[Module]:
        result = await db.execute(select(Module).where(Module.service_id == service_id))
        return result.scalars().all()

    async def _get_service_runtime_edges(self, db: AsyncSession, service_name: str, scan_run_id: str) -> List[Edge]:
        result = await db.execute(
            select(Edge).where(
                Edge.scan_run_id == scan_run_id,
                Edge.is_runtime.is_(True),
                Edge.source_id == service_name
            )
        )
        return result.scalars().all()