"""
AI pipeline for module summaries and service roadmaps
CAT-441
"""
import asyncio
import json
import structlog
from datetime import datetime
from typing import Dict, Any, List, Optional

import openai
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

# Import GitHubClient first to ensure it's available before other imports
from utils.github_client import GitHubClient

from persistence.models import (
    ScanRun, Module, Service, ModuleSummary, AIServiceRoadmap, CodeSnapshot
)
from risk.scorer import RiskScorer
from utils.config import settings

# Import AI components (these import GitHubClient, so import after)
from ai.embeddings import ModuleEmbeddingGenerator  # type: ignore
from ai.stage1_summarizer import Stage1Summarizer  # type: ignore
from ai.retrieval import ModuleRetriever  # type: ignore
from ai.client_factory import make_chat_client, get_chat_model  # type: ignore

logger = structlog.get_logger()


class AIPrompts:
    """AI prompt templates."""
    
    MODULE_SUMMARY_PROMPT = """
You are a senior software architect analyzing a Python module for architectural risks and recommendations.

Module Information:
- Name: {module_name}
- File Path: {file_path}
- Risk Score: {risk_score:.2f}

Code Analysis:
- Classes: {classes_count}
- Functions: {functions_count}
- Dependencies: {dependencies_count}
- HTTP Calls: {http_calls_count}
- Kafka Consumers: {kafka_consumers_count}
- Kafka Producers: {kafka_producers_count}
- Celery Tasks: {celery_tasks_count}

Risk Factors:
{risk_factors}

Key Dependencies:
{dependencies}

External Integrations:
{external_integrations}

Please provide a structured analysis in JSON format with the following fields:
{{
    "summary": "Brief summary of the module's purpose and functionality",
    "architectural_risks": ["List of specific architectural risks"],
    "coupling_issues": ["Issues related to tight coupling"],
    "complexity_concerns": ["Areas of high complexity that need attention"],
    "recommendations": ["Specific actionable recommendations"],
    "refactoring_priority": "high|medium|low",
    "estimated_effort": "Brief estimate of refactoring effort needed"
}}

Focus on architectural concerns, not code style. Be specific and actionable.
"""

    SERVICE_ROADMAP_PROMPT = """
You are a senior distributed systems architect. Analyze this service and create an improvement roadmap.

=== SERVICE OVERVIEW ===
Service Name: {service_name}
Risk Level: {risk_level}
Combined Risk Score: {combined_risk_score:.2f}
Static Risk Score: {static_risk_score:.2f}
Runtime Risk Score: {runtime_risk_score:.2f}

=== SERVICE METRICS ===
Total Modules: {module_count}
High Risk Modules: {high_risk_modules}
Top Risky Modules Analyzed: {top_risky_modules_count}
Connected Services: {connected_services}
Service Dependencies: {service_dependencies}
On Critical Path: {critical_path}
Betweenness Centrality: {betweenness_centrality:.3f}
Max Trace Depth: {max_trace_depth}
Circular Dependencies: {circular_dependencies}

=== RUNTIME METRICS ===
{runtime_metrics}

=== GRAPH METRICS ===
{graph_metrics}

=== BLOATED FILES (CAT-411) ===
{bloated_files}

=== SERVICE ENDPOINTS (CAT-411) ===
{service_endpoints}

=== CODE QUALITY ISSUES (CAT-411) ===
Total Anti-Pattern Count: {total_anti_pattern_count}
{code_quality_summary}

=== MODULE SUMMARIES (Stage-1 Analysis) ===
{module_summaries}

=== SEMANTICALLY RETRIEVED MODULES ===
{retrieved_modules}

=== ANALYSIS INSTRUCTIONS ===
Based on all the above data, analyze the service architecture and create a comprehensive improvement roadmap.

Focus on:
1. Bloated / hard-to-maintain files and what makes them problematic
2. API endpoints that are overly complex (too many dependencies or responsibilities)
3. Code anti-patterns (God classes, long functions, deep nesting, high cyclomatic complexity)
4. Readability and suboptimal code areas identified in module summaries
5. Architectural patterns, coupling, performance, and reliability

Please provide a comprehensive service improvement roadmap in JSON format:
{{
    "executive_summary": "High-level summary for leadership",
    "current_state_assessment": {{
        "strengths": ["Current strengths of the service"],
        "weaknesses": ["Key weaknesses and risks"],
        "architectural_debt": ["Technical debt items"]
    }},
    "choke_points": {{
        "bloated_files": [
            {{
                "file": "file path",
                "reason": "Why it is bloated",
                "impact": "What risk this creates"
            }}
        ],
        "complex_apis": [
            {{
                "endpoint": "METHOD /path",
                "file": "file path",
                "reason": "Why it is complex",
                "impact": "What risk this creates"
            }}
        ],
        "anti_patterns": [
            {{
                "pattern": "Pattern name",
                "location": "file/function",
                "impact": "What risk this creates"
            }}
        ],
        "readability_issues": [
            {{
                "location": "file/function",
                "issue": "Specific readability problem",
                "impact": "Maintenance risk"
            }}
        ]
    }},
    "improvement_roadmap": [
        {{
            "phase": "Phase 1: Immediate (0-3 months)",
            "initiatives": [
                {{
                    "title": "Initiative name",
                    "description": "Detailed description",
                    "priority": "critical|high|medium|low",
                    "effort": "Brief effort estimate",
                    "impact": "Expected business/technical impact",
                    "dependencies": ["Other initiatives this depends on"]
                }}
            ]
        }},
        {{
            "phase": "Phase 2: Short-term (3-6 months)",
            "initiatives": [...]
        }},
        {{
            "phase": "Phase 3: Long-term (6+ months)",
            "initiatives": [...]
        }}
    ],
    "cross_service_coordination": [
        {{
            "affected_service": "Service name",
            "coordination_needed": "Description of coordination required",
            "timeline": "When coordination is needed"
        }}
    ],
    "success_metrics": [
        {{
            "metric": "Metric name",
            "current_value": "Current value if known",
            "target_value": "Target value",
            "measurement_method": "How to measure"
        }}
    ],
    "risk_mitigation": [
        {{
            "risk": "Risk description",
            "mitigation": "Mitigation strategy",
            "contingency": "Backup plan"
        }}
    ]
}}

Be specific, actionable, and reference actual file names, function names, and line numbers from the data above.
"""


class AIPipeline:
    """Two-stage AI pipeline for module summaries and service roadmaps."""
    
    def __init__(self, risk_scorer: RiskScorer, github_client: GitHubClient):
        self.risk_scorer = risk_scorer
        self.github_client = github_client
        self.embedding_generator = ModuleEmbeddingGenerator(github_client)
        self.stage1_summarizer = Stage1Summarizer(github_client)
        self.retriever = ModuleRetriever()
        self.client = make_chat_client()
        self.model = get_chat_model()
        self.logger = logger.bind(component="ai_pipeline")

    async def generate_module_embeddings(self, db: AsyncSession, scan_run: ScanRun):
        """Generate embeddings for all modules (pre-Stage-1)."""
        self.logger.info("Generating module embeddings", scan_id=scan_run.id)

        code_snapshot = await db.get(CodeSnapshot, scan_run.code_snapshot_id)
        if not code_snapshot:
            self.logger.error("Code snapshot not found", scan_id=scan_run.id)
            return

        all_modules = await self._get_all_modules(db, scan_run.id)

        # Extract attributes upfront to avoid lazy-loading issues
        code_snapshot_id = code_snapshot.id
        repo_name = code_snapshot.repo_name
        commit_sha = code_snapshot.commit_sha

        await self.embedding_generator.generate_all_embeddings(
            db, code_snapshot_id, repo_name, commit_sha, all_modules
        )

        self.logger.info(
            "Module embeddings completed",
            scan_id=scan_run.id,
            module_count=len(all_modules)
        )

    async def generate_module_summaries(self, db: AsyncSession, scan_run: ScanRun):
        """Generate AI summaries for top risky modules (Stage-1)."""
        self.logger.info("Starting AI Stage-1 - Module Summaries", scan_id=scan_run.id)

        # Get top 5 risky modules
        top_modules = await self.risk_scorer.get_top_risky_modules(db, scan_run.id, limit=5)

        if not top_modules:
            self.logger.info("No modules found for summarization")
            return

        # Generate summaries using Stage-1 summarizer
        await self.stage1_summarizer.summarize_top_risky_modules(
            db, scan_run, top_modules
        )

        self.logger.info(
            "AI Stage-1 completed",
            scan_id=scan_run.id,
            modules_processed=len(top_modules)
        )

    async def generate_service_roadmaps(
        self,
        db: AsyncSession,
        scan_run: ScanRun,
        service_names: Optional[List[str]] = None,
    ):
        """Generate AI service roadmaps (Stage 2).

        Args:
            service_names: When provided, only regenerate roadmaps for these
                           services.  When None (default), process all target
                           services.
        """
        self.logger.info("Starting AI Stage 2 - Service Roadmaps", scan_id=scan_run.id)

        services = await self._get_services(db, scan_run.id)
        target_services = [s for s in services if s.is_target]

        if service_names is not None:
            target_services = [s for s in target_services if s.name in service_names]

        for service in target_services:
            await self._generate_service_roadmap(db, scan_run, service)

        self.logger.info(
            "AI Stage 2 completed",
            scan_id=scan_run.id,
            services_processed=len(target_services),
        )


    async def _generate_service_roadmap(self, db: AsyncSession, scan_run: ScanRun, service: Service):
        """Generate roadmap for a service."""
        
        start_time = datetime.utcnow()
        
        try:
            context = await self._prepare_service_context(db, scan_run, service)
            
            response = await self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "system",
                        "content": "You are a senior distributed systems architect. Provide roadmap in valid JSON format only."
                    },
                    {
                        "role": "user",
                        "content": AIPrompts.SERVICE_ROADMAP_PROMPT.format(**context)
                    }
                ],
                temperature=0.1,
                max_tokens=2000,
                response_format={"type": "json_object"}
            )

            roadmap_content = response.choices[0].message.content or ""
            roadmap_content = self._strip_markdown_fences(roadmap_content)
            if not roadmap_content:
                raise ValueError("Empty response from AI provider")
            roadmap_json = json.loads(roadmap_content)
            
            # Create AIServiceRoadmap record
            generation_time = (datetime.utcnow() - start_time).total_seconds()
            
            service_roadmap = AIServiceRoadmap(
                scan_run_id=scan_run.id,
                service_id=service.id,
                roadmap=roadmap_json,
                model_used=self.model,
                compressed_graph_context=context,
                generation_time_seconds=generation_time
            )
            
            db.add(service_roadmap)
            await db.commit()
            
            self.logger.info(
                "Service roadmap generated",
                service_name=service.name,
                generation_time=generation_time
            )
            
        except Exception as e:
            self.logger.error(
                "Failed to generate service roadmap",
                service_name=service.name,
                error=str(e)
            )


    async def _prepare_service_context(self, db: AsyncSession, scan_run: ScanRun, service: Service) -> Dict[str, Any]:
        """Prepare context for service roadmap generation (Stage-2).
        
        Uses:
        - Module summaries from Stage-1
        - Semantic retrieval to find relevant modules
        - Graph metrics from graph snapshots
        - Service risk scores
        """
        modules = await self._get_service_modules(db, service.id)
        module_summaries = await self._get_module_summaries(db, scan_run.id, service.id)
        graph_data = await self._get_service_graph_data(db, scan_run.id, service.name)

        # Pre-fetch module lookup to avoid lazy-loading
        module_name_by_id = {m.id: m.name for m in modules}
        module_by_id = {m.id: m for m in modules}

        # Get top risky modules
        top_risky_modules = sorted(
            modules, 
            key=lambda m: m.risk_score or 0.0, 
            reverse=True
        )[:5]

        # Use semantic retrieval to find relevant modules
        # Generate queries based on service name and business domain
        retrieval_queries = self._generate_retrieval_queries(service, module_summaries)
        retrieved_modules = await self.retriever.retrieve_modules_for_stage2(
            db, scan_run.id, retrieval_queries, top_k_per_query=3
        )

        combined_score = service.combined_risk_score or 0.0
        if combined_score > 0.7:
            risk_level = "High"
        elif combined_score > 0.4:
            risk_level = "Medium"
        else:
            risk_level = "Low"

        # Format module summaries (Stage-1 structured format)
        formatted_summaries = []
        for summary in module_summaries:
            summary_data = summary.summary
            module_name = module_name_by_id.get(summary.module_id, "unknown")
            module = module_by_id.get(summary.module_id)
            risk_score = module.risk_score if module else None
            
            formatted_summaries.append(
                f"=== Module: {module_name} ===\n"
                f"Risk Score: {f'{risk_score:.2f}' if risk_score else 'N/A'}\n"
                f"Primary Responsibility: {summary_data.get('primary_responsibility', 'N/A')}\n"
                f"Business Domain: {summary_data.get('business_domain', 'N/A')}\n"
                f"Complexity: {summary_data.get('complexity_assessment', 'N/A')}\n"
                f"External Dependencies: {', '.join(summary_data.get('external_dependencies', []))}\n"
                f"Notes: {summary_data.get('notes', 'N/A')}\n"
            )

        # Format retrieved modules
        retrieved_context = []
        for query, retrieved in retrieved_modules.items():
            if retrieved:
                retrieved_context.append(f"\n--- Relevant modules for '{query}' ---")
                for mod in retrieved:
                    retrieved_context.append(
                        f"  • {mod['module_name']} (similarity: {mod['similarity_score']:.3f})"
                    )

        # Format graph metrics
        graph_metrics_text = self._format_graph_metrics(graph_data, service)
        
        # CAT-411: bloated files
        bloated = [
            m for m in modules
            if (m.line_count or 0) > 300
            or (m.code_quality_metrics or {}).get('is_large_file')
        ]
        bloated_lines = [
            f"- {m.file_path} ({m.line_count or '?'} lines, "
            f"{(m.code_quality_metrics or {}).get('anti_pattern_count', 0)} anti-patterns)"
            for m in sorted(bloated, key=lambda x: x.line_count or 0, reverse=True)[:10]
        ]

        # CAT-411: all detected endpoints across this service
        all_endpoints: List[Dict[str, Any]] = []
        for m in modules:
            for ep in (m.endpoints or []):
                all_endpoints.append({**ep, 'file': m.file_path})
        endpoint_lines = [
            f"- {ep['method']} {ep['path']} in {ep['file']}:{ep['line']} "
            f"[handler: {ep['handler']}, params: {ep.get('param_count', '?')}]"
            for ep in all_endpoints
        ]

        # CAT-411: aggregated code quality summary
        total_anti_pattern_count = sum(
            (m.code_quality_metrics or {}).get('anti_pattern_count', 0)
            for m in modules
        )
        cq_lines: List[str] = []
        for m in modules:
            qm = m.code_quality_metrics or {}
            issues = []
            for lf in qm.get('large_functions', [])[:2]:
                issues.append(f"large fn '{lf['name']}' ({lf['lines']} lines)")
            for lc in qm.get('large_classes', [])[:1]:
                issues.append(f"god class '{lc['name']}' ({lc['method_count']} methods)")
            for hc in qm.get('high_complexity_functions', [])[:2]:
                issues.append(f"high CC '{hc['name']}' (CC={hc['complexity']})")
            for dn in qm.get('deep_nesting_functions', [])[:1]:
                issues.append(f"deep nesting '{dn['name']}' (depth={dn['depth']})")
            if issues:
                cq_lines.append(f"  {m.file_path}: " + "; ".join(issues))

        return {
            'service_name': service.name,
            'risk_level': risk_level,
            'static_risk_score': service.static_risk_score or 0.0,
            'runtime_risk_score': service.runtime_risk_score or 0.0,
            'combined_risk_score': combined_score,
            'module_count': len(modules),
            'high_risk_modules': len([m for m in modules if (m.risk_score or 0.0) > 0.7]),
            'top_risky_modules_count': len(top_risky_modules),
            'connected_services': ', '.join(graph_data.get('connected_services', [])) or 'None',
            'service_dependencies': ', '.join(graph_data.get('dependencies', [])) or 'None',
            'critical_path': 'Yes' if graph_data.get('critical_path') else 'No',
            'runtime_metrics': self._format_runtime_metrics(graph_data.get('runtime_metrics', {})),
            'module_summaries': '\n\n'.join(formatted_summaries) or 'No module summaries available',
            'retrieved_modules': '\n'.join(retrieved_context) if retrieved_context else 'No additional modules retrieved',
            'graph_metrics': graph_metrics_text,
            'betweenness_centrality': service.runtime_betweenness_centrality or 0.0,
            'max_trace_depth': service.runtime_max_trace_depth or 0,
            'circular_dependencies': ', '.join(graph_data.get('circular_dependencies', [])) or 'None',
            # CAT-411
            'bloated_files': '\n'.join(bloated_lines) if bloated_lines else 'None detected',
            'service_endpoints': '\n'.join(endpoint_lines) if endpoint_lines else 'None detected',
            'total_anti_pattern_count': total_anti_pattern_count,
            'code_quality_summary': '\n'.join(cq_lines) if cq_lines else 'No anti-patterns detected',
        }

    def _generate_retrieval_queries(
        self, service: Service, module_summaries: List[ModuleSummary]
    ) -> List[str]:
        """Generate semantic queries based on service and module summaries."""
        queries = []
        
        # Base query from service name
        queries.append(f"{service.name} functionality")
        
        # Extract business domains from module summaries
        domains = set()
        for summary in module_summaries:
            domain = summary.summary.get('business_domain', '')
            if domain and domain != 'N/A':
                domains.add(domain)
        
        # Add domain-specific queries
        for domain in list(domains)[:3]:  # Limit to 3 domains
            queries.append(f"{domain} logic")
        
        # Add common architectural queries
        queries.extend([
            "error handling",
            "data processing",
            "external integrations"
        ])
        
        return queries[:5]  # Limit to 5 queries total

    def _format_graph_metrics(self, graph_data: Dict[str, Any], service: Service) -> str:
        """Format graph metrics for prompt."""
        lines = []
        
        if graph_data.get('betweenness_centrality'):
            lines.append(f"Betweenness Centrality: {service.runtime_betweenness_centrality or 0.0:.3f}")
        
        if graph_data.get('max_trace_depth'):
            lines.append(f"Max Trace Depth: {service.runtime_max_trace_depth or 0}")
        
        if graph_data.get('circular_dependencies'):
            lines.append(f"Circular Dependencies: {len(graph_data['circular_dependencies'])} detected")
        
        if graph_data.get('consumer_sync_calls'):
            lines.append(f"Consumer Sync Calls: {len(graph_data['consumer_sync_calls'])} detected")
        
        if graph_data.get('multi_service_fanout'):
            lines.append(f"Multi-Service Fanout: {len(graph_data['multi_service_fanout'])} services")
        
        return '\n'.join(lines) if lines else 'No graph metrics available'

    def _format_runtime_metrics(self, metrics: Dict[str, Any]) -> str:
        """Format runtime metrics for prompt."""
        if not metrics:
            return 'No runtime metrics available'
        
        lines = []
        if 'avg_latency' in metrics:
            lines.append(f"Average Latency: {metrics['avg_latency']}ms")
        if 'error_rate' in metrics:
            lines.append(f"Error Rate: {metrics['error_rate']:.2%}")
        if 'throughput' in metrics:
            lines.append(f"Throughput: {metrics['throughput']} req/s")
        
        return '\n'.join(lines) if lines else 'No runtime metrics available'

    @staticmethod
    def _strip_markdown_fences(content: str) -> str:
        """Strip markdown code fences that models sometimes wrap JSON in."""
        content = content.strip()
        if content.startswith("```"):
            # Remove opening fence (```json or just ```)
            content = content[content.index("\n") + 1:] if "\n" in content else ""
        if content.endswith("```"):
            content = content[: content.rfind("```")]
        return content.strip()

    async def _get_all_modules(self, db: AsyncSession, scan_run_id: str) -> List[Module]:
        result = await db.execute(select(Module).where(Module.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_services(self, db: AsyncSession, scan_run_id: str) -> List[Service]:
        result = await db.execute(select(Service).where(Service.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_service_modules(self, db: AsyncSession, service_id: str) -> List[Module]:
        result = await db.execute(select(Module).where(Module.service_id == service_id))
        return result.scalars().all()

    async def _get_module_summaries(self, db: AsyncSession, scan_run_id: str, service_id: str) -> List[ModuleSummary]:
        result = await db.execute(
            select(ModuleSummary).where(ModuleSummary.scan_run_id == scan_run_id)
        )
        return result.scalars().all()

    async def _get_service_graph_data(self, db: AsyncSession, scan_run_id: str, service_name: str) -> Dict[str, Any]:
        """Get service graph data from graph snapshots."""
        from persistence.models import GraphSnapshot, Edge
        
        # Get service graph snapshot
        result = await db.execute(
            select(GraphSnapshot).where(
                GraphSnapshot.scan_run_id == scan_run_id,
                GraphSnapshot.graph_type == 'service'
            )
        )
        service_graph_snapshot = result.scalar_one_or_none()

        # Get edges for this service
        edges_result = await db.execute(
            select(Edge).where(
                Edge.scan_run_id == scan_run_id,
                Edge.source_type == 'service',
                Edge.source_id == service_name
            )
        )
        outgoing_edges = edges_result.scalars().all()

        edges_result_incoming = await db.execute(
            select(Edge).where(
                Edge.scan_run_id == scan_run_id,
                Edge.target_type == 'service',
                Edge.target_id == service_name
            )
        )
        incoming_edges = edges_result_incoming.scalars().all()

        # Extract connected services
        connected_services = set()
        dependencies = set()
        
        for edge in outgoing_edges:
            connected_services.add(edge.target_id)
            dependencies.add(edge.target_id)
        
        for edge in incoming_edges:
            connected_services.add(edge.source_id)

        # Get graph metrics from snapshot
        circular_deps = []
        consumer_sync_calls = []
        multi_service_fanout = []
        betweenness_value = 0.0
        max_depth = 0
        
        if service_graph_snapshot:
            # Safely access JSON columns (these are not relationships, so no async issues)
            sccs = service_graph_snapshot.strongly_connected_components or []
            if isinstance(sccs, list):
                circular_deps = [scc for scc in sccs if isinstance(scc, list) and len(scc) > 1 and service_name in scc]
            
            # Check for multi-service fanout
            if len(dependencies) >= 3:
                multi_service_fanout.append({
                    'source_service': service_name,
                    'target_services': list(dependencies),
                    'fanout_count': len(dependencies)
                })
            
            # Safely extract betweenness centrality
            if service_graph_snapshot.betweenness_centrality and isinstance(service_graph_snapshot.betweenness_centrality, dict):
                betweenness_value = service_graph_snapshot.betweenness_centrality.get(service_name, 0.0)
            
            # Safely extract max trace depth
            if service_graph_snapshot.max_trace_depth is not None:
                max_depth = service_graph_snapshot.max_trace_depth

        # Check for consumer sync calls (Kafka consumers making HTTP calls)
        # Query modules for this service once to avoid async issues
        service_result = await db.execute(
            select(Service).where(
                Service.scan_run_id == scan_run_id,
                Service.name == service_name
            )
        )
        service_obj = service_result.scalar_one_or_none()
        
        if service_obj:
            modules_result = await db.execute(
                select(Module).where(
                    Module.scan_run_id == scan_run_id,
                    Module.service_id == service_obj.id
                )
            )
            service_modules = modules_result.scalars().all()
            
            # Check if this service has Kafka consumers
            has_kafka_consumers = any(
                module.kafka_consumers for module in service_modules
            )
            
            # Check edges for consumer sync calls
            if has_kafka_consumers:
                for edge in outgoing_edges:
                    if edge.edge_type == 'http':
                        consumer_sync_calls.append({
                            'consumer_service': service_name,
                            'target_service': edge.target_id,
                            'call_type': 'http'
                        })

        # Calculate if service is on critical path (high betweenness centrality)
        critical_path = betweenness_value > 0.1

        return {
            'connected_services': list(connected_services),
            'dependencies': list(dependencies),
            'critical_path': critical_path,
            'runtime_metrics': {},  # Would be populated from runtime snapshot
            'circular_dependencies': circular_deps,
            'consumer_sync_calls': consumer_sync_calls,
            'multi_service_fanout': multi_service_fanout,
            'betweenness_centrality': betweenness_value,
            'max_trace_depth': max_depth
        }