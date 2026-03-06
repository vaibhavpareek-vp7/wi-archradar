"""
Graph analysis algorithms for AIP
CAT-441
"""
import networkx as nx
import structlog
from typing import Dict, Any, List, Tuple, Set
from collections import defaultdict

from sqlalchemy.ext.asyncio import AsyncSession

from persistence.models import (
    ScanRun, Service, Module, Edge, GraphSnapshot
)

logger = structlog.get_logger()


class GraphAnalyzer:
    """Graph analysis and algorithms."""
    
    def __init__(self):
        self.logger = logger.bind(component="graph_analyzer")

    async def build_graphs(self, db: AsyncSession, scan_run: ScanRun):
        """Build service and module graphs from static and runtime data."""

        self.logger.info("Building graphs", scan_id=scan_run.id)

        service_graph = await self._build_service_graph(db, scan_run)
        module_graph = await self._build_module_graph(db, scan_run)

        service_analysis = self._analyze_service_graph(service_graph)
        module_analysis = self._analyze_module_graph(module_graph)

        await self._store_graph_snapshot(db, scan_run, "service", service_graph, service_analysis)
        await self._store_graph_snapshot(db, scan_run, "module", module_graph, module_analysis)

        self.logger.info(
            "Graph analysis completed",
            scan_id=scan_run.id,
            service_nodes=len(service_graph.nodes),
            service_edges=len(service_graph.edges),
            module_nodes=len(module_graph.nodes),
            module_edges=len(module_graph.edges)
        )

    async def _build_service_graph(self, db: AsyncSession, scan_run: ScanRun) -> nx.DiGraph:
        """Build service-level directed graph."""
        graph = nx.DiGraph()

        services = await self._get_services(db, scan_run.id)
        for service in services:
            graph.add_node(
                service.name,
                service_id=service.id,
                is_target=service.is_target,
                is_external=service.is_external,
                static_risk_score=service.static_risk_score or 0.0,
                runtime_risk_score=service.runtime_risk_score or 0.0
            )

        edges = await self._get_service_edges(db, scan_run.id)
        for edge in edges:
            if graph.has_node(edge.source_id) and graph.has_node(edge.target_id):
                graph.add_edge(
                    edge.source_id,
                    edge.target_id,
                    edge_type=edge.edge_type,
                    is_static=edge.is_static,
                    is_runtime=edge.is_runtime,
                    call_count=edge.call_count or 0,
                    p95_latency=edge.p95_latency or 0.0,
                    error_rate=edge.error_rate or 0.0,
                    static_data=edge.static_data
                )

        return graph

    async def _build_module_graph(self, db: AsyncSession, scan_run: ScanRun) -> nx.DiGraph:
        """Build module-level directed graph."""
        graph = nx.DiGraph()

        modules = await self._get_modules(db, scan_run.id)
        services = await self._get_services(db, scan_run.id)
        # Build service_id -> name lookup to avoid lazy-loading the relationship
        service_name_by_id = {s.id: s.name for s in services}

        for module in modules:
            graph.add_node(
                module.name,
                module_id=module.id,
                file_path=module.file_path,
                service_name=service_name_by_id.get(module.service_id, "unknown"),
                risk_score=module.risk_score or 0.0,
                dependencies_count=len(module.dependencies or []),
                http_calls_count=len(module.http_calls or []),
                kafka_consumers_count=len(module.kafka_consumers or []),
                kafka_producers_count=len(module.kafka_producers or []),
                celery_tasks_count=len(module.celery_tasks or [])
            )
        
        # Add module-to-module edges from dependencies
        for module in modules:
            for dependency in module.dependencies or []:
                # Check if dependency is an internal module
                if graph.has_node(dependency):
                    graph.add_edge(
                        module.name,
                        dependency,
                        edge_type="import",
                        is_static=True,
                        is_runtime=False
                    )
        
        return graph

    def _analyze_service_graph(self, graph: nx.DiGraph) -> Dict[str, Any]:
        """Analyze service graph and compute metrics."""
        analysis = {}
        
        # Basic graph metrics
        analysis['node_count'] = len(graph.nodes)
        analysis['edge_count'] = len(graph.edges)
        analysis['is_connected'] = nx.is_weakly_connected(graph)
        
        # Strongly connected components (detect circular dependencies)
        sccs = list(nx.strongly_connected_components(graph))
        analysis['strongly_connected_components'] = [list(scc) for scc in sccs]
        analysis['circular_dependencies'] = [list(scc) for scc in sccs if len(scc) > 1]
        
        # Centrality measures
        if len(graph.nodes) > 0:
            analysis['betweenness_centrality'] = nx.betweenness_centrality(graph)
            analysis['pagerank'] = nx.pagerank(graph, alpha=0.85)
            analysis['in_degree_centrality'] = nx.in_degree_centrality(graph)
            analysis['out_degree_centrality'] = nx.out_degree_centrality(graph)
        else:
            analysis['betweenness_centrality'] = {}
            analysis['pagerank'] = {}
            analysis['in_degree_centrality'] = {}
            analysis['out_degree_centrality'] = {}
        
        # Identify critical services (high betweenness centrality)
        betweenness = analysis['betweenness_centrality']
        if betweenness:
            critical_threshold = 0.1  # Configurable
            analysis['critical_services'] = [
                service for service, centrality in betweenness.items()
                if centrality > critical_threshold
            ]
        else:
            analysis['critical_services'] = []
        
        # Detect service communication patterns
        analysis['consumer_sync_calls'] = self._detect_consumer_sync_calls(graph)
        analysis['multi_service_fanout'] = self._detect_multi_service_fanout(graph)
        
        # Calculate maximum trace depth
        analysis['max_trace_depth'] = self._calculate_max_trace_depth(graph)
        
        return analysis

    def _analyze_module_graph(self, graph: nx.DiGraph) -> Dict[str, Any]:
        """Analyze module graph and compute metrics."""
        analysis = {}

        analysis['node_count'] = len(graph.nodes)
        analysis['edge_count'] = len(graph.edges)

        # SCC — full list and circular-dependency subset
        sccs = list(nx.strongly_connected_components(graph))
        analysis['strongly_connected_components'] = [list(scc) for scc in sccs]
        analysis['circular_dependencies'] = [list(scc) for scc in sccs if len(scc) > 1]

        if len(graph.nodes) > 0:
            in_degrees = dict(graph.in_degree())
            out_degrees = dict(graph.out_degree())

            analysis['avg_dependencies'] = sum(out_degrees.values()) / len(graph.nodes)
            analysis['max_dependencies'] = max(out_degrees.values()) if out_degrees else 0
            analysis['avg_dependents'] = sum(in_degrees.values()) / len(graph.nodes)
            analysis['max_dependents'] = max(in_degrees.values()) if in_degrees else 0

            coupling_threshold = 5
            analysis['highly_coupled_modules'] = [
                module for module, degree in out_degrees.items()
                if degree > coupling_threshold
            ]

            central_threshold = 3
            analysis['central_modules'] = [
                module for module, degree in in_degrees.items()
                if degree > central_threshold
            ]

            analysis['betweenness_centrality'] = nx.betweenness_centrality(graph)
            analysis['pagerank'] = nx.pagerank(graph, alpha=0.85)
            analysis['in_degree_centrality'] = nx.in_degree_centrality(graph)
            analysis['out_degree_centrality'] = nx.out_degree_centrality(graph)
        else:
            analysis['avg_dependencies'] = 0
            analysis['max_dependencies'] = 0
            analysis['avg_dependents'] = 0
            analysis['max_dependents'] = 0
            analysis['highly_coupled_modules'] = []
            analysis['central_modules'] = []
            analysis['betweenness_centrality'] = {}
            analysis['pagerank'] = {}
            analysis['in_degree_centrality'] = {}
            analysis['out_degree_centrality'] = {}

        analysis['max_trace_depth'] = self._calculate_max_trace_depth(graph)

        return analysis

    def _detect_consumer_sync_calls(self, graph: nx.DiGraph) -> List[Dict[str, Any]]:
        """Detect synchronous calls from Kafka consumer services."""
        consumer_sync_calls = []
        
        for source, target, data in graph.edges(data=True):
            # Check if source service has Kafka consumers
            source_node = graph.nodes[source]
            if self._has_kafka_consumers(source, graph):
                # Check if this is an HTTP call
                if data.get('edge_type') == 'http':
                    consumer_sync_calls.append({
                        'consumer_service': source,
                        'target_service': target,
                        'call_type': data.get('edge_type'),
                        'call_count': data.get('call_count', 0)
                    })
        
        return consumer_sync_calls

    def _detect_multi_service_fanout(self, graph: nx.DiGraph) -> List[Dict[str, Any]]:
        """Detect services that fan out to multiple other services."""
        fanout_threshold = 3  # Configurable
        multi_service_fanout = []
        
        for node in graph.nodes:
            out_edges = list(graph.out_edges(node, data=True))
            if len(out_edges) >= fanout_threshold:
                targets = [target for _, target, _ in out_edges]
                multi_service_fanout.append({
                    'source_service': node,
                    'target_services': targets,
                    'fanout_count': len(targets)
                })
        
        return multi_service_fanout

    def _calculate_max_trace_depth(self, graph: nx.DiGraph) -> int:
        """Calculate maximum trace depth in the service graph."""
        if not graph.nodes:
            return 0
        
        # Find all possible paths and return the maximum depth
        max_depth = 0
        
        # Use topological sort if graph is DAG, otherwise use DFS
        if nx.is_directed_acyclic_graph(graph):
            # For DAG, we can use longest path
            try:
                longest_path = nx.dag_longest_path_length(graph)
                max_depth = longest_path + 1
            except:
                max_depth = 1
        else:
            # For graphs with cycles, use DFS with depth limit
            for node in graph.nodes:
                try:
                    depth = self._dfs_max_depth(graph, node, visited=set(), max_depth=10)
                    max_depth = max(max_depth, depth)
                except:
                    continue
        
        return max_depth

    def _dfs_max_depth(self, graph: nx.DiGraph, node: str, visited: Set[str], max_depth: int) -> int:
        """DFS to find maximum depth from a node."""
        if max_depth <= 0 or node in visited:
            return 0
        
        visited.add(node)
        current_max = 0
        
        for neighbor in graph.successors(node):
            depth = self._dfs_max_depth(graph, neighbor, visited.copy(), max_depth - 1)
            current_max = max(current_max, depth)
        
        return current_max + 1

    def _has_kafka_consumers(self, service_name: str, graph: nx.DiGraph) -> bool:
        """Check if a service has Kafka consumers."""
        # This would check the associated modules for Kafka consumer patterns
        # For now, simplified implementation
        return False

    async def _get_services(self, db: AsyncSession, scan_run_id: str) -> List[Service]:
        """Get all services for a scan run."""
        from sqlalchemy import select
        result = await db.execute(select(Service).where(Service.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_modules(self, db: AsyncSession, scan_run_id: str) -> List[Module]:
        """Get all modules for a scan run."""
        from sqlalchemy import select
        result = await db.execute(select(Module).where(Module.scan_run_id == scan_run_id))
        return result.scalars().all()

    async def _get_service_edges(self, db: AsyncSession, scan_run_id: str) -> List[Edge]:
        """Get service-level edges for a scan run."""
        from sqlalchemy import select
        result = await db.execute(
            select(Edge).where(
                Edge.scan_run_id == scan_run_id,
                Edge.source_type == "service"
            )
        )
        return result.scalars().all()

    async def _store_graph_snapshot(
        self,
        db: AsyncSession,
        scan_run: ScanRun,
        graph_type: str,
        graph: nx.DiGraph,
        analysis: Dict[str, Any]
    ):
        """Store graph snapshot to database."""
        nodes = [{"id": node, **data} for node, data in graph.nodes(data=True)]
        edges = [{"source": src, "target": tgt, **data} for src, tgt, data in graph.edges(data=True)]

        snapshot = GraphSnapshot(
            scan_run_id=scan_run.id,
            graph_type=graph_type,
            nodes=nodes,
            edges=edges,
            node_count=len(nodes),
            edge_count=len(edges),
            strongly_connected_components=analysis.get('strongly_connected_components'),
            betweenness_centrality=analysis.get('betweenness_centrality'),
            pagerank=analysis.get('pagerank'),
            in_degree_centrality=analysis.get('in_degree_centrality'),
            out_degree_centrality=analysis.get('out_degree_centrality'),
            max_trace_depth=analysis.get('max_trace_depth')
        )

        db.add(snapshot)
        await db.commit()

    async def create_graph_snapshots(self, db: AsyncSession, scan_run: ScanRun):
        """Ensure graph snapshots exist; rebuild if missing (idempotent finalization guard)."""
        from sqlalchemy import select
        result = await db.execute(
            select(GraphSnapshot).where(GraphSnapshot.scan_run_id == scan_run.id)
        )
        existing = result.scalars().all()
        existing_types = {s.graph_type for s in existing}

        missing = {"service", "module"} - existing_types
        if not missing:
            self.logger.info(
                "Graph snapshots already present, skipping rebuild",
                scan_id=scan_run.id
            )
            return

        self.logger.warning(
            "Graph snapshots missing in finalization, rebuilding",
            scan_id=scan_run.id,
            missing_types=list(missing)
        )
        await self.build_graphs(db, scan_run)