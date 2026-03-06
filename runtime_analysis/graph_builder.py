"""
Runtime architecture graph builder from Elastic APM Service Map data.
CAT-441
"""
import structlog
import networkx as nx
from typing import Dict, Any, List, Tuple

logger = structlog.get_logger()

_SERVICE_PREFIX = "wi-"


def _normalize(service_name: str) -> str:
    """Strip the 'wi-' prefix from a service name."""
    if service_name.startswith(_SERVICE_PREFIX):
        return service_name[len(_SERVICE_PREFIX):]
    return service_name


def _is_external(node_id: str) -> bool:
    return node_id.startswith(">")


def _clean_external(node_id: str) -> str:
    """Strip the leading '>' from an external dependency id."""
    return node_id.lstrip(">")


class RuntimeGraphBuilder:
    """Builds a directed runtime dependency graph from Elastic APM service map data."""

    def __init__(self):
        self.logger = logger.bind(component="runtime_graph_builder")

    def build(self, service_map_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse service map JSON and return a structured runtime graph with metrics.

        Args:
            service_map_data: Raw JSON returned by the Elastic APM service-map endpoint.

        Returns:
            {
                "services": [...],
                "edges": [...],
                "external_dependencies": [...],
                "max_trace_depth": int,
            }
        """
        elements = service_map_data.get("elements", [])
        production_services, raw_edges = self._split_elements(elements)

        graph = self._build_graph(production_services, raw_edges)
        metrics = self._compute_metrics(graph)

        services_out = self._build_services_output(production_services, metrics)
        edges_out, ext_deps_out = self._build_edges_output(raw_edges, production_services)
        max_depth = self._compute_max_trace_depth(graph)

        self.logger.info(
            "Runtime graph built",
            services=len(services_out),
            service_edges=len(edges_out),
            external_deps=len(ext_deps_out),
            max_trace_depth=max_depth,
        )

        return {
            "services": services_out,
            "edges": edges_out,
            "external_dependencies": ext_deps_out,
            "max_trace_depth": max_depth,
        }

    # ------------------------------------------------------------------
    # Parsing
    # ------------------------------------------------------------------

    def _split_elements(
        self, elements: List[Dict]
    ) -> Tuple[Dict[str, Dict], List[Dict]]:
        """
        Separate the flat elements list into production service nodes and edges.

        Returns:
            production_services: {original_id: node_data}
            raw_edges:           list of edge dicts with source/target
        """
        production_services: Dict[str, Dict] = {}
        raw_edges: List[Dict] = []

        for element in elements:
            data = element.get("data", {})

            if "source" in data and "target" in data:
                raw_edges.append(data)
            elif "service.name" in data:
                env = data.get("service.environment", "")
                if env == "production":
                    original_id = data["id"]
                    production_services[original_id] = data

        return production_services, raw_edges

    # ------------------------------------------------------------------
    # Graph construction
    # ------------------------------------------------------------------

    def _build_graph(
        self,
        production_services: Dict[str, Dict],
        raw_edges: List[Dict],
    ) -> nx.DiGraph:
        """Build a directed graph of production service-to-service edges only."""
        graph = nx.DiGraph()

        for original_id in production_services:
            graph.add_node(_normalize(original_id))

        for edge in raw_edges:
            source = edge.get("source", "")
            target = edge.get("target", "")

            if _is_external(target):
                continue
            if source not in production_services or target not in production_services:
                continue

            graph.add_edge(_normalize(source), _normalize(target))

        return graph

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    def _compute_metrics(self, graph: nx.DiGraph) -> Dict[str, Any]:
        """Compute per-node and graph-level metrics."""
        betweenness: Dict[str, float] = nx.betweenness_centrality(graph)

        sccs = list(nx.strongly_connected_components(graph))
        circular_nodes = {
            node
            for scc in sccs
            if len(scc) > 1
            for node in scc
        }

        fan_in = {node: graph.in_degree(node) for node in graph.nodes()}
        fan_out = {node: graph.out_degree(node) for node in graph.nodes()}

        return {
            "betweenness": betweenness,
            "circular_nodes": circular_nodes,
            "fan_in": fan_in,
            "fan_out": fan_out,
            "sccs": sccs,
        }

    def _compute_max_trace_depth(self, graph: nx.DiGraph) -> int:
        """
        Compute the longest dependency chain (max shortest-path depth from any root).
        Uses DAG longest path if the graph is acyclic, otherwise falls back to
        BFS from every source node.
        """
        if len(graph.nodes()) == 0:
            return 0

        if nx.is_directed_acyclic_graph(graph):
            return len(nx.dag_longest_path(graph)) - 1

        max_depth = 0
        for source in graph.nodes():
            lengths = nx.single_source_shortest_path_length(graph, source)
            node_max = max(lengths.values(), default=0)
            if node_max > max_depth:
                max_depth = node_max
        return max_depth

    # ------------------------------------------------------------------
    # Output builders
    # ------------------------------------------------------------------

    def _build_services_output(
        self,
        production_services: Dict[str, Dict],
        metrics: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        services_out = []
        for original_id in production_services:
            name = _normalize(original_id)
            services_out.append({
                "service_name": name,
                "fan_in": metrics["fan_in"].get(name, 0),
                "fan_out": metrics["fan_out"].get(name, 0),
                "betweenness": round(metrics["betweenness"].get(name, 0.0), 6),
                "in_circular_cluster": name in metrics["circular_nodes"],
            })
        services_out.sort(key=lambda s: s["betweenness"], reverse=True)
        return services_out

    def _build_edges_output(
        self,
        raw_edges: List[Dict],
        production_services: Dict[str, Dict],
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        edges_out: List[Dict[str, Any]] = []
        ext_deps_out: List[Dict[str, Any]] = []

        seen_edges = set()
        seen_ext = set()

        for edge in raw_edges:
            source = edge.get("source", "")
            target = edge.get("target", "")

            if source not in production_services:
                continue

            norm_source = _normalize(source)

            if _is_external(target):
                dep_name = _clean_external(target)
                key = (norm_source, dep_name)
                if key not in seen_ext:
                    seen_ext.add(key)
                    ext_deps_out.append({
                        "service": norm_source,
                        "dependency": dep_name,
                    })
            elif target in production_services:
                norm_target = _normalize(target)
                key = (norm_source, norm_target)
                if key not in seen_edges:
                    seen_edges.add(key)
                    edges_out.append({
                        "source": norm_source,
                        "target": norm_target,
                        "edge_type": "service_to_service",
                        "bidirectional": edge.get("bidirectional", False),
                        "is_inverse_edge": edge.get("isInverseEdge", False),
                    })

        return edges_out, ext_deps_out
