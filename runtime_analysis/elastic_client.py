"""
Elastic APM Service Map integration client
CAT-441
"""
import httpx
import structlog
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple

from persistence.models import RuntimeSnapshot, Service, Edge
from utils.config import settings
from runtime_analysis.graph_builder import RuntimeGraphBuilder

logger = structlog.get_logger()


class ElasticClient:
    """Client for Elastic APM Service Map API."""
    
    def __init__(self):
        self.apm_url = settings.elastic_apm_url.rstrip("/")
        self.auth = (settings.apm_username, settings.apm_password)
        self.runtime_window_hours = settings.runtime_window_hours
        self.graph_builder = RuntimeGraphBuilder()
        self.logger = logger.bind(component="elastic_client")

    async def get_service_map(self, target_service: str) -> RuntimeSnapshot:
        """Fetch service map from Elastic APM and build the runtime graph."""

        window_end = datetime.utcnow()
        window_start = window_end - timedelta(hours=self.runtime_window_hours)

        self.logger.info(
            "Fetching service map",
            target_service=target_service,
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
        )

        service_map_data = await self._fetch_service_map_data(
            target_service, window_start, window_end
        )

        runtime_graph = self.graph_builder.build(service_map_data)

        snapshot = RuntimeSnapshot(
            service_name=target_service,
            window_start=window_start,
            window_end=window_end,
            service_map_data=service_map_data,
            runtime_graph=runtime_graph,
        )

        return snapshot

    async def _fetch_service_map_data(
        self, 
        target_service: str, 
        window_start: datetime, 
        window_end: datetime
    ) -> Dict[str, Any]:
        """Fetch service map data from Elastic APM API."""
        
        headers = {"kbn-xsrf": "true"}

        params = {
            "environment": "production",
            "serviceName": target_service,
            "start": window_start.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "end": window_end.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        }

        url = f"{self.apm_url}/s/default/internal/apm/service-map"

        timeout = httpx.Timeout(30.0, connect=10.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            try:
                response = await client.get(url, headers=headers, params=params, auth=self.auth)
                response.raise_for_status()

                service_map_data = response.json()

                elements = service_map_data.get("elements", [])
                nodes_count = sum(1 for e in elements if "source" not in e.get("data", {}))
                edges_count = sum(1 for e in elements if "source" in e.get("data", {}))
                self.logger.info(
                    "Service map fetched successfully",
                    target_service=target_service,
                    nodes_count=nodes_count,
                    edges_count=edges_count,
                )

                return service_map_data

            except httpx.HTTPError as e:
                error_msg = str(e) or f"{type(e).__name__}({type(e.__cause__).__name__ if e.__cause__ else ''})"
                self.logger.error(
                    "Failed to fetch service map",
                    target_service=target_service,
                    error=error_msg,
                )
                raise

    def parse_service_map(self, service_map_data: Dict[str, Any]) -> Tuple[List[Dict], List[Dict]]:
        """Parse service map data into nodes and edges.

        The API returns a flat list under 'elements'. Items with 'source'/'target'
        in their data are edges; all others are nodes.
        """
        elements = service_map_data.get("elements", [])

        parsed_nodes = []
        parsed_edges = []

        for element in elements:
            data = element.get("data", {})

            if "source" in data and "target" in data:
                parsed_edges.append({
                    "id": data.get("id"),
                    "source": data.get("source"),
                    "target": data.get("target"),
                    "bidirectional": data.get("bidirectional", False),
                    "is_inverted": data.get("isInverseEdge", False),
                })
            else:
                parsed_nodes.append({
                    "id": data.get("id"),
                    "service_name": data.get("service.name"),
                    "service_environment": data.get("service.environment"),
                    "agent_name": data.get("agent.name"),
                    "span_type": data.get("span.type"),
                    "span_subtype": data.get("span.subtype"),
                    "is_external": "span.type" in data,
                })

        return parsed_nodes, parsed_edges

    async def get_service_metrics(
        self, 
        service_name: str,
        window_start: datetime,
        window_end: datetime
    ) -> Dict[str, Any]:
        """Get detailed metrics for a specific service."""
        
        headers = {"Content-Type": "application/json"}
        
        # Query for service metrics
        query = {
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"service.name": service_name}},
                        {"range": {
                            "@timestamp": {
                                "gte": window_start.isoformat(),
                                "lte": window_end.isoformat()
                            }
                        }}
                    ]
                }
            },
            "aggs": {
                "call_count": {"value_count": {"field": "@timestamp"}},
                "p95_latency": {"percentiles": {"field": "transaction.duration.us", "percents": [95]}},
                "error_rate": {
                    "filter": {"term": {"transaction.result": "error"}},
                    "aggs": {
                        "error_count": {"value_count": {"field": "@timestamp"}}
                    }
                }
            },
            "size": 0
        }
        
        url = f"{self.apm_url}/apm-*/_search"
        
        async with httpx.AsyncClient() as client:
            try:
                response = await client.post(url, headers=headers, json=query, auth=self.auth)
                response.raise_for_status()
                
                data = response.json()
                aggregations = data.get("aggregations", {})
                
                # Parse metrics
                call_count = aggregations.get("call_count", {}).get("value", 0)
                p95_latency = None
                error_rate = 0.0
                
                if "p95_latency" in aggregations:
                    values = aggregations["p95_latency"]["values"]
                    p95_latency = values.get("95.0")
                
                if "error_rate" in aggregations:
                    error_count = aggregations["error_rate"]["error_count"]["value"]
                    error_rate = error_count / max(call_count, 1)
                
                return {
                    "call_count": call_count,
                    "p95_latency": p95_latency,
                    "error_rate": error_rate
                }
                
            except httpx.HTTPError as e:
                self.logger.error(
                    "Failed to fetch service metrics",
                    service_name=service_name,
                    error=str(e) or type(e).__name__,
                )
                return {
                    "call_count": 0,
                    "p95_latency": None,
                    "error_rate": 0.0
                }

    async def get_connection_metrics(
        self,
        source_service: str,
        target_service: str,
        window_start: datetime,
        window_end: datetime
    ) -> Dict[str, Any]:
        """Get metrics for connection between two services."""
        
        headers = {"Content-Type": "application/json"}
        
        # Query for connection metrics
        query = {
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"service.name": source_service}},
                        {"term": {"span.destination.service.name": target_service}},
                        {"range": {
                            "@timestamp": {
                                "gte": window_start.isoformat(),
                                "lte": window_end.isoformat()
                            }
                        }}
                    ]
                }
            },
            "aggs": {
                "call_count": {"value_count": {"field": "@timestamp"}},
                "p95_latency": {"percentiles": {"field": "span.duration.us", "percents": [95]}},
                "error_rate": {
                    "filter": {"exists": {"field": "error"}},
                    "aggs": {
                        "error_count": {"value_count": {"field": "@timestamp"}}
                    }
                }
            },
            "size": 0
        }
        
        url = f"{self.apm_url}/apm-*/_search"
        
        async with httpx.AsyncClient() as client:
            try:
                response = await client.post(url, headers=headers, json=query, auth=self.auth)
                response.raise_for_status()
                
                data = response.json()
                aggregations = data.get("aggregations", {})
                
                # Parse connection metrics
                call_count = aggregations.get("call_count", {}).get("value", 0)
                p95_latency = None
                error_rate = 0.0
                
                if "p95_latency" in aggregations:
                    values = aggregations["p95_latency"]["values"]
                    p95_latency = values.get("95.0")
                
                if "error_rate" in aggregations:
                    error_count = aggregations["error_rate"]["error_count"]["value"]
                    error_rate = error_count / max(call_count, 1)
                
                return {
                    "call_count": call_count,
                    "p95_latency": p95_latency,
                    "error_rate": error_rate
                }
                
            except httpx.HTTPError as e:
                self.logger.error(
                    "Failed to fetch connection metrics",
                    source_service=source_service,
                    target_service=target_service,
                    error=str(e) or type(e).__name__,
                )
                return {
                    "call_count": 0,
                    "p95_latency": None,
                    "error_rate": 0.0
                }

    def normalize_service_name(self, service_name: str) -> str:
        """Normalize service names for consistency."""
        # Remove common prefixes/suffixes, convert to lowercase
        normalized = service_name.lower().strip()
        
        # Remove common prefixes
        prefixes = ['svc-', 'service-', 'app-', 'api-']
        for prefix in prefixes:
            if normalized.startswith(prefix):
                normalized = normalized[len(prefix):]
        
        # Remove common suffixes
        suffixes = ['-service', '-svc', '-app', '-api']
        for suffix in suffixes:
            if normalized.endswith(suffix):
                normalized = normalized[:-len(suffix)]
        
        return normalized

    async def create_runtime_edges(self, db, scan_run_id: str, runtime_snapshot: RuntimeSnapshot):
        """Persist runtime edges and update service-level metrics from the pre-built graph."""
        from sqlalchemy import select

        runtime_graph = runtime_snapshot.runtime_graph or {}
        graph_edges = runtime_graph.get("edges", [])
        graph_services = {s["service_name"]: s for s in runtime_graph.get("services", [])}
        max_trace_depth = runtime_graph.get("max_trace_depth", 0)

        for edge_data in graph_edges:
            source_name = edge_data["source"]
            target_name = edge_data["target"]

            metrics = await self.get_connection_metrics(
                source_name,
                target_name,
                runtime_snapshot.window_start,
                runtime_snapshot.window_end,
            )

            runtime_edge = Edge(
                scan_run_id=scan_run_id,
                source_type="service",
                source_id=source_name,
                target_type="service",
                target_id=target_name,
                edge_type="runtime",
                is_static=False,
                is_runtime=True,
                call_count=metrics["call_count"],
                p95_latency=metrics["p95_latency"],
                error_rate=metrics["error_rate"],
            )
            db.add(runtime_edge)
            self.logger.info(
                "Created runtime edge",
                source=source_name,
                target=target_name,
                call_count=metrics["call_count"],
            )

        # Update per-service runtime metrics on existing Service records
        for service_name, service_metrics in graph_services.items():
            result = await db.execute(
                select(Service).where(
                    Service.scan_run_id == scan_run_id,
                    Service.name == service_name,
                )
            )
            service = result.scalar_one_or_none()
            if service:
                service.runtime_betweenness_centrality = service_metrics.get("betweenness")
                service.runtime_max_trace_depth = max_trace_depth
                db.add(service)

        await db.commit()