"""
Semantic retrieval helper for module embeddings
CAT-441 / CAT-411

Query embeddings are generated with the same local all-MiniLM-L6-v2 model
used during indexing — no API calls required.
"""
import structlog
from typing import Dict, Any, List
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ai.embeddings import encode_texts_local

logger = structlog.get_logger()


class ModuleRetriever:
    """Semantic retrieval of modules using local embeddings."""

    def __init__(self):
        self.logger = logger.bind(component="module_retriever")

    async def retrieve_relevant_modules(
        self,
        db: AsyncSession,
        code_snapshot_id: str,
        query: str,
        top_k: int = 5
    ) -> List[Dict[str, Any]]:
        """Retrieve most relevant modules for a semantic query.
        
        Args:
            db: Database session
            code_snapshot_id: Code snapshot to search within
            query: Semantic query (e.g., "job posting logic", "payment handling")
            top_k: Number of results to return
            
        Returns:
            List of module summaries with relevance scores
        """
        self.logger.info(
            "Retrieving modules",
            query=query,
            top_k=top_k
        )

        # Generate query embedding
        query_embedding = await self._generate_query_embedding(query)

        # Search using pgvector cosine similarity
        results = await self._vector_search(
            db, code_snapshot_id, query_embedding, top_k
        )

        # Enrich with module summaries if available
        enriched_results = await self._enrich_with_summaries(db, results)

        self.logger.info(
            "Retrieval completed",
            query=query,
            results_count=len(enriched_results)
        )

        return enriched_results

    async def _generate_query_embedding(self, query: str) -> List[float]:
        """Generate embedding for query text using the local model."""
        vectors = await encode_texts_local([query])
        return vectors[0]

    async def _vector_search(
        self,
        db: AsyncSession,
        code_snapshot_id: str,
        query_embedding: List[float],
        top_k: int
    ) -> List[Dict[str, Any]]:
        """Search modules using pgvector cosine similarity."""
        # Convert embedding to PostgreSQL array literal (float values only — safe to inline).
        # SQLAlchemy's text() parser misinterprets the PostgreSQL cast syntax
        # `:param::vector` because `::` looks like part of the parameter name, so we
        # interpolate the numeric literal directly instead of binding it as a parameter.
        embedding_literal = "'" + '[' + ','.join(map(str, query_embedding)) + ']' + "'::vector"

        stmt = text(f"""
            SELECT
                id,
                module_path,
                module_name,
                chunk_index,
                chunk_count,
                file_size,
                detected_imports,
                detected_service_calls,
                1 - (embedding_vector <-> {embedding_literal}) AS similarity
            FROM module_embeddings
            WHERE code_snapshot_id = :code_snapshot_id
            ORDER BY embedding_vector <-> {embedding_literal}
            LIMIT :top_k
        """)

        result = await db.execute(
            stmt,
            {"code_snapshot_id": code_snapshot_id, "top_k": top_k}
        )

        rows = result.fetchall()

        return [
            {
                'id': row.id,
                'module_path': row.module_path,
                'module_name': row.module_name,
                'chunk_index': row.chunk_index,
                'chunk_count': row.chunk_count,
                'file_size': row.file_size,
                'detected_imports': row.detected_imports,
                'detected_service_calls': row.detected_service_calls,
                'similarity_score': float(row.similarity)
            }
            for row in rows
        ]

    async def _enrich_with_summaries(
        self,
        db: AsyncSession,
        results: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Enrich results with module summaries if available."""
        # Note: Module summaries would be joined through Module table
        # This is a simplified implementation - in production you'd want proper joins
        
        enriched = []
        for result in results:
            enriched_result = result.copy()
            # Summary would be populated via proper join in production
            enriched_result['summary'] = None
            enriched.append(enriched_result)

        return enriched

    async def retrieve_modules_for_stage2(
        self,
        db: AsyncSession,
        scan_run_id: str,
        queries: List[str],
        top_k_per_query: int = 3
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Retrieve modules for Stage-2 AI context.
        
        Args:
            db: Database session
            scan_run_id: Scan run ID
            queries: List of semantic queries
            top_k_per_query: Results per query
            
        Returns:
            Dictionary mapping queries to relevant modules
        """
        from persistence.models import ScanRun  # type: ignore
        scan_run = await db.get(ScanRun, scan_run_id)
        if not scan_run:
            return {}

        code_snapshot_id = scan_run.code_snapshot_id

        results = {}
        for query in queries:
            modules = await self.retrieve_relevant_modules(
                db, code_snapshot_id, query, top_k_per_query
            )
            results[query] = modules

        return results
