"""
Module embedding generation using local all-MiniLM-L6-v2 model
CAT-441 / CAT-411

Embeddings are produced entirely locally via sentence-transformers.
No API keys or network calls are required for this stage.

Encoding runs in a ThreadPoolExecutor so the async event loop is never
blocked by the CPU-bound inference work.
"""
import asyncio
import structlog
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import List, NamedTuple, Optional, Set

from sentence_transformers import SentenceTransformer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from persistence.models import Module, ModuleEmbedding
from utils.github_client import GitHubClient

logger = structlog.get_logger()

# Local sentence-transformers model — 384-dim, no API calls
EMBEDDING_MODEL_NAME = "all-MiniLM-L6-v2"
EMBEDDING_DIMENSION = 384    # must match ModuleEmbedding.embedding_vector dimension
CHUNK_SIZE = 8000            # characters per chunk
CHUNK_OVERLAP = 200          # overlap between chunks

# Number of chunks flushed to DB per iteration (controls memory, not API quota).
EMBED_BATCH_SIZE = 100

# Files that provide no analysis value — skip them everywhere.
SKIP_FILENAMES: frozenset = frozenset({
    "__init__.py",
    "setup.py",
    "conftest.py",
    "manage.py",
})

# CAT-411: minimum file size (chars) to be worth embedding.
MIN_EMBED_SIZE: int = 100

# ── Shared local model singleton ──────────────────────────────────────────────
# Loaded once on first use; shared across ModuleEmbeddingGenerator and
# ModuleRetriever so the model is not loaded into memory twice.

_LOCAL_MODEL: Optional[SentenceTransformer] = None
_LOCAL_EXECUTOR: ThreadPoolExecutor = ThreadPoolExecutor(max_workers=2)
_logger = structlog.get_logger().bind(component="local_embedder")


async def encode_texts_local(texts: List[str]) -> List[List[float]]:
    """Encode *texts* with the shared local SentenceTransformer model.

    Runs synchronous inference in a thread-pool executor so the async event
    loop remains unblocked.  Returns a list of float vectors (one per text).
    """
    global _LOCAL_MODEL

    if _LOCAL_MODEL is None:
        _logger.info("Loading local embedding model", model=EMBEDDING_MODEL_NAME)
        loop = asyncio.get_event_loop()
        candidate = await loop.run_in_executor(
            _LOCAL_EXECUTOR,
            lambda: SentenceTransformer(EMBEDDING_MODEL_NAME),
        )
        if _LOCAL_MODEL is None:  # only assign if nobody else beat us to it
            _LOCAL_MODEL = candidate
        _logger.info("Local embedding model loaded", model=EMBEDDING_MODEL_NAME)

    model = _LOCAL_MODEL
    loop = asyncio.get_event_loop()
    vectors = await loop.run_in_executor(
        _LOCAL_EXECUTOR,
        lambda: model.encode(texts, batch_size=64, show_progress_bar=False),
    )
    return [v.tolist() for v in vectors]


class _ChunkJob(NamedTuple):
    """A single chunk of code that needs to be embedded."""
    module: Module
    chunk_idx: int
    chunk_count: int
    text: str
    file_size: int


class ModuleEmbeddingGenerator:
    """Generate local sentence-transformer embeddings for module code."""

    def __init__(self, github_client: GitHubClient):
        self.github_client = github_client
        self.logger = logger.bind(component="module_embedding_generator")

    async def generate_all_embeddings(
        self,
        db: AsyncSession,
        code_snapshot_id: str,
        repo_name: str,
        commit_sha: str,
        modules: List[Module],
    ):
        """Generate embeddings for all modules.

        Strategy
        --------
        1. Fetch already-embedded paths for this snapshot — skip those modules
           entirely (deduplication; no redundant API calls on scan resume).
        2. Read every remaining non-skipped, non-trivial module file and split
           into chunks.  Low-value modules (no classes, functions, external
           calls, or dependencies) are excluded — they have no retrieval value.
        3. Gather all chunks into a flat job list.
        4. Send jobs to the embedding API in batches of EMBED_BATCH_SIZE.
           Each batch is one API call regardless of how many texts it contains.
        5. Retry each batch on RateLimitError with exponential back-off.
        6. Flush to DB after each batch; single commit at the end.
        """
        self.logger.info(
            "Starting embedding generation",
            code_snapshot_id=code_snapshot_id,
            module_count=len(modules),
        )

        repo_path = self.github_client.get_repo_path(repo_name, commit_sha)
        if not repo_path.exists():
            self.logger.error("Repository path not found", repo_path=str(repo_path))
            return

        # ── Optimisation 1: skip already-embedded modules ─────────────────────
        already_embedded = await self._get_existing_embedding_paths(db, code_snapshot_id)

        # ── Step 1: build flat chunk-job list ─────────────────────────────────
        jobs: List[_ChunkJob] = []
        skipped_name = 0
        skipped_dedup = 0
        skipped_trivial = 0

        for module in modules:
            # Skip by filename
            if module.file_path and Path(module.file_path).name in SKIP_FILENAMES:
                skipped_name += 1
                continue

            # Optimisation 1 – already embedded for this snapshot
            if module.file_path in already_embedded:
                skipped_dedup += 1
                continue

            file_path = repo_path / module.file_path
            if not file_path.exists():
                self.logger.warning("Module file not found", module_path=module.file_path)
                continue

            try:
                code = file_path.read_text(encoding="utf-8")
            except Exception as exc:
                self.logger.warning(
                    "Cannot read module file",
                    module_path=module.file_path,
                    error=str(exc),
                )
                continue

            # Optimisation 2 – skip trivially empty / low-value modules
            if not self._is_worth_embedding(module, code):
                skipped_trivial += 1
                self.logger.debug(
                    "Skipping low-value module",
                    module_path=module.file_path,
                    file_size=len(code),
                )
                continue

            chunks = self._chunk_code(code, module.file_path)
            for idx, text in enumerate(chunks):
                jobs.append(
                    _ChunkJob(
                        module=module,
                        chunk_idx=idx,
                        chunk_count=len(chunks),
                        text=text,
                        file_size=len(code),
                    )
                )

        self.logger.info(
            "Collected embedding jobs",
            total_chunks=len(jobs),
            skipped_by_name=skipped_name,
            skipped_dedup=skipped_dedup,
            skipped_trivial=skipped_trivial,
            batches=max(1, (len(jobs) + EMBED_BATCH_SIZE - 1) // EMBED_BATCH_SIZE),
        )

        # ── Step 2: send batches ──────────────────────────────────────────────
        successful = 0
        failed = 0

        for batch_start in range(0, len(jobs), EMBED_BATCH_SIZE):
            batch = jobs[batch_start : batch_start + EMBED_BATCH_SIZE]
            texts = [j.text for j in batch]

            try:
                vectors = await self._embed_batch(texts)
            except Exception as exc:
                self.logger.error(
                    "Batch embedding failed",
                    batch_start=batch_start,
                    batch_size=len(batch),
                    error=str(exc),
                )
                failed += len(batch)
                continue

            for job, vector in zip(batch, vectors):
                db.add(
                    ModuleEmbedding(
                        code_snapshot_id=code_snapshot_id,
                        module_path=job.module.file_path,
                        module_name=job.module.name,
                        embedding_vector=vector,
                        chunk_index=job.chunk_idx,
                        chunk_count=job.chunk_count,
                        file_size=job.file_size,
                        detected_imports=job.module.dependencies or [],
                        detected_service_calls={
                            "http":            job.module.http_calls      or [],
                            "kafka_consumers": job.module.kafka_consumers or [],
                            "kafka_producers": job.module.kafka_producers or [],
                            "celery":          job.module.celery_tasks    or [],
                        },
                    )
                )

            successful += len(batch)
            await db.flush()

        await db.commit()

        self.logger.info(
            "Embedding generation completed",
            code_snapshot_id=code_snapshot_id,
            successful=successful,
            failed=failed,
        )

    # ── CAT-411: optimisation helpers ─────────────────────────────────────────

    async def _get_existing_embedding_paths(
        self, db: AsyncSession, code_snapshot_id: str
    ) -> Set[str]:
        """Return the set of module_path values already embedded for this snapshot.

        Used to skip re-embedding on scan resume — avoids redundant API calls
        when the module_embeddings stage is retried after a partial failure.
        """
        result = await db.execute(
            select(ModuleEmbedding.module_path).where(
                ModuleEmbedding.code_snapshot_id == code_snapshot_id
            )
        )
        return {row[0] for row in result.all()}

    @staticmethod
    def _is_worth_embedding(module: Module, code: str) -> bool:
        """Return True if this module has enough content to be useful in retrieval.

        Filters out:
        - Near-empty files (< MIN_EMBED_SIZE chars of real content)
        - Modules with no classes, no functions, no external calls, and no
          internal dependencies — these are constant/type stubs that add noise
          to the embedding index without contributing to semantic search.
        """
        if len(code.strip()) < MIN_EMBED_SIZE:
            return False

        ast_data = module.ast_data or {}
        has_classes = bool(ast_data.get('classes'))
        has_functions = bool(ast_data.get('functions'))
        has_external = (
            bool(module.http_calls)
            or bool(module.kafka_consumers)
            or bool(module.kafka_producers)
            or bool(module.celery_tasks)
        )
        has_dependencies = bool(module.dependencies)

        return has_classes or has_functions or has_external or has_dependencies

    # _embed_batch kept as a thin wrapper so callers inside the class are unchanged.
    async def _embed_batch(self, texts: List[str]) -> List[List[float]]:
        """Encode *texts* using the shared local sentence-transformer model."""
        return await encode_texts_local(texts)

    def _chunk_code(self, code: str, file_path: str) -> List[str]:
        """Split code into chunks of at most CHUNK_SIZE characters.

        Uses line-level boundaries with CHUNK_OVERLAP character overlap so
        that context is not lost at chunk boundaries.
        """
        if len(code) <= CHUNK_SIZE:
            return [code]

        chunks: List[str] = []
        lines = code.split("\n")
        current_chunk: List[str] = []
        current_size = 0

        for line in lines:
            line_size = len(line) + 1  # +1 for the newline
            if current_size + line_size > CHUNK_SIZE and current_chunk:
                chunks.append("\n".join(current_chunk))
                overlap_lines = max(1, CHUNK_OVERLAP // 50)
                current_chunk = current_chunk[-overlap_lines:] + [line]
                current_size = sum(len(ln) + 1 for ln in current_chunk)
            else:
                current_chunk.append(line)
                current_size += line_size

        if current_chunk:
            chunks.append("\n".join(current_chunk))

        self.logger.debug(
            "Code chunked",
            file_path=file_path,
            original_size=len(code),
            chunks=len(chunks),
        )
        return chunks
