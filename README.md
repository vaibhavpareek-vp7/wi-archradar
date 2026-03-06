# Architecture Intelligence Platform (AIP)

**Jira:** CAT-441  
**Stack:** FastAPI · PostgreSQL · pgvector · Elastic APM · OpenAI/Groq · NetworkX · sentence-transformers  
**Purpose:** Automated, AI-powered architectural analysis of a Python microservice — combining static code analysis, live APM runtime data, graph algorithms, and a two-stage LLM pipeline to produce risk scores and actionable improvement roadmaps.

---

## Table of Contents

1. [What It Does](#what-it-does)
2. [System Architecture](#system-architecture)
3. [Project Structure](#project-structure)
4. [Scan Pipeline — 8 Stages](#scan-pipeline--8-stages)
5. [Static Analysis Engine](#static-analysis-engine)
6. [Runtime Analysis — Elastic APM](#runtime-analysis--elastic-apm)
7. [Graph Construction and Algorithms](#graph-construction-and-algorithms)
8. [Risk Scoring](#risk-scoring)
9. [AI Pipeline](#ai-pipeline)
10. [Resume Logic](#resume-logic)
11. [Database Schema](#database-schema)
12. [REST API](#rest-api)
13. [HTML Report Generation](#html-report-generation)
14. [Configuration Reference](#configuration-reference)
15. [Running Locally](#running-locally)
16. [Running with Docker](#running-with-docker)
17. [Design Decisions](#design-decisions)

---

## What It Does

AIP accepts a GitHub repository URL and a target service name, then runs a fully automated analysis pipeline:

1. Clones the repository at the exact commit SHA for the given branch.
2. Parses every Python file with AST analysis — detecting HTTP calls, Kafka producers/consumers, Celery tasks, and internal module dependencies.
3. Fetches the live service dependency map from Elastic APM for a configurable time window.
4. Merges static and runtime data into a directed graph, and computes graph-theoretic metrics (betweenness centrality, PageRank, SCC cycle detection, max trace depth).
5. Calculates weighted risk scores for every module and service.
6. Sends the top 5 highest-risk modules to the configured AI provider (OpenAI or Groq) for architectural summaries (Stage 1).
7. Sends a compressed graph context to the AI provider to generate a phased service improvement roadmap (Stage 2).
8. Persists all results in PostgreSQL (with pgvector for module embeddings) and exposes them via a REST API.
9. Generates comprehensive HTML reports with all scan data — services, modules, graph metrics, runtime snapshots, and AI insights.

Every stage is checkpointed. If a scan fails mid-way, it resumes from the last incomplete stage on the next invocation. Roadmaps can be regenerated on-demand via `POST /scans/{scan_id}/regenerate-roadmap`.

---

## System Architecture

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│  GitHub API  │   │  Elastic APM │   │   OpenAI     │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                  │                  │
       ▼                  ▼                  ▼
┌──────────────────────────────────────────────────────┐
│                  ScanOrchestrator                    │
│   (session_factory, stage loop, resume, rollback)    │
├──────────────┬───────────────┬───────────────────────┤
│ StaticGraph  │ ElasticClient │    AIPipeline         │
│ Engine       │               │  Stage1  │  Stage2    │
├──────────────┴───────────────┤──────────┴────────────┤
│         GraphAnalyzer        │      RiskScorer        │
│  (NetworkX, centrality, SCC) │  (module + service)   │
└──────────────────────────────┴───────────────────────┘
                      │
          ┌───────────▼──────────┐
          │  PostgreSQL + pgvector│
          │  (10 tables, Vector)  │
          └──────────────────────┘
                      │
          ┌───────────▼──────────┐
          │    FastAPI REST API   │
          │    (7 endpoints)      │
          └──────────────────────┘
```

**Key architectural properties:**

- **Single-session-per-task:** Every background stage runs inside its own `async with session_factory() as db:` block. Sessions are never shared across tasks or requests.
- **No lazy loading:** All ORM relationship accesses use pre-fetched lookup dicts or explicit `db.get()` calls. Lazy loading is architecturally prohibited because async SQLAlchemy does not support it.
- **Commit-based static caching:** `CodeSnapshot` is keyed on `(repo_name, commit_sha)`. Re-scanning the same commit reuses the cached snapshot without recloning.
- **Runtime-window caching:** `RuntimeSnapshot` captures APM data for a fixed time window (`RUNTIME_WINDOW_HOURS`, default 24h).

---

## Project Structure

```
aip/
├── main.py                        # FastAPI application entry point
├── start.py                       # Uvicorn launcher with logging config
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── alembic/                       # Database migrations
│   ├── env.py
│   └── versions/
│
├── api/
│   ├── scan_routes.py             # All REST endpoint handlers
│   ├── report_routes.py           # HTML report generation endpoints
│   └── dependencies.py            # FastAPI dependency injection (singletons)
│
├── orchestrator/
│   └── scan_orchestrator.py       # Stage loop, resume logic, session management
│
├── static_analysis/
│   └── graph_engine.py            # AST parser + service/module record creation
│
├── runtime_analysis/
│   └── elastic_client.py          # Elastic APM Service Map + metric queries
│
├── graph/
│   └── analyzer.py                # NetworkX graph construction + algorithms
│
├── risk/
│   └── scorer.py                  # Module and service risk scoring
│
├── ai/
│   ├── pipeline.py                # Two-stage AI pipeline + embeddings
│   ├── client_factory.py          # OpenAI/Groq provider selection
│   ├── embeddings.py              # Bulk OpenAI embeddings with rate-limit retry
│   ├── stage1_summarizer.py       # Module summarization (Stage 1)
│   └── retrieval.py              # Semantic module retrieval
│
├── persistence/
│   ├── database.py                # Engine setup, session factory, init_db
│   ├── models.py                  # SQLAlchemy models (10 tables)
│   └── schemas.py                 # Pydantic request/response schemas
│
└── utils/
    ├── config.py                  # Pydantic settings (reads from .env)
    ├── github_client.py           # GitHub API + GitPython cloning
    └── logging.py                 # structlog + rich configuration
```

---

## Scan Pipeline — 9 Stages

Every scan executes the following stages in order. Each stage writes its status (`pending` → `running` → `completed` / `failed`) to the `stage_status` JSON column on `ScanRun`. On resume, completed stages are skipped.

| # | Stage | What happens |
|---|---|---|
| 1 | `github_clone` | Resolves exact commit SHA via GitHub API. Shallow-clones the repo to disk at `REPO_CACHE_DIR/{repo}/{sha[:8]}/`. If already present, skips clone. |
| 2 | `static_analysis` | Recursively finds all `.py` files. Parses `production.py` / `settings.py` for `ELASTIC_APM` service name. Runs parallel AST parsing (up to `MAX_CONCURRENT_AST_PARSING` workers). Creates `Service` and `Module` rows. |
| 3 | `runtime_analysis` | Calls Elastic APM Service Map API for the target service over the configured time window. Saves raw APM payload as `RuntimeSnapshot`. On 404/error, continues with empty runtime data. |
| 4 | `graph_construction` | Builds two `networkx.DiGraph` objects — service-level and module-level. Computes: SCC cycle detection, betweenness centrality, PageRank, in/out-degree centrality, max trace depth. Stores `GraphSnapshot` rows. |
| 5 | `risk_scoring` | Scores every `Module` (complexity + dependencies + external calls). Scores every `Service` (static score + runtime score → combined). Writes scores back to rows. |
| 6 | `module_embeddings` | Generates 1536-dim OpenAI embeddings for all modules (`text-embedding-3-small`). Sends chunks in bulk batches of 100 with automatic rate-limit retry. Stores in `module_embeddings` table. |
| 7 | `ai_stage_1` | Sends top 5 risky modules to configured AI provider (OpenAI or Groq) in parallel (up to `MAX_CONCURRENT_AI_SUMMARIES` concurrent). Automatic retry on rate limits. Saves `ModuleSummary` rows. |
| 8 | `ai_stage_2` | Builds compressed graph context (graph metrics + module summaries). Sends to configured AI provider at low temperature (0.1). Automatic retry on rate limits. Saves `AIServiceRoadmap` row. |
| 9 | `finalization` | Ensures all `GraphSnapshot` records are complete. |

---

## Static Analysis Engine

**File:** `static_analysis/graph_engine.py`

### AST Parsing

Each Python file is parsed using Python's built-in `ast` module. The `ASTParser` class detects:

| Pattern | Detection method |
|---|---|
| HTTP calls | `requests.get/post/...`, `httpx.get/post/...`, `wi_request.*` |
| Kafka producers | `producer.send(topic, ...)` |
| Kafka consumers | `@kafka_consumer(topic)` decorator |
| Celery tasks | `@app.task` / `@app.periodic_task` decorators |
| Internal imports | `from module import ...` |

### Config Parsing

AIP looks for `production.py`, `settings.py`, or `config.py` in the repo root to extract:
- `ELASTIC_APM.SERVICE_NAME` — used to normalize service identity
- Service URL constants — used to resolve HTTP call targets to named services

### File Filtering

AIP automatically skips files that provide no architectural analysis value:
- **Filenames:** `__init__.py`, `setup.py`, `conftest.py`, `manage.py`, `wsgi.py`, `asgi.py`
- **Directory subtrees:** `__pycache__`, `.git`, `migrations`, `alembic`, `venv`/`.venv`/`env`, `node_modules`, `dist`, `build`, and any directory starting with `.`

This reduces noise and improves analysis quality by focusing on actual application code.

### Parallelism

Files are parsed using a `ThreadPoolExecutor` with a configurable concurrency limit (`MAX_CONCURRENT_AST_PARSING`). Results are gathered with `asyncio.gather`.

### Mapping Issues

Any HTTP call target that cannot be resolved to a named service is recorded as a `MappingIssue` row with:
- `issue_type`: e.g. `unresolved_service`
- `file_path` and `line_number` of the call site
- `context` JSON with additional detail

---

## Runtime Analysis — Elastic APM

**File:** `runtime_analysis/elastic_client.py`

AIP queries two Elastic APM endpoints:

### Service Map API
```
GET /api/apm/service-map
    ?start=<window_start>
    &end=<window_end>
    &environment=production
    &serviceName=<target_service>
```
Returns the full service dependency graph as nodes and edges.

### Metrics API
Per-edge metrics are fetched from `apm-*/_search` using Elasticsearch aggregations:

| Metric | Field | Aggregation |
|---|---|---|
| Call count | `@timestamp` | `value_count` |
| p95 latency | `span.duration.us` | `percentiles(95)` |
| Error rate | `error` field presence | `filter` + `value_count` |

### Service Name Normalization

Service names are normalized before graph merging — common prefixes (`svc-`, `service-`, `app-`, `api-`) and suffixes (`-service`, `-svc`, `-app`, `-api`) are stripped. This ensures `auth-service` and `auth` are treated as the same node.

### Graceful Degradation

If Elastic APM returns 404 or any HTTP error, the stage logs the error and continues with an empty service map. The scan does not fail.

---

## Graph Construction and Algorithms

**File:** `graph/analyzer.py`

### Two Graph Types

**Service Graph (`graph_type = "service"`)**
- Nodes: each `Service` row (target + externals)
- Edges: from static HTTP/Kafka calls and runtime APM edges
- Edge attributes: `edge_type`, `call_count`, `p95_latency`, `error_rate`

**Module Graph (`graph_type = "module"`)**
- Nodes: each `Module` row
- Edges: internal import relationships (`from module import ...`)
- Avoids lazy-loading by using a pre-fetched `service_name_by_id` dict

### Computed Metrics

| Metric | Algorithm | Purpose |
|---|---|---|
| Betweenness centrality | NetworkX `betweenness_centrality` | Identifies broker services critical to data flow |
| PageRank | NetworkX `pagerank(alpha=0.85)` | Identifies most-referenced services |
| In/out-degree centrality | NetworkX built-ins | Fan-in (dependents) and fan-out (dependencies) |
| Strongly connected components | NetworkX `strongly_connected_components` | Detects circular dependency cycles |
| Max trace depth | DAG longest path or DFS (depth-limit 10) | Measures call chain length |

### Detected Patterns

- **`consumer_sync_calls`**: Kafka consumer service that also makes synchronous HTTP calls — a latency risk.
- **`multi_service_fanout`**: Services with 3+ outbound edges — a coordination risk.
- **`circular_dependencies`**: SCCs with more than one node — an architectural risk.

---

## Risk Scoring

**File:** `risk/scorer.py`

All scores are normalized to the range `[0.0, 1.0]`.

### Module Risk Score

```
module_score = 0.3 × complexity + 0.3 × dependencies + 0.4 × external_calls
```

| Factor | How measured |
|---|---|
| `complexity` | `min(1.0, (classes + functions) / 20)` |
| `dependencies` | `min(1.0, internal_imports / 10)` |
| `external_calls` | `min(1.0, (http + kafka + celery) / 5)` |

### Service Static Risk Score

```
static_score = 0.4 × avg_module_complexity + 0.3 × dependency_breadth + 0.3 × external_call_density
```

### Service Runtime Risk Score

```
runtime_score = 0.4 × betweenness_centrality + 0.4 × avg_error_rate + 0.2 × avg_p95_latency
```

### Combined Service Risk Score

```
combined = 0.3 × static_score + 0.7 × runtime_score   (when runtime data exists)
combined = 1.0 × static_score                          (when no runtime data)
```

### Risk Level Thresholds

| Range | Level |
|---|---|
| 0.0 – 0.3 | Low |
| 0.3 – 0.7 | Medium |
| 0.7 – 1.0 | High |

---

## AI Pipeline

**File:** `ai/pipeline.py`

### Provider Selection

AIP supports **both OpenAI and Groq** for chat completions (Stage 1 and Stage 2). Set `AI_PROVIDER=openai` or `AI_PROVIDER=groq` in `.env`. Groq uses an OpenAI-compatible API, so the same `openai` Python SDK works for both — only the `base_url` and `api_key` differ.

**Note:** Embeddings always use OpenAI regardless of `AI_PROVIDER` because Groq does not offer an embeddings endpoint.

### Embeddings (pre-Stage 1)

All modules are embedded using **OpenAI's `text-embedding-3-small`** API (1536 dimensions), stored in `module_embeddings.embedding_vector` (pgvector `Vector(1536)`). Code is chunked at 8000 characters with 200-character overlap. Embeddings are sent in **bulk batches of 100** to minimize API calls and respect rate limits. Automatic retry with exponential back-off handles `RateLimitError` gracefully.

### Stage 1 — Module Summaries

- Selects the **top 5 modules by risk score**.
- Sends each to the configured AI provider in parallel (semaphore limits to `MAX_CONCURRENT_AI_SUMMARIES`).
- Uses `response_format={"type": "json_object"}` to guarantee valid JSON output.
- Temperature: `0.1` (factual extraction, not recommendations).
- Automatic retry with exponential back-off on rate limit errors.

**Prompt inputs per module:**
- Name, file path, risk score
- Class/function count
- Dependency list
- HTTP/Kafka/Celery call counts and targets
- Risk factor breakdown

**Structured JSON output per module:**
```json
{
  "primary_responsibility": "...",
  "external_dependencies": ["..."],
  "business_domain": "...",
  "complexity_assessment": "low|medium|high",
  "notes": "..."
}
```

### Stage 2 — Service Roadmap

- Builds a **compressed graph context** from: service risk scores, graph metrics (centrality, trace depth, SCCs), module summary outputs, connected services, runtime metrics.
- Sends a single prompt to the configured AI provider.
- Temperature: `0.1` (deterministic, no hallucinated dependencies).
- Uses `response_format={"type": "json_object"}`.
- Automatic retry with exponential back-off on rate limit errors.

**Structured JSON output:**
```json
{
  "executive_summary": "...",
  "current_state_assessment": {
    "strengths": [...],
    "weaknesses": [...],
    "architectural_debt": [...]
  },
  "improvement_roadmap": [
    {
      "phase": "Phase 1: Immediate (0-3 months)",
      "initiatives": [
        {
          "title": "...",
          "description": "...",
          "priority": "critical|high|medium|low",
          "effort": "...",
          "impact": "...",
          "dependencies": [...]
        }
      ]
    }
  ],
  "cross_service_coordination": [...],
  "success_metrics": [...],
  "risk_mitigation": [...]
}
```

---

## Resume Logic

The `stage_status` JSON column on `ScanRun` tracks every stage independently:

```json
{
  "github_clone":      { "status": "completed", "started_at": "...", "completed_at": "..." },
  "static_analysis":   { "status": "completed", "started_at": "...", "completed_at": "..." },
  "runtime_analysis":  { "status": "failed",    "started_at": "...", "completed_at": "...", "error": "..." },
  "graph_construction":{ "status": "pending",   "started_at": null,  "completed_at": null },
  ...
}
```

On scan start, `_get_incomplete_scan()` checks for an existing `ScanRun` with the same `(code_snapshot_id, target_service)` in a non-terminal state. If found, the orchestrator resumes it — iterating stages and skipping any with `status == "completed"`.

**Session safety on failure:** When a stage raises, `_mark_stage_failed` calls `await db.rollback()` first to clear any poisoned transaction state, then writes the failure status in a fresh transaction.

---

## Database Schema

**10 tables, all with UUID primary keys.**

```
code_snapshots
├── id (PK)
├── repo_name
├── commit_sha          ← unique together
└── branch

runtime_snapshots
├── id (PK)
├── service_name
├── window_start / window_end
└── service_map_data (JSON)

scan_runs
├── id (PK)
├── code_snapshot_id (FK)
├── runtime_snapshot_id (FK, nullable)
├── target_service
├── status              ← running | completed | failed
├── stage_status (JSON) ← per-stage tracking
└── error_message

services
├── id (PK)
├── scan_run_id (FK)
├── name
├── is_target / is_external
├── static_risk_score / runtime_risk_score / combined_risk_score
└── runtime_betweenness_centrality / runtime_max_trace_depth

modules
├── id (PK)
├── scan_run_id (FK)
├── service_id (FK)
├── name / file_path
├── ast_data (JSON)
├── dependencies / http_calls / kafka_consumers / kafka_producers / celery_tasks (JSON arrays)
├── risk_score / risk_factors (JSON)
└── embedding Vector(384)   ← all-MiniLM-L6-v2

edges
├── id (PK)
├── scan_run_id (FK)
├── source_type / source_id
├── target_type / target_id
├── edge_type           ← http | kafka | import | runtime
├── is_static / is_runtime
└── call_count / p95_latency / error_rate

mapping_issues
├── id (PK)
├── scan_run_id (FK)
├── issue_type / description
└── file_path / line_number / context (JSON)

module_summaries
├── id (PK)
├── scan_run_id (FK)
├── module_id (FK)
├── summary (JSON)      ← structured AI output
└── model_used / generation_time_seconds

ai_service_roadmaps
├── id (PK)
├── scan_run_id (FK)
├── service_id (FK)
├── roadmap (JSON)      ← structured AI output
└── compressed_graph_context (JSON) / model_used / generation_time_seconds

graph_snapshots
├── id (PK)
├── scan_run_id (FK)
├── graph_type          ← service | module
├── nodes / edges (JSON)
├── node_count / edge_count
└── strongly_connected_components / betweenness_centrality / pagerank (JSON)
```

---

## REST API

Base URL: `http://localhost:8000`  
Interactive docs: `http://localhost:8000/docs`

### Endpoints

#### `POST /scans`
Start a new scan (returns immediately; scan runs in background).

**Request:**
```json
{
  "repo_url": "https://github.com/org/repo",
  "branch": "main",
  "target_service": "my-service",
  "config": {}
}
```

**Response:** `ScanResponse` with initial `stage_status`.

---

#### `GET /scans/{scan_id}`
Poll scan status and summary.

**Response includes:**
- `scan.status`: `running | completed | failed`
- `scan.stage_status`: per-stage progress
- `services[]`: all services with risk scores
- `total_modules`, `total_edges`, `total_mapping_issues`

---

#### `GET /scans/{scan_id}/services`
List all services discovered in this scan with their risk scores.

---

#### `GET /scans/{scan_id}/services/{service_name}`
Full detail for a specific service:
- All modules with risk scores, AST data, detected patterns
- All edges (static + runtime) involving this service
- Related mapping issues

---

#### `GET /scans/{scan_id}/services/{service_name}/roadmap`
The AI-generated improvement roadmap for the service.

Returns `AIServiceRoadmap` JSON with phased initiatives, cross-service coordination requirements, success metrics, and risk mitigation strategies.

---

#### `GET /scans/{scan_id}/graph?graph_type=service`
Graph visualization payload.

- `graph_type`: `service` (default) or `module`
- Returns nodes, edges, `strongly_connected_components`, `betweenness_centrality`

---

#### `GET /scans/{scan_id}/mapping-issues?issue_type=unresolved_service`
All mapping issues logged during analysis, optionally filtered by `issue_type`.

---

#### `POST /scans/{scan_id}/regenerate-roadmap?service_name={service_name}`
Trigger background regeneration of AI service roadmap(s) for a scan. Use this when `ai_stage_2` failed or produced incomplete results.

**Query parameters:**
- `service_name` (optional): Regenerate only this service. Omit to regenerate all target services.

**Response:** `202 Accepted` immediately. Poll `GET /scans/{scan_id}` and inspect `stage_status.ai_stage_2` to track progress (`queued → running → completed | failed`).

**Error responses:**
- `404`: Scan or service not found
- `400`: Prerequisite stages (`risk_scoring`, `module_embeddings`, `ai_stage_1`) have not completed
- `409`: Roadmap regeneration is already in progress

---

#### `GET /report`
Landing page UI — enter a scan ID to generate an HTML report.

---

#### `GET /scans/{scan_id}/report`
Generate a self-contained HTML report for a scan. Returns a complete HTML document with:
- **Scan Overview:** Metadata, timing, pipeline stage status, summary cards
- **Services Table:** All services with risk scores, centrality metrics, module counts
- **Graph Analysis:** Tabbed view per graph type (`service`, `module`, `combined`) with top nodes by PageRank, betweenness centrality, circular SCC detection
- **Runtime Snapshot:** APM service map data, runtime edges, external dependencies
- **Module Dependencies:** Accordion per service showing modules with HTTP/Kafka/Celery call counts
- **Edges:** Service-to-service and module-to-module edges with runtime metrics
- **Mapping Issues:** Unresolved service/module references
- **AI Insights:** Module summaries and service roadmaps in collapsible sections

The report is fully self-contained (no external CDN dependencies) and can be saved/shared as a single HTML file. Includes dark theme styling and interactive navigation sidebar.

---

## HTML Report Generation

**Files:** `api/report_routes.py`

AIP includes a comprehensive HTML report generator that consolidates all scan data into a single, shareable document.

### Features

- **Self-contained:** No external dependencies — save and share as a single HTML file
- **Dark theme:** Modern, readable styling optimized for technical documentation
- **Interactive navigation:** Sidebar with anchor links to all sections
- **Tabbed graph views:** Switch between service/module/combined graph types
- **Collapsible sections:** Module details and AI insights organized in accordions
- **Print-friendly:** CSS media queries optimize layout for printing

### Report Sections

1. **Scan Overview:** Metadata, timing, duration, pipeline stage status with color-coded badges
2. **Services Table:** All services with static/runtime/combined risk scores, betweenness centrality, max trace depth, module counts
3. **Graph Analysis:** Tabbed per graph type showing node/edge counts, top-20 nodes by PageRank, betweenness centrality, in/out-degree, circular SCC detection
4. **Runtime Snapshot:** APM window metadata, runtime services (fan-in/out, betweenness, circular flag), edges, external dependencies
5. **Module Dependencies:** Accordion per service showing modules sorted by risk, with HTTP calls, Kafka producers/consumers, Celery tasks, import counts
6. **Edges:** Service edges (with call count, P95 latency, error rate) and module edges in separate collapsible sections
7. **Mapping Issues:** Table of unresolved service/module references with file/line context
8. **AI Insights:** Collapsible module summaries and service roadmaps with model/generation time metadata

### Usage

```bash
# Visit the landing page
curl http://localhost:8000/report

# Or generate directly for a scan
curl http://localhost:8000/scans/{scan_id}/report > report.html
```

---

## Configuration Reference

All values are read from environment variables or `.env`.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | — | PostgreSQL connection string |
| `GITHUB_TOKEN` | — | GitHub PAT with `repo` scope |
| `ELASTIC_APM_URL` | — | Elastic APM server base URL |
| `ELASTIC_APM_SECRET_TOKEN` | — | Elastic APM secret token |
| `AI_PROVIDER` | `openai` | AI provider for chat completions: `openai` or `groq` |
| `OPENAI_API_KEY` | — | OpenAI API key (required for embeddings, used for chat when `AI_PROVIDER=openai`) |
| `OPENAI_MODEL` | `gpt-4-1106-preview` | OpenAI model for chat completions |
| `GROQ_API_KEY` | — | Groq API key (required when `AI_PROVIDER=groq`) |
| `GROQ_MODEL` | `llama-3.3-70b-versatile` | Groq model for chat completions (e.g. `llama-3.3-70b-versatile`, `llama3-8b-8192`) |
| `RUNTIME_WINDOW_HOURS` | `24` | APM data collection window |
| `REPO_CACHE_DIR` | `/tmp/aip_repos` | Local directory for cloned repos |
| `MAX_CONCURRENT_AST_PARSING` | `10` | Parallel file parsing threads |
| `MAX_CONCURRENT_EMBEDDINGS` | `5` | Parallel embedding operations (bulk batches of 100) |
| `MAX_CONCURRENT_AI_SUMMARIES` | `3` | Parallel AI provider calls in Stage 1 |
| `ALLOWED_ORIGINS` | `["*"]` | CORS allowed origins |

---

## Running Locally

**Prerequisites:** Python 3.11+, PostgreSQL with pgvector extension, Git.

```bash
# 1. Install dependencies
cd aip
pip install -r requirements.txt

# 2. Configure environment
cp .env.example .env
# Fill in GITHUB_TOKEN, ELASTIC_APM_URL, ELASTIC_APM_SECRET_TOKEN, OPENAI_API_KEY

# 3. Run database migrations
alembic upgrade head

# 4. Start the server
python start.py
# or: uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

---

## Running with Docker

```bash
# First run — builds image, starts postgres + aip
docker-compose up --build

# Subsequent runs
docker-compose up

# Full reset (drops postgres volume, recreates schema)
docker-compose down -v
docker-compose up --build
```

**Hot reload:** The `docker-compose.yml` bind-mounts the source code (`.:/app`), so code changes trigger automatic uvicorn reload without rebuilding the image. Your scan data persists across restarts — only `docker-compose down -v` wipes the database.

The `docker-compose.yml` uses `ankane/pgvector` which ships PostgreSQL with the vector extension pre-installed.

---

## Design Decisions

### Why not async end-to-end for scans?
Scans are long-running (minutes). `POST /scans` returns immediately with a `scan_id`; the orchestrator fires `asyncio.create_task` for the background pipeline. The client polls `GET /scans/{id}` for status.

### Why session factory, not a shared session?
SQLAlchemy async sessions are not thread-safe and must not be shared across tasks. The orchestrator holds an `async_sessionmaker` (factory) and opens a fresh scoped session per top-level operation. This eliminates the `greenlet_spawn` and `PendingRollbackError` errors that arise from session reuse.

### Why no lazy loading?
SQLAlchemy async mode raises `MissingGreenlet` if a lazy relationship is accessed outside an IO context. AIP enforces explicit data fetching everywhere — using `db.get()` by FK or pre-built lookup dicts — making all DB access intentional and auditable.

### Why `response_format={"type": "json_object"}` for OpenAI?
Without it, GPT-4 sometimes wraps JSON in markdown fences (` ```json ``` `) or returns an empty string on error. `response_format` guarantees a raw, parseable JSON string, eliminating all `json.JSONDecodeError` failures at the parsing step.

### Why OpenAI embeddings (not local sentence-transformers)?
OpenAI's `text-embedding-3-small` (1536 dimensions) provides higher-quality semantic representations than local models. Embeddings are sent in **bulk batches of 100** to minimize API calls and respect rate limits. Automatic retry with exponential back-off handles `RateLimitError` gracefully.

### Why support both OpenAI and Groq?
Groq offers faster inference and lower cost for chat completions, while OpenAI provides higher quality and supports embeddings. AIP uses a factory pattern (`ai/client_factory.py`) to switch providers via `AI_PROVIDER` without code changes. Groq uses an OpenAI-compatible API, so the same `openai` Python SDK works for both.

### Why commit-based caching?
Static analysis of the same commit is deterministic — it will always produce the same AST output. Caching by `(repo_name, commit_sha)` means re-running a scan for the same code is free: the `CodeSnapshot` is reused and the clone is already on disk.
