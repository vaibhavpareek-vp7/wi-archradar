"""
Stage-1 AI: Module summarization for code compression
CAT-441

Stage-1 extracts structured information from modules.
It does NOT generate architecture recommendations.
"""
import asyncio
import json
import logging
import structlog
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List, Optional

import openai
from sqlalchemy.ext.asyncio import AsyncSession
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

from persistence.models import ScanRun, Module, ModuleSummary, CodeSnapshot
from utils.config import settings
from utils.github_client import GitHubClient
from ai.client_factory import make_chat_client, get_chat_model

logger = structlog.get_logger()
_stdlib_logger = logging.getLogger(__name__)


class Stage1Summarizer:
    """Stage-1 AI: Extract structured information from modules."""
    
    def __init__(self, github_client: GitHubClient):
        self.github_client = github_client
        self.client = make_chat_client()
        self.model = get_chat_model()
        self.logger = logger.bind(component="stage1_summarizer")

    async def summarize_top_risky_modules(
        self, db: AsyncSession, scan_run: ScanRun, top_modules: List[Module]
    ):
        """Summarize top risky modules."""
        if not top_modules:
            self.logger.info("No modules to summarize")
            return

        code_snapshot = await db.get(CodeSnapshot, scan_run.code_snapshot_id)
        if not code_snapshot:
            self.logger.error("Code snapshot not found", scan_id=scan_run.id)
            return

        # Extract attributes upfront to avoid lazy-loading issues
        repo_name = code_snapshot.repo_name
        commit_sha = code_snapshot.commit_sha
        repo_path = self.github_client.get_repo_path(repo_name, commit_sha)

        self.logger.info(
            "Starting Stage-1 summarization",
            scan_id=scan_run.id,
            module_count=len(top_modules)
        )

        # Run summarizations sequentially to avoid concurrent commit conflicts on
        # the shared AsyncSession (asyncio.gather with per-task commits causes
        # IllegalStateChangeError when tasks overlap on the same session).
        max_concurrent = settings.max_concurrent_ai_summaries
        semaphore = asyncio.Semaphore(max_concurrent)

        successful = 0
        for module in top_modules:
            result = await self._summarize_module(db, scan_run, module, repo_path, semaphore)
            if result is not None:
                successful += 1

        # Single commit after all modules are processed
        await db.commit()

        self.logger.info(
            "Stage-1 summarization completed",
            scan_id=scan_run.id,
            successful=successful,
            total=len(top_modules)
        )

    async def _summarize_module(
        self,
        db: AsyncSession,
        scan_run: ScanRun,
        module: Module,
        repo_path: Path,
        semaphore: asyncio.Semaphore
    ) -> Optional[ModuleSummary]:
        """Summarize a single module."""
        async with semaphore:
            start_time = datetime.utcnow()
            
            # Extract module attributes upfront to avoid lazy-loading issues
            module_file_path = module.file_path
            module_name = module.name
            module_id = module.id
            
            try:
                # Read module code
                file_path = repo_path / module_file_path
                if not file_path.exists():
                    self.logger.warning(
                        "Module file not found",
                        module_path=module_file_path
                    )
                    return None

                module_code = file_path.read_text(encoding='utf-8')

                # Prepare context (pass extracted attributes)
                context = self._prepare_module_context(module, module_code)

                # Generate summary (retries on RateLimitError)
                response = await self._chat_with_retry(
                    messages=[
                        {
                            "role": "system",
                            "content": (
                                "You are a code analysis assistant. Extract structured information "
                                "from Python modules. Do NOT provide architecture recommendations or "
                                "refactoring suggestions. Only extract factual information about "
                                "what the module does, its dependencies, and complexity. "
                                "Respond in valid JSON format only."
                            ),
                        },
                        {
                            "role": "user",
                            "content": STAGE1_PROMPT.format(**context),
                        },
                    ]
                )

                summary_content = response.choices[0].message.content or ""
                summary_content = self._strip_markdown_fences(summary_content)
                
                if not summary_content:
                    raise ValueError("Empty response from OpenAI")

                summary_json = json.loads(summary_content)

                # Validate structure
                self._validate_summary_structure(summary_json)

                # Create ModuleSummary record
                generation_time = (datetime.utcnow() - start_time).total_seconds()

                module_summary = ModuleSummary(
                    scan_run_id=scan_run.id,
                    module_id=module_id,
                    summary=summary_json,
                    model_used=self.model,
                    generation_time_seconds=generation_time
                )

                db.add(module_summary)
                await db.flush()

                self.logger.info(
                    "Module summarized",
                    module_name=module_name,
                    generation_time=generation_time
                )

                return module_summary

            except Exception as e:
                self.logger.error(
                    "Failed to summarize module",
                    module_name=module_name,
                    error=str(e),
                    exc_info=True
                )
                return None

    @retry(
        retry=retry_if_exception_type(openai.RateLimitError),
        wait=wait_exponential(multiplier=1, min=5, max=60),
        stop=stop_after_attempt(5),
        before_sleep=before_sleep_log(_stdlib_logger, logging.WARNING),
        reraise=True,
    )
    async def _chat_with_retry(self, messages: list):
        """Call the chat completions API with automatic rate-limit back-off.

        Retries on RateLimitError: 5s → 10s → 20s → 40s → 60s (cap), max 5 attempts.
        """
        return await self.client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=0.1,
            max_tokens=800,
            response_format={"type": "json_object"},
        )

    def _prepare_module_context(self, module: Module, code: str) -> Dict[str, Any]:
        """Prepare context for module summarization."""
        ast_data = module.ast_data or {}
        code_quality = module.code_quality_metrics or {}
        endpoints = module.endpoints or []

        # External dependency list
        external_deps = []
        for http_call in module.http_calls or []:
            external_deps.append(f"HTTP: {http_call.get('target', 'unknown')}")
        for kafka_consumer in module.kafka_consumers or []:
            external_deps.append(f"Kafka Consumer: {kafka_consumer.get('target', 'unknown')}")
        for kafka_producer in module.kafka_producers or []:
            external_deps.append(f"Kafka Producer: {kafka_producer.get('target', 'unknown')}")
        for celery_task in module.celery_tasks or []:
            external_deps.append(f"Celery Task: {celery_task.get('target', 'unknown')}")

        # CAT-411: anti-pattern signal summary (top items, no noise)
        signals = []
        if code_quality.get('is_large_file'):
            signals.append(f"Large file ({module.line_count} lines)")
        for lf in code_quality.get('large_functions', [])[:3]:
            signals.append(f"Large function '{lf['name']}' ({lf['lines']} lines at line {lf['line']})")
        for lc in code_quality.get('large_classes', [])[:2]:
            signals.append(f"God class '{lc['name']}' ({lc['method_count']} methods at line {lc['line']})")
        for hc in code_quality.get('high_complexity_functions', [])[:3]:
            signals.append(f"High complexity '{hc['name']}' (CC={hc['complexity']} at line {hc['line']})")
        for dn in code_quality.get('deep_nesting_functions', [])[:2]:
            signals.append(f"Deep nesting '{dn['name']}' (depth={dn['depth']} at line {dn['line']})")
        for mp in code_quality.get('many_params_functions', [])[:2]:
            signals.append(f"Too many params '{mp['name']}' ({mp['param_count']} params at line {mp['line']})")

        # CAT-411: endpoint list
        endpoint_lines = [
            f"{ep['method']} {ep['path']} -> {ep['handler']}() [line {ep['line']}]"
            for ep in endpoints[:10]
        ]

        return {
            'module_name': module.name,
            'file_path': module.file_path,
            'code': code[:10000],
            'classes_count': len(ast_data.get('classes', [])),
            'functions_count': len(ast_data.get('functions', [])),
            'dependencies': ', '.join(module.dependencies or []),
            'external_dependencies': ', '.join(external_deps) if external_deps else 'None',
            'risk_score': module.risk_score or 0.0,
            # CAT-411 fields
            'line_count': module.line_count or 0,
            'anti_pattern_count': code_quality.get('anti_pattern_count', 0),
            'anti_pattern_signals': (
                '\n'.join(f'- {s}' for s in signals) if signals else '- None detected'
            ),
            'endpoints_count': len(endpoints),
            'endpoint_list': (
                '\n'.join(endpoint_lines) if endpoint_lines else 'None'
            ),
        }

    def _validate_summary_structure(self, summary: Dict[str, Any]):
        """Validate that summary has required fields."""
        required_fields = [
            'primary_responsibility',
            'external_dependencies',
            'business_domain',
            'complexity_assessment'
        ]
        
        for field in required_fields:
            if field not in summary:
                raise ValueError(f"Missing required field: {field}")

        # Validate complexity_assessment value
        if summary['complexity_assessment'] not in ['low', 'medium', 'high']:
            raise ValueError(
                f"Invalid complexity_assessment: {summary['complexity_assessment']}. "
                "Must be 'low', 'medium', or 'high'"
            )

    def _strip_markdown_fences(self, text: str) -> str:
        """Remove markdown code fences if present."""
        text = text.strip()
        if text.startswith('```json'):
            text = text[7:]
        elif text.startswith('```'):
            text = text[3:]
        if text.endswith('```'):
            text = text[:-3]
        return text.strip()


STAGE1_PROMPT = """
Analyze this Python module and extract structured information.

Module: {module_name}
File: {file_path}
Risk Score: {risk_score:.2f}
Lines of Code: {line_count}

Code Statistics:
- Classes: {classes_count}
- Functions: {functions_count}
- Internal Dependencies: {dependencies}
- External Dependencies: {external_dependencies}

Static Anti-Pattern Signals ({anti_pattern_count} total):
{anti_pattern_signals}

Detected API Endpoints ({endpoints_count}):
{endpoint_list}

Module Code:
```python
{code}
```

Extract the following information in JSON format:

{{
  "primary_responsibility": "One sentence describing what this module does",
  "external_dependencies": ["list", "of", "external", "services", "or", "systems"],
  "business_domain": "e.g., 'payment processing', 'user authentication', 'job posting'",
  "complexity_assessment": "low | medium | high",
  "anti_patterns": ["Specific anti-patterns found, e.g. 'God class OrderManager has 18 methods', 'process_data is 120 lines'. Empty list if none."],
  "readability_issues": ["Specific readability concerns, e.g. 'handle_request mixes validation, DB calls, and HTTP in 90 lines'. Empty list if none."],
  "endpoint_responsibilities": "What business actions the endpoints expose, or null if no endpoints",
  "notes": "Optional: any factual architectural insight (NO recommendations)"
}}

Important:
- Do NOT provide refactoring suggestions or architecture recommendations
- Only extract factual, observable information
- anti_patterns and readability_issues: be specific with function/class names and line numbers
- Keep responses concise
"""
