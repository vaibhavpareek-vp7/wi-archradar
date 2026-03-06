"""
Static graph engine for AST parsing and graph construction
CAT-441 / CAT-411
"""
import ast
import asyncio
import structlog
from pathlib import Path
from typing import Dict, Any, List, Optional, Set, Tuple
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from persistence.models import ScanRun, Service, Module, Edge, MappingIssue
from utils.config import settings
from utils.github_client import GitHubClient

logger = structlog.get_logger()


# ── file-discovery filters ────────────────────────────────────────────────────

_SKIP_FILENAMES: frozenset = frozenset({
    "__init__.py",
    "setup.py",
    "conftest.py",
    "manage.py",
    "wsgi.py",
    "asgi.py",
    "tests.py",
})

_SKIP_DIR_PARTS: frozenset = frozenset({
    "__pycache__",
    ".git",
    ".tox",
    ".eggs",
    "migrations",
    "alembic",
    "venv",
    ".venv",
    "env",
    "node_modules",
    "dist",
    "build",
    "eggs",
    "htmlcov",
    "site-packages",
    # CAT-411: exclude test directories
    "tests",
    "test",
    "testing",
    "spec",
})


def _should_skip(path: Path, repo_root: Path) -> bool:
    """Return True if *path* should be excluded from static analysis."""
    name = path.name

    # Exact filename skip-list
    if name in _SKIP_FILENAMES:
        return True

    # CAT-411: test file name patterns
    if name.startswith("test_") or name.endswith("_test.py") or name.endswith("_tests.py"):
        return True

    try:
        for part in path.relative_to(repo_root).parts[:-1]:
            if part in _SKIP_DIR_PARTS or part.startswith("."):
                return True
    except ValueError:
        pass

    return False


# ── data classes ──────────────────────────────────────────────────────────────

@dataclass
class DetectedCall:
    """Represents a detected external call."""
    call_type: str  # 'http', 'kafka_producer', 'kafka_consumer', 'celery'
    target: str
    method: Optional[str] = None
    line_number: Optional[int] = None
    context: Optional[Dict[str, Any]] = None


@dataclass
class ParsedModule:
    """Represents a parsed Python module."""
    file_path: str
    module_name: str
    imports: List[str]
    detected_calls: List[DetectedCall]
    ast_data: Dict[str, Any]
    dependencies: List[str]
    # CAT-411: choke-point fields
    line_count: int = 0
    endpoints: List[Dict[str, Any]] = field(default_factory=list)
    code_quality_metrics: Dict[str, Any] = field(default_factory=dict)


# ── Django/DRF view base class registry ──────────────────────────────────────

_DJANGO_VIEW_BASES: frozenset = frozenset({
    # Django generic views
    "View", "TemplateView", "RedirectView", "DetailView", "ListView",
    "CreateView", "UpdateView", "DeleteView", "FormView", "BaseDetailView",
    # DRF views
    "APIView", "GenericAPIView",
    "CreateAPIView", "ListAPIView", "RetrieveAPIView", "UpdateAPIView",
    "DestroyAPIView", "ListCreateAPIView", "RetrieveUpdateAPIView",
    "RetrieveDestroyAPIView", "RetrieveUpdateDestroyAPIView",
    # DRF viewsets
    "ViewSet", "ModelViewSet", "ReadOnlyModelViewSet", "GenericViewSet",
})

_DJANGO_HTTP_METHODS: frozenset = frozenset({
    "get", "post", "put", "patch", "delete", "head", "options",
})

# DRF ViewSet lifecycle methods mapped to their implied HTTP methods
_DJANGO_VIEWSET_ACTIONS: dict = {
    "list":           "GET",
    "create":         "POST",
    "retrieve":       "GET",
    "update":         "PUT",
    "partial_update": "PATCH",
    "destroy":        "DELETE",
}


# ── AST parser ────────────────────────────────────────────────────────────────

class ASTParser:
    """AST parser for Python files."""

    def __init__(self):
        self.logger = logger.bind(component="ast_parser")

    def parse_file(self, file_path: Path) -> Optional[ParsedModule]:
        """Parse a single Python file."""
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                source = f.read()

            tree = ast.parse(source, filename=str(file_path))
            line_count = len(source.splitlines())

            module_name = self._get_module_name(file_path)
            imports = self._extract_imports(tree)
            detected_calls = self._detect_external_calls(tree)
            ast_data = self._extract_ast_metadata(tree)
            dependencies = self._extract_dependencies(tree)
            endpoints = self._detect_endpoints(tree, file_path)
            code_quality_metrics = self._compute_code_quality_metrics(tree, line_count)

            return ParsedModule(
                file_path=str(file_path),
                module_name=module_name,
                imports=imports,
                detected_calls=detected_calls,
                ast_data=ast_data,
                dependencies=dependencies,
                line_count=line_count,
                endpoints=endpoints,
                code_quality_metrics=code_quality_metrics,
            )

        except Exception as e:
            self.logger.warning(
                "Failed to parse file",
                file_path=str(file_path),
                error=str(e),
            )
            return None

    def _get_module_name(self, file_path: Path) -> str:
        return file_path.stem

    def _extract_imports(self, tree: ast.AST) -> List[str]:
        imports = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imports.append(alias.name)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                for alias in node.names:
                    imports.append(f"{module}.{alias.name}")
        return imports

    # ── external call detection ───────────────────────────────────────────────

    def _detect_external_calls(self, tree: ast.AST) -> List[DetectedCall]:
        calls = []
        for node in ast.walk(tree):
            http_call = self._detect_http_call(node)
            if http_call:
                calls.append(http_call)
            celery_task = self._detect_celery_task(node)
            if celery_task:
                calls.append(celery_task)
        calls.extend(self._detect_wikafka_producers(tree))
        calls.extend(self._detect_wikafka_consumers(tree))
        return calls

    def _detect_http_call(self, node: ast.AST) -> Optional[DetectedCall]:
        if not isinstance(node, ast.Call):
            return None
        if isinstance(node.func, ast.Attribute):
            if isinstance(node.func.value, ast.Name):
                if node.func.value.id in ["requests", "httpx"]:
                    target = self._extract_url_from_call(node)
                    if target:
                        return DetectedCall(
                            call_type="http",
                            target=target,
                            method=node.func.attr,
                            line_number=node.lineno,
                            context={"library": node.func.value.id},
                        )
        if isinstance(node.func, ast.Name) and "wi_request" in str(node.func.id):
            target = self._extract_url_from_call(node)
            if target:
                return DetectedCall(
                    call_type="http",
                    target=target,
                    line_number=node.lineno,
                    context={"library": "wi-request"},
                )
        return None

    def _detect_wikafka_producers(self, tree: ast.AST) -> List[DetectedCall]:
        producer_bases = self._collect_wikafka_bases(tree, {"BaseProducer", "BaseProducerAdapter"})
        calls = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            for base in node.bases:
                base_name = self._get_base_name(base)
                if base_name not in producer_bases:
                    continue
                topic = self._extract_topic_from_class(node)
                calls.append(DetectedCall(
                    call_type="kafka_producer",
                    target=topic or node.name,
                    line_number=node.lineno,
                    context={"class_name": node.name, "base_class": base_name, "topic": topic},
                ))
                break
        return calls

    def _detect_wikafka_consumers(self, tree: ast.AST) -> List[DetectedCall]:
        consumer_bases = self._collect_wikafka_bases(tree, {"BaseConsumer"})
        calls = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            for base in node.bases:
                base_name = self._get_base_name(base)
                if base_name not in consumer_bases:
                    continue
                topic = self._extract_topic_from_class(node)
                calls.append(DetectedCall(
                    call_type="kafka_consumer",
                    target=topic or node.name,
                    line_number=node.lineno,
                    context={"class_name": node.name, "base_class": base_name, "topic": topic},
                ))
                break
        return calls

    def _collect_wikafka_bases(self, tree: ast.AST, candidates: Set[str]) -> Set[str]:
        imported: Set[str] = set()
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom):
                continue
            if "wikafkaadapter" not in (node.module or ""):
                continue
            for alias in node.names:
                name = alias.asname if alias.asname else alias.name
                if name in candidates:
                    imported.add(name)
        return imported if imported else candidates

    def _get_base_name(self, base: ast.AST) -> Optional[str]:
        if isinstance(base, ast.Name):
            return base.id
        if isinstance(base, ast.Attribute):
            return base.attr
        return None

    def _extract_topic_from_class(self, class_node: ast.ClassDef) -> Optional[str]:
        for node in class_node.body:
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if not isinstance(target, ast.Name):
                    continue
                if target.id not in {"TOPIC", "topic", "TOPIC_NAME", "topic_name"}:
                    continue
                if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                    return node.value.value
                if isinstance(node.value, ast.Str):
                    return node.value.s
        return None

    def _detect_celery_task(self, node: ast.AST) -> Optional[DetectedCall]:
        if isinstance(node, ast.FunctionDef):
            for decorator in node.decorator_list:
                if isinstance(decorator, ast.Attribute) and decorator.attr in ("task", "periodic_task"):
                    return DetectedCall(call_type="celery", target=node.name, line_number=node.lineno)
        return None

    def _extract_url_from_call(self, node: ast.Call) -> Optional[str]:
        if node.args:
            first = node.args[0]
            if isinstance(first, ast.Str):
                return first.s
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                return first.value
        return None

    # ── CAT-411: endpoint detection ───────────────────────────────────────────

    _HTTP_METHODS: frozenset = frozenset({"get", "post", "put", "delete", "patch", "head", "options"})

    def _detect_endpoints(self, tree: ast.AST, file_path: Path) -> List[Dict[str, Any]]:
        """Detect API endpoints: FastAPI, Flask, DRF @api_view, Django CBVs, Django urls.py."""
        endpoints: List[Dict[str, Any]] = []

        # 1. Decorator-based: FastAPI / Flask / DRF @api_view
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for decorator in node.decorator_list:
                ep = self._parse_endpoint_decorator(decorator, node)
                if ep:
                    endpoints.append(ep)
                    break

        # 2. Django class-based views (CBV)
        endpoints.extend(self._detect_django_cbvs(tree))

        # 3. Django urls.py pattern extraction
        endpoints.extend(self._detect_django_urlpatterns(tree, file_path))

        return endpoints

    def _parse_endpoint_decorator(
        self, decorator: ast.AST, func_node
    ) -> Optional[Dict[str, Any]]:
        """Parse FastAPI / Flask / DRF @api_view decorator."""
        if not isinstance(decorator, ast.Call):
            return None

        func = decorator.func

        # FastAPI / Starlette: @router.get("/path") or @app.post("/path")
        if isinstance(func, ast.Attribute) and func.attr.lower() in self._HTTP_METHODS:
            path = self._extract_first_string_arg(decorator)
            return {
                "method": func.attr.upper(),
                "path": path or "unknown",
                "handler": func_node.name,
                "line": func_node.lineno,
                "framework": "fastapi",
                "param_count": self._count_view_params(func_node),
            }

        # Flask: @app.route("/path", methods=["GET", "POST"])
        if isinstance(func, ast.Attribute) and func.attr == "route":
            path = self._extract_first_string_arg(decorator)
            if path:
                methods = self._extract_kwarg_list(decorator, "methods") or ["GET"]
                return {
                    "method": ",".join(m.upper() for m in methods),
                    "path": path,
                    "handler": func_node.name,
                    "line": func_node.lineno,
                    "framework": "flask",
                    "param_count": self._count_view_params(func_node),
                }

        # DRF: @api_view(['GET', 'POST'])
        if isinstance(func, ast.Name) and func.id == "api_view":
            methods = self._extract_first_list_arg(decorator) or ["GET"]
            return {
                "method": ",".join(m.upper() for m in methods),
                "path": "unknown (see urls.py)",
                "handler": func_node.name,
                "line": func_node.lineno,
                "framework": "django_rest",
                "param_count": self._count_view_params(func_node),
            }

        return None

    # ── Django CBV detection ──────────────────────────────────────────────────

    def _detect_django_cbvs(self, tree: ast.AST) -> List[Dict[str, Any]]:
        """Detect Django / DRF class-based view endpoints."""
        django_bases = self._collect_django_view_bases(tree)
        endpoints: List[Dict[str, Any]] = []

        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue

            view_base: Optional[str] = None
            for base in node.bases:
                name = self._get_base_name(base)
                if name and name in django_bases:
                    view_base = name
                    break

            if not view_base:
                continue

            for item in node.body:
                if not isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue

                # @action(detail=..., methods=[...]) — ViewSet custom action
                action = self._parse_action_decorator(item)
                if action:
                    endpoints.append({
                        "method": action["methods"],
                        "path": f"unknown/{item.name} (see urls.py)",
                        "handler": f"{node.name}.{item.name}",
                        "line": item.lineno,
                        "framework": "django_cbv",
                        "class": node.name,
                        "view_base": view_base,
                        "param_count": self._count_view_params(item),
                    })
                    continue

                # Standard HTTP method handler: get / post / put / patch / delete
                if item.name.lower() in _DJANGO_HTTP_METHODS:
                    endpoints.append({
                        "method": item.name.upper(),
                        "path": "unknown (see urls.py)",
                        "handler": f"{node.name}.{item.name}",
                        "line": item.lineno,
                        "framework": "django_cbv",
                        "class": node.name,
                        "view_base": view_base,
                        "param_count": self._count_view_params(item),
                    })
                    continue

                # DRF ViewSet lifecycle methods: list / create / retrieve / update / partial_update / destroy
                viewset_method = _DJANGO_VIEWSET_ACTIONS.get(item.name)
                if viewset_method:
                    endpoints.append({
                        "method": viewset_method,
                        "path": "unknown (see urls.py)",
                        "handler": f"{node.name}.{item.name}",
                        "line": item.lineno,
                        "framework": "django_viewset",
                        "class": node.name,
                        "view_base": view_base,
                        "param_count": self._count_view_params(item),
                    })

        return endpoints

    def _collect_django_view_bases(self, tree: ast.AST) -> Set[str]:
        """Return the subset of _DJANGO_VIEW_BASES actually imported in this file.

        Falls back to the full registry when no django/rest_framework imports
        are found (handles re-exports and custom base classes).
        """
        imported: Set[str] = set()
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom):
                continue
            module = node.module or ""
            if "django" not in module and "rest_framework" not in module:
                continue
            for alias in node.names:
                name = alias.asname if alias.asname else alias.name
                if name in _DJANGO_VIEW_BASES:
                    imported.add(name)
        return imported if imported else _DJANGO_VIEW_BASES

    def _parse_action_decorator(self, func_node) -> Optional[Dict[str, Any]]:
        """Parse @action(detail=..., methods=[...]) from a DRF ViewSet method."""
        for decorator in func_node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            func = decorator.func
            name = None
            if isinstance(func, ast.Name):
                name = func.id
            elif isinstance(func, ast.Attribute):
                name = func.attr
            if name != "action":
                continue
            methods = self._extract_kwarg_list(decorator, "methods") or ["GET"]
            return {"methods": ",".join(m.upper() for m in methods)}
        return None

    # ── Django urls.py extraction ─────────────────────────────────────────────

    def _detect_django_urlpatterns(
        self, tree: ast.AST, file_path: Path
    ) -> List[Dict[str, Any]]:
        """Extract route → view mappings from Django urls.py files."""
        fname = file_path.name if isinstance(file_path, Path) else Path(file_path).name
        if fname not in ("urls.py", "url.py") and "url" not in fname.lower():
            return []

        endpoints: List[Dict[str, Any]] = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if not (isinstance(target, ast.Name) and target.id == "urlpatterns"):
                    continue
                if isinstance(node.value, ast.List):
                    for elt in node.value.elts:
                        ep = self._parse_url_pattern(elt)
                        if ep:
                            endpoints.append(ep)
        return endpoints

    def _parse_url_pattern(self, node: ast.AST) -> Optional[Dict[str, Any]]:
        """Parse a single path() / re_path() / url() call into an endpoint dict."""
        if not isinstance(node, ast.Call):
            return None

        func = node.func
        func_name: Optional[str] = None
        if isinstance(func, ast.Name):
            func_name = func.id
        elif isinstance(func, ast.Attribute):
            func_name = func.attr

        if func_name not in ("path", "re_path", "url"):
            return None
        if not node.args or len(node.args) < 2:
            return None

        route = self._extract_first_string_arg(node) or "unknown"
        handler = self._resolve_view_name(node.args[1])
        name_kw = next(
            (kw.value for kw in node.keywords if kw.arg == "name"), None
        )
        url_name = None
        if isinstance(name_kw, ast.Constant):
            url_name = name_kw.value
        elif isinstance(name_kw, ast.Str):
            url_name = name_kw.s

        return {
            "method": "GET,POST,PUT,PATCH,DELETE",
            "path": route,
            "handler": handler,
            "line": node.lineno,
            "framework": "django_urls",
            "url_name": url_name,
            "param_count": 0,
        }

    def _resolve_view_name(self, node: ast.AST) -> str:
        """Resolve a view reference AST node to a readable string."""
        if isinstance(node, ast.Attribute):
            if isinstance(node.value, ast.Name):
                return f"{node.value.id}.{node.attr}"
            return node.attr
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Call):
            # MyView.as_view() — recurse into the called object
            return self._resolve_view_name(node.func)
        return "unknown"

    # ── shared decorator argument helpers ─────────────────────────────────────

    def _extract_first_string_arg(self, call_node: ast.Call) -> Optional[str]:
        if call_node.args:
            arg = call_node.args[0]
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                return arg.value
            if isinstance(arg, ast.Str):
                return arg.s
        return None

    def _extract_kwarg_list(self, call_node: ast.Call, keyword: str) -> Optional[List[str]]:
        for kw in call_node.keywords:
            if kw.arg == keyword and isinstance(kw.value, ast.List):
                return [
                    (elt.value if isinstance(elt, ast.Constant) else elt.s)
                    for elt in kw.value.elts
                    if isinstance(elt, (ast.Constant, ast.Str))
                ]
        return None

    def _extract_first_list_arg(self, call_node: ast.Call) -> Optional[List[str]]:
        if call_node.args and isinstance(call_node.args[0], ast.List):
            return [
                (elt.value if isinstance(elt, ast.Constant) else elt.s)
                for elt in call_node.args[0].elts
                if isinstance(elt, (ast.Constant, ast.Str))
            ]
        return None

    def _count_view_params(self, func_node) -> int:
        return len([
            a.arg for a in func_node.args.args
            if a.arg not in ("self", "cls", "request", "db")
        ])

    # ── CAT-411: code quality / anti-pattern metrics ──────────────────────────

    _LARGE_FILE_LINES: int = 300
    _LARGE_FUNCTION_LINES: int = 50
    _HIGH_COMPLEXITY: int = 10
    _DEEP_NESTING: int = 3
    _MANY_PARAMS: int = 5
    _LARGE_CLASS_METHODS: int = 10

    def _compute_code_quality_metrics(self, tree: ast.AST, line_count: int) -> Dict[str, Any]:
        large_functions: List[Dict] = []
        high_complexity_functions: List[Dict] = []
        deep_nesting_functions: List[Dict] = []
        many_params_functions: List[Dict] = []
        large_classes: List[Dict] = []

        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                end_line = getattr(node, "end_lineno", node.lineno)
                func_lines = end_line - node.lineno + 1

                if func_lines > self._LARGE_FUNCTION_LINES:
                    large_functions.append({"name": node.name, "lines": func_lines, "line": node.lineno})

                cc = self._cyclomatic_complexity(node)
                if cc > self._HIGH_COMPLEXITY:
                    high_complexity_functions.append({"name": node.name, "complexity": cc, "line": node.lineno})

                depth = self._max_nesting_depth(node)
                if depth > self._DEEP_NESTING:
                    deep_nesting_functions.append({"name": node.name, "depth": depth, "line": node.lineno})

                params = [a.arg for a in node.args.args if a.arg not in ("self", "cls")]
                if len(params) > self._MANY_PARAMS:
                    many_params_functions.append({"name": node.name, "param_count": len(params), "line": node.lineno})

            elif isinstance(node, ast.ClassDef):
                methods = [n for n in node.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
                if len(methods) > self._LARGE_CLASS_METHODS:
                    large_classes.append({"name": node.name, "method_count": len(methods), "line": node.lineno})

        anti_pattern_count = (
            len(large_functions) + len(large_classes)
            + len(high_complexity_functions) + len(deep_nesting_functions)
            + len(many_params_functions)
        )

        return {
            "is_large_file": line_count > self._LARGE_FILE_LINES,
            "large_functions": large_functions,
            "large_classes": large_classes,
            "high_complexity_functions": high_complexity_functions,
            "deep_nesting_functions": deep_nesting_functions,
            "many_params_functions": many_params_functions,
            "anti_pattern_count": anti_pattern_count,
        }

    def _cyclomatic_complexity(self, func_node: ast.AST) -> int:
        complexity = 1
        for node in ast.walk(func_node):
            if isinstance(node, (ast.If, ast.For, ast.While, ast.ExceptHandler, ast.With, ast.Assert)):
                complexity += 1
            elif isinstance(node, ast.BoolOp):
                complexity += len(node.values) - 1
        return complexity

    def _max_nesting_depth(self, node: ast.AST, depth: int = 0) -> int:
        _CONTROL = (ast.If, ast.For, ast.While, ast.With, ast.Try, ast.ExceptHandler)
        max_d = depth
        for child in ast.iter_child_nodes(node):
            child_depth = self._max_nesting_depth(
                child, depth + 1 if isinstance(child, _CONTROL) else depth
            )
            if child_depth > max_d:
                max_d = child_depth
        return max_d

    # ── existing AST metadata ─────────────────────────────────────────────────

    def _extract_ast_metadata(self, tree: ast.AST) -> Dict[str, Any]:
        classes = []
        functions = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                classes.append({
                    "name": node.name,
                    "line": node.lineno,
                    "methods": [m.name for m in node.body if isinstance(m, ast.FunctionDef)],
                })
            elif isinstance(node, ast.FunctionDef):
                functions.append({
                    "name": node.name,
                    "line": node.lineno,
                    "args": [arg.arg for arg in node.args.args],
                })
        return {"classes": classes, "functions": functions}

    def _extract_dependencies(self, tree: ast.AST) -> List[str]:
        dependencies = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                if node.module and not node.module.startswith(("builtins", "sys", "os")):
                    dependencies.append(node.module)
        return dependencies


# ── static graph engine ───────────────────────────────────────────────────────

class StaticGraphEngine:
    """Static graph construction engine."""

    def __init__(self, github_client: GitHubClient):
        self.github_client = github_client
        self.ast_parser = ASTParser()
        self.logger = logger.bind(component="static_graph_engine")

    async def analyze_repository(self, db: AsyncSession, scan_run: ScanRun):
        """Analyze repository and build static graph."""
        from persistence.models import CodeSnapshot
        code_snapshot = await db.get(CodeSnapshot, scan_run.code_snapshot_id)
        repo_path = self.github_client.get_repo_path(
            code_snapshot.repo_name,
            code_snapshot.commit_sha,
        )

        self.logger.info("Starting static analysis", scan_id=scan_run.id, repo_path=str(repo_path))

        python_files = [
            p for p in repo_path.rglob("*.py")
            if not _should_skip(p, repo_path)
        ]
        self.logger.info(
            "Discovered Python files",
            total=len(python_files),
            scan_id=scan_run.id,
        )

        config_data = await self._parse_config_files(repo_path)
        parsed_modules = await self._parse_files_parallel(python_files)

        await self._create_service_records(db, scan_run, config_data)
        await self._create_module_records(db, scan_run, parsed_modules)
        await self._build_static_edges(db, scan_run, parsed_modules)

        self.logger.info(
            "Static analysis completed",
            scan_id=scan_run.id,
            modules_parsed=len(parsed_modules),
        )

    async def _parse_config_files(self, repo_path: Path) -> Dict[str, Any]:
        config_data = {}
        for config_file in [
            repo_path / "production.py",
            repo_path / "settings.py",
            repo_path / "config.py",
        ]:
            if config_file.exists():
                try:
                    service_name = self._extract_service_name(config_file)
                    if service_name:
                        config_data["service_name"] = service_name
                        self.logger.info(
                            "Extracted ELASTIC_APM service name",
                            config_file=str(config_file),
                            service_name=service_name,
                        )
                        break
                except Exception as e:
                    self.logger.warning(
                        "Failed to parse config file",
                        config_file=str(config_file),
                        error=str(e),
                    )
        return config_data

    def _extract_service_name(self, config_file: Path) -> Optional[str]:
        try:
            source = config_file.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(config_file))
        except Exception:
            return None

        for node in ast.walk(tree):
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if not (isinstance(target, ast.Name) and target.id == "ELASTIC_APM"):
                    continue
                if not isinstance(node.value, ast.Dict):
                    continue
                for key, value in zip(node.value.keys, node.value.values):
                    key_str = (
                        key.value if isinstance(key, ast.Constant)
                        else key.s if isinstance(key, ast.Str) else None
                    )
                    if key_str != "SERVICE_NAME":
                        continue
                    if isinstance(value, ast.Constant) and isinstance(value.value, str):
                        return value.value
                    if isinstance(value, ast.Str):
                        return value.s
        return None

    async def _parse_files_parallel(self, python_files: List[Path]) -> List[ParsedModule]:
        loop = asyncio.get_event_loop()
        with ThreadPoolExecutor(max_workers=settings.max_concurrent_ast_parsing) as executor:
            tasks = [
                loop.run_in_executor(executor, self.ast_parser.parse_file, f)
                for f in python_files
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
        return [r for r in results if isinstance(r, ParsedModule)]

    async def _create_service_records(self, db: AsyncSession, scan_run: ScanRun, config_data: Dict[str, Any]):
        target_service = Service(
            scan_run_id=scan_run.id,
            name=scan_run.target_service,
            is_target=True,
            is_external=False,
            config_data=config_data,
        )
        db.add(target_service)
        await db.commit()

    async def _create_module_records(self, db: AsyncSession, scan_run: ScanRun, parsed_modules: List[ParsedModule]):
        result = await db.execute(
            select(Service).where(
                Service.scan_run_id == scan_run.id,
                Service.is_target.is_(True),
            )
        )
        target_service = result.scalar_one_or_none()
        if not target_service:
            return

        for pm in parsed_modules:
            module = Module(
                scan_run_id=scan_run.id,
                service_id=target_service.id,
                name=pm.module_name,
                file_path=pm.file_path,
                ast_data=pm.ast_data,
                dependencies=pm.dependencies,
                http_calls=[c.__dict__ for c in pm.detected_calls if c.call_type == "http"],
                kafka_consumers=[c.__dict__ for c in pm.detected_calls if c.call_type == "kafka_consumer"],
                kafka_producers=[c.__dict__ for c in pm.detected_calls if c.call_type == "kafka_producer"],
                celery_tasks=[c.__dict__ for c in pm.detected_calls if c.call_type == "celery"],
                # CAT-411
                line_count=pm.line_count,
                endpoints=pm.endpoints,
                code_quality_metrics=pm.code_quality_metrics,
            )
            db.add(module)

        await db.commit()

    async def _build_static_edges(self, db: AsyncSession, scan_run: ScanRun, parsed_modules: List[ParsedModule]):
        self.logger.info("Building static edges", scan_id=scan_run.id, modules=len(parsed_modules))

        result = await db.execute(
            select(Service).where(Service.scan_run_id == scan_run.id, Service.is_target.is_(True))
        )
        target_service = result.scalar_one_or_none()
        if not target_service:
            self.logger.warning("No target service found, skipping edge creation")
            return

        modules_result = await db.execute(select(Module).where(Module.scan_run_id == scan_run.id))
        modules = modules_result.scalars().all()

        service_names = {target_service.name}
        service_edges_seen: Set[tuple] = set()
        module_edges_seen: Set[tuple] = set()

        for module in modules:
            # Service-to-service edges from HTTP calls
            for http_call in module.http_calls or []:
                target_url = http_call.get("target", "")
                if not target_url:
                    continue
                target_service_name = self._resolve_service_from_url(target_url)
                if not target_service_name:
                    await self._log_mapping_issue(
                        db, scan_run.id, "unresolved_service",
                        f"Could not resolve service from URL: {target_url}",
                        module.file_path, http_call.get("line_number"),
                        {"url": target_url, "method": http_call.get("method")},
                    )
                    continue
                if target_service_name not in service_names:
                    await self._ensure_service_exists(db, scan_run.id, target_service_name, is_external=True)
                    service_names.add(target_service_name)
                edge_key = ("service", target_service.name, "service", target_service_name, "http")
                if edge_key not in service_edges_seen:
                    service_edges_seen.add(edge_key)
                    db.add(Edge(
                        scan_run_id=scan_run.id,
                        source_type="service", source_id=target_service.name,
                        target_type="service", target_id=target_service_name,
                        edge_type="http", is_static=True, is_runtime=False,
                        static_data={
                            "method": http_call.get("method"),
                            "url": target_url,
                            "source_module": module.name,
                            "line_number": http_call.get("line_number"),
                        },
                    ))

            # Service-to-service edges from Kafka producers
            for kafka_producer in module.kafka_producers or []:
                topic = kafka_producer.get("target", "")
                if not topic:
                    continue
                target_service_name = self._resolve_service_from_kafka_topic(topic)
                if target_service_name:
                    if target_service_name not in service_names:
                        await self._ensure_service_exists(db, scan_run.id, target_service_name, is_external=True)
                        service_names.add(target_service_name)
                    edge_key = ("service", target_service.name, "service", target_service_name, "kafka")
                    if edge_key not in service_edges_seen:
                        service_edges_seen.add(edge_key)
                        db.add(Edge(
                            scan_run_id=scan_run.id,
                            source_type="service", source_id=target_service.name,
                            target_type="service", target_id=target_service_name,
                            edge_type="kafka", is_static=True, is_runtime=False,
                            static_data={
                                "topic": topic,
                                "source_module": module.name,
                                "line_number": kafka_producer.get("line_number"),
                                "class_name": kafka_producer.get("context", {}).get("class_name"),
                            },
                        ))

            # Module-to-module edges from imports
            for dependency in module.dependencies or []:
                dep_module = next((m for m in modules if m.name == dependency), None)
                if dep_module:
                    edge_key = ("module", module.name, "module", dependency, "import")
                    if edge_key not in module_edges_seen:
                        module_edges_seen.add(edge_key)
                        db.add(Edge(
                            scan_run_id=scan_run.id,
                            source_type="module", source_id=module.name,
                            target_type="module", target_id=dependency,
                            edge_type="import", is_static=True, is_runtime=False,
                        ))

        await db.commit()
        self.logger.info(
            "Static edges created",
            scan_id=scan_run.id,
            service_edges=len(service_edges_seen),
            module_edges=len(module_edges_seen),
        )

    def _resolve_service_from_url(self, url: str) -> Optional[str]:
        if not url or not isinstance(url, str):
            return None
        url = url.replace("https://", "").replace("http://", "").strip("/")
        parts = url.split("/")[0].split(".")
        if not parts:
            return None
        service_name = parts[0].lower()
        for prefix in ["svc-", "service-", "app-", "api-"]:
            if service_name.startswith(prefix):
                service_name = service_name[len(prefix):]
        for suffix in ["-service", "-svc", "-app", "-api"]:
            if service_name.endswith(suffix):
                service_name = service_name[: -len(suffix)]
        if len(parts) > 1 and not any(
            kw in url.lower() for kw in ["internal", "local", "dev", "staging"]
        ):
            return None
        return service_name or None

    def _resolve_service_from_kafka_topic(self, topic: str) -> Optional[str]:
        if not topic or not isinstance(topic, str):
            return None
        topic_lower = topic.lower()
        if "-service-" in topic_lower:
            return topic_lower.split("-service-")[0] or None
        for suffix in ["-events", "-commands", "-requests", "-responses"]:
            if topic_lower.endswith(suffix):
                service_name = topic_lower[: -len(suffix)]
                for prefix in ["svc-", "service-", "app-", "api-"]:
                    if service_name.startswith(prefix):
                        service_name = service_name[len(prefix):]
                return service_name or None
        return None

    async def _ensure_service_exists(
        self, db: AsyncSession, scan_run_id: str, service_name: str, is_external: bool = True
    ):
        result = await db.execute(
            select(Service).where(Service.scan_run_id == scan_run_id, Service.name == service_name)
        )
        existing = result.scalar_one_or_none()
        if existing:
            return existing
        service = Service(scan_run_id=scan_run_id, name=service_name, is_target=False, is_external=is_external)
        db.add(service)
        await db.flush()
        return service

    async def _log_mapping_issue(
        self,
        db: AsyncSession,
        scan_run_id: str,
        issue_type: str,
        description: str,
        file_path: Optional[str] = None,
        line_number: Optional[int] = None,
        context: Optional[Dict[str, Any]] = None,
    ):
        db.add(MappingIssue(
            scan_run_id=scan_run_id,
            issue_type=issue_type,
            description=description,
            file_path=file_path,
            line_number=line_number,
            context=context or {},
        ))
