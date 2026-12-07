#!/usr/bin/env python3
"""Static AST boundary checker enforcing dual-repo isolation and layer purity."""

from __future__ import annotations

import argparse
import ast
import sys
from dataclasses import dataclass
from pathlib import Path

SCAN_DIRECTORIES = ("services", "migrations", "scripts", "tests", "benchmarks")

GLOBAL_FORBIDDEN_PREFIXES = (
    "atlasrag",
    "searxng",
)

PRODUCTION_FORBIDDEN_PREFIXES = (
    "tests",
    "pytest",
)

SCHEMA_FORBIDDEN_PREFIXES = (
    "psycopg",
    "psycopg_pool",
    "sqlalchemy",
    "alembic",
    "redis",
    "httpx",
    "fastapi",
    "starlette",
    "uvicorn",
    "mcp",
)

# This module processes untrusted SQL. Admit only its pure dependencies so new I/O
# SDKs and transitive imports of application hosts also require explicit review.
COMPILER_ALLOWED_IMPORTS = (
    "__future__",
    "collections",
    "dataclasses",
    "datetime",
    "hashlib",
    "json",
    "re",
    "types",
    "typing",
    "pydantic",
    "sqlglot",
    "services.control_plane.schemas.contracts",
    "services.control_plane.schemas.physical_names",
)

KNOWLEDGE_ALLOWED_IMPORTS = (
    "base64",
    "binascii",
    "hashlib",
    "re",
    "unicodedata",
    "collections.abc",
    "contextlib",
    "dataclasses",
    "datetime",
    "time",
    "typing",
    "pydantic",
    "services.control_plane.repositories.errors",
    "services.control_plane.repositories.idempotency",
    "services.control_plane.repositories.protocols",
    "services.control_plane.schemas.contracts",
    "services.control_plane.services.governance_service",
)

CONFLICT_ALLOWED_IMPORTS = (
    "collections.abc",
    "datetime",
    "hashlib",
    "json",
    "re",
    "pydantic",
    "sqlglot",
    "sqlglot.errors",
    "services.control_plane.schemas.contracts",
)

LINEAGE_ALLOWED_IMPORTS = (
    "__future__",
    "collections",
    "collections.abc",
    "enum",
    "hashlib",
    "hmac",
    "networkx",
    "pydantic",
    "re",
    "secrets",
    "types",
    "typing",
    "services.control_plane.schemas.contracts",
    "services.control_plane.schemas.physical_names",
    "services.control_plane.services.errors",
)

MIGRATION_FORBIDDEN_PREFIXES = (
    "fastapi",
    "starlette",
    "uvicorn",
    "mcp",
    "services.control_plane.main",
    "services.data_mcp",
)


@dataclass(frozen=True, order=True)
class BoundaryViolation:
    """Deterministic static import boundary violation."""

    path: str
    line: int
    message: str

    def render(self) -> str:
        return f"{self.path}:{self.line}: {self.message}"


def _matches_prefix(target: str, prefixes: tuple[str, ...]) -> str | None:
    for prefix in prefixes:
        if target == prefix or target.startswith(f"{prefix}."):
            return prefix
    return None


def _extract_import_targets(node: ast.Import | ast.ImportFrom) -> tuple[str, ...]:
    if isinstance(node, ast.Import):
        return tuple(alias.name for alias in node.names)
    base = node.module or ""
    if not base:
        return ()
    targets = [base]
    targets.extend(f"{base}.{alias.name}" for alias in node.names if alias.name != "*")
    return tuple(targets)


class _RepositoryCalls(ast.NodeVisitor):
    """Only the designated UoW owns transaction finalization."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.violations: list[BoundaryViolation] = []
        self.in_memory_uow = False

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        outer = self.in_memory_uow
        self.in_memory_uow = (
            self.path == "services/control_plane/repositories/memory.py"
            and node.col_offset == 0
            and node.name == "InMemoryControlPlaneUnitOfWork"
        )
        self.generic_visit(node)
        self.in_memory_uow = outer

    def visit_Call(self, node: ast.Call) -> None:
        if (
            not self.in_memory_uow
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in {"commit", "rollback"}
        ):
            self.violations.append(
                BoundaryViolation(
                    self.path,
                    node.lineno,
                    f"repository may not call .{node.func.attr}(); transaction belongs to UoW",
                )
            )
        self.generic_visit(node)


def scan_python_file(path: Path, root: Path) -> list[BoundaryViolation]:
    """Inspect a single Python source file for prohibited cross-repo or layer imports."""
    rel_path = path.relative_to(root).as_posix()
    try:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=rel_path)
    except SyntaxError as exc:
        return [BoundaryViolation(rel_path, exc.lineno or 1, f"syntax error: {exc.msg}")]

    violations: list[BoundaryViolation] = []
    is_production = rel_path.startswith("services/")
    is_schema = rel_path.startswith("services/control_plane/schemas/")
    is_compiler = rel_path in {
        "services/data_mcp/policy_compiler.py",
        "services/control_plane/schemas/physical_names.py",
    }
    is_lineage = rel_path == "services/control_plane/services/lineage_service.py"
    is_conflict = rel_path == "services/control_plane/services/conflict_detector.py"
    is_knowledge = rel_path == "services/control_plane/services/knowledge_sync_service.py"
    is_migration = rel_path.startswith("migrations/")
    if (
        rel_path.startswith("services/control_plane/repositories/")
        and rel_path != "services/control_plane/repositories/uow.py"
    ):
        calls = _RepositoryCalls(rel_path)
        calls.visit(tree)
        violations.extend(calls.violations)

    assistant_modules = {"state", "planner", "synthesizer", "graph"}
    assistant_pure = rel_path in {f"services/assistant/{name}.py" for name in assistant_modules}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        if rel_path == "services/orchestrator/masking.py":
            modules = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
            )
            allowed_masking = {
                "collections.abc",
                "datetime",
                "decimal",
                "hashlib",
                "hmac",
                "re",
                "services.control_plane.schemas.contracts",
                "services.control_plane.services.shadow_swap_service",
            }
            if (isinstance(node, ast.ImportFrom) and node.level) or any(
                m not in allowed_masking for m in modules
            ):
                violations.append(
                    BoundaryViolation(rel_path, node.lineno, "masking must remain pure")
                )
        if assistant_pure:
            modules = (
                [a.name for a in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
            )
            allowed_modules = {
                "typing",
                "re",
                "difflib",
                "json",
                "pydantic",
                "langgraph.graph",
                "langgraph.graph.state",
                "services.control_plane.schemas.contracts",
                "services.control_plane.services.errors",
                *(f"services.assistant.{name}" for name in assistant_modules),
            }
            if (isinstance(node, ast.ImportFrom) and node.level) or any(
                m not in allowed_modules for m in modules
            ):
                violations.append(
                    BoundaryViolation(
                        rel_path,
                        node.lineno,
                        "pure assistant module may not import this dependency",
                    )
                )
        if is_compiler or is_lineage or is_conflict or is_knowledge:
            modules = (
                [a.name for a in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
            )
            for module in modules:
                allowed = (
                    module in LINEAGE_ALLOWED_IMPORTS
                    if is_lineage
                    else bool(_matches_prefix(module, COMPILER_ALLOWED_IMPORTS))
                )
                if is_knowledge:
                    allowed = module in KNOWLEDGE_ALLOWED_IMPORTS
                if is_conflict:
                    allowed = module in CONFLICT_ALLOWED_IMPORTS
                if is_lineage and isinstance(node, ast.ImportFrom) and module == "networkx":
                    allowed = all(
                        a.name
                        in {
                            "DiGraph",
                            "is_directed_acyclic_graph",
                            "single_source_shortest_path_length",
                        }
                        for a in node.names
                    )
                if (isinstance(node, ast.ImportFrom) and node.level) or not allowed:
                    violations.append(
                        BoundaryViolation(
                            rel_path,
                            node.lineno,
                            f"pure {Path(rel_path).stem.replace('_', ' ')} may not import '{module}'",
                        )
                    )
        targets = _extract_import_targets(node)
        if (
            isinstance(node, ast.ImportFrom)
            and node.level
            and rel_path.startswith(("services/mcp_clients/", "services/knowledge_sync/"))
        ):
            # Resolve package-relative forms such as "from .. import warehouse".
            package = rel_path.split("/")[: -node.level]
            base = ".".join([*package, *([node.module] if node.module else [])])
            targets = (base, *(f"{base}.{alias.name}" for alias in node.names))
        for target in targets:
            forbidden_global = _matches_prefix(target, GLOBAL_FORBIDDEN_PREFIXES)
            if forbidden_global is not None:
                violations.append(
                    BoundaryViolation(
                        rel_path,
                        node.lineno,
                        f"cross-repo or external-search import '{target}' is strictly forbidden "
                        f"(matched '{forbidden_global}')",
                    )
                )
                break

            if is_production:
                forbidden_prod = _matches_prefix(target, PRODUCTION_FORBIDDEN_PREFIXES)
                if forbidden_prod is not None:
                    violations.append(
                        BoundaryViolation(
                            rel_path,
                            node.lineno,
                            f"production module may not import test package '{target}'",
                        )
                    )

            if rel_path.startswith("services/control_plane/services/") and _matches_prefix(
                target, SCHEMA_FORBIDDEN_PREFIXES
            ):
                violations.append(
                    BoundaryViolation(
                        rel_path, node.lineno, f"governance service may not import '{target}'"
                    )
                )
                break

            if (
                rel_path.startswith(
                    ("services/data_mcp/", "services/mcp_clients/", "services/knowledge_sync/")
                )
                or rel_path.startswith("services/control_plane/services/")
            ) and _matches_prefix(target, ("services.warehouse",)):
                violations.append(
                    BoundaryViolation(
                        rel_path,
                        node.lineno,
                        "warehouse writer adapter belongs outside read and domain services",
                    )
                )
                break

            if is_schema:
                forbidden_schema = _matches_prefix(target, SCHEMA_FORBIDDEN_PREFIXES)
                if forbidden_schema is not None:
                    violations.append(
                        BoundaryViolation(
                            rel_path,
                            node.lineno,
                            f"pure contract module may not import I/O or framework '{target}'",
                        )
                    )

            if is_migration:
                forbidden_mig = _matches_prefix(target, MIGRATION_FORBIDDEN_PREFIXES)
                if forbidden_mig is not None:
                    violations.append(
                        BoundaryViolation(
                            rel_path,
                            node.lineno,
                            f"Alembic migration module may not import runtime module '{target}'",
                        )
                    )

    return violations


def check_repository(root: Path) -> list[BoundaryViolation]:
    """Scan all governed directories under the repository root."""
    violations: list[BoundaryViolation] = []
    for directory in SCAN_DIRECTORIES:
        dir_path = root / directory
        if not dir_path.is_dir():
            continue
        for py_file in sorted(dir_path.rglob("*.py")):
            violations.extend(scan_python_file(py_file, root))
    return sorted(violations)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root path to inspect.",
    )
    args = parser.parse_args()
    violations = check_repository(args.root.resolve())
    for item in violations:
        print(item.render(), file=sys.stderr)
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
