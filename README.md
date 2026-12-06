# AtlasDataHub

AI-Native lightweight multi-domain data and knowledge management middle platform.

## Stage 0B Foundation

- **Dual-Repo Boundary**: Strictly isolated from `../AtlasRAG` at the Python import layer (`scripts/check_import_boundaries.py`), interacting exclusively via MCP Streamable HTTP with short-lived internal JWTs and shared infrastructure (`PostgreSQL 17.8`, `Redis 8.2.10`, `Milvus v2.6.20`).
- **ADR-003 Local-Only Knowledge**: No external web search or `WEB#` citations; integrates solely with `AtlasRAG` Stage 13 `search_domain_docs` (`mcp_session_id = f"mcp_{trace_id}"`) and two-phase DB-Doc metric conflict detection.
- **Offline Verification Gate**: Run `make setup` once, then `make verify` runs 100% offline (`ruff`, `mypy --strict`, boundary checks, `pytest`).
