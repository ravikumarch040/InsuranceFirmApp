# AGENTS.md

## Cursor Cloud specific instructions

This repository is **design/documentation-only**. It contains no runnable application.

Tracked files:
- `insurance-platform-design.md` — system design document for a (not-yet-implemented) insurance backend platform.
- `insurance_platform_architecture.png` / `claims_durable_workflow.png` — architecture diagrams.

Implications for setup/testing:
- There is nothing to install, lint, build, test, or run. There are no dependency manifests (`requirements*.txt`, `pyproject.toml`, `package.json`), no `Dockerfile`/`docker-compose.yml`, and no source directories (`api/`, `dashboard/`, `functions/`).
- The startup update script is effectively a no-op; it only installs Python deps *if* a `requirements*.txt` ever appears, so it stays correct after code is added.
- All Python/FastAPI/Redis/Streamlit/Azure snippets inside `insurance-platform-design.md` are aspirational design, not code that exists on disk. The doc's "Local Development Setup" (`docker compose up --build`) cannot work until the described code, Dockerfiles, and `docker-compose.yml` are actually written.
- If a future task is to *implement* the platform, follow the structure in `insurance-platform-design.md` (§4 Project Structure, §9 Local Development Setup): Python 3.11+, FastAPI, PostgreSQL 15, Redis 7, Streamlit, and Azure Durable Functions.
