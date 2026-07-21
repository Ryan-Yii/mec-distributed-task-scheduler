# Phase 1 Implementation Plan

1. Initialize uv/Python tooling, repository metadata, and baseline checks. Verify the
   isolated interpreter before every project command. **Commit:** tooling.
2. Specify architecture and the task domain. Write failing state machine, schema,
   registry, and policy tests, then implement the smallest passing modules. **Commit:**
   domain.
3. Add Redis repository operations and transaction-based claiming. Exercise it with
   fakeredis and optional real-Redis integration tests. **Commit:** queue.
4. Add safe task handlers, subprocess timeout execution, retry policy, and worker
   registration/heartbeat loop. **Commit:** worker.
5. Add FastAPI routes, dependency wiring, uniform errors, and API tests. **Commit:** API.
6. Build the Streamlit API-only dashboard and all Docker/Compose services. **Commit:** UI.
7. Add smoke test, CI workflow, bilingual guides, API/architecture/roadmap documents;
   run format, lint, unit/integration tests, compose config, compose smoke test, and make
   the final documentation commit.
