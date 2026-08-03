# Extensible Scheduler Instrumentation Plan

1. Extend the existing `TaskRegistry` and scheduling protocol with structured results,
   deterministic selection, explicit unknown-name errors, and compatibility tests before source
   changes.
2. Add bounded worker capability defaults to the existing worker record and heartbeat path so
   pre-extension Redis JSON and API clients continue to work.
3. Add an append-only Redis event sink. Core state commits first; event delivery failures are
   logged explicitly without rolling back or corrupting the committed scheduler state.
4. Add Pydantic workload traces, injected-clock replay, JSON run manifests, stable task/event
   exports, and a nonzero-exit data validator without comparing policy performance.
5. Verify runnable examples and synchronized documentation, then run focused/full tests, Ruff,
   Compose validation, and an isolated real-Redis smoke test.

Out of scope: lease recovery, idempotent submission, arbitrary user code, LLM/GPU runtimes,
additional built-in scheduling policies, policy-performance conclusions, releases, and changes
to Draft PR #2.
