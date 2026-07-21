# Contributing

Use Python 3.13 through `uv`, while keeping source compatible with Python 3.10+. Before a
pull request, run `uv sync --all-groups`, `uv run ruff check .`, `uv run ruff format --check .`,
and `uv run pytest -q`. Keep task handlers safe, bounded, typed, and JSON-serializable. Do not
add arbitrary user code execution, file upload, authentication frameworks, or extra databases
to Phase 1.
