"""Validate an exported scheduler benchmark without contacting Redis."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from mec_scheduler.benchmarking import validate_benchmark_export


def load_json(path: Path):
    """Load one UTF-8 benchmark artifact."""
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> int:
    """Rebuild each policy summary from its committed raw task records."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", type=Path)
    arguments = parser.parse_args()
    output_dir = arguments.output_dir
    validate_benchmark_export(
        workload_payload=load_json(output_dir / "workload.json"),
        summary_payload=load_json(output_dir / "summary.json"),
        task_records_payload=load_json(output_dir / "task_records.json"),
    )
    print(f"Benchmark output is valid: {output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
