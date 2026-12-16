"""Command-line interface for running declarative mini_etl pipelines."""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

import pandas as pd

from .engine import PipelineError, load_pipeline, run_pipeline, serializable_rows


def _print_frame(title: str, rows: list[dict[str, Any]]) -> None:
    print(f"\n{title} ({len(rows)} rows)")
    if rows:
        print(pd.DataFrame(serializable_rows(rows)).to_string(index=False, max_rows=100))
    else:
        print("(no rows)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mini-etl", description="Run a reusable YAML ETL pipeline")
    subparsers = parser.add_subparsers(dest="command", required=True)
    run = subparsers.add_parser("run", help="execute a pipeline")
    run.add_argument("pipeline", help="path to the YAML pipeline")
    mode = run.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="read, transform, and preview without writing")
    mode.add_argument("--load", action="store_true", help="execute and write configured targets")
    run.add_argument("--json", action="store_true", help="print row data as JSON")
    args = parser.parse_args(argv)
    try:
        config = load_pipeline(args.pipeline)
        result = run_pipeline(config, dry_run=args.dry_run)
        if args.json:
            print(json.dumps({"rows": serializable_rows(result.rows),
                              "rejected": serializable_rows(result.rejected),
                              "metrics": result.metrics, "targets": result.targets}, indent=2))
        else:
            _print_frame("Clean output", result.rows)
            _print_frame("Rejected rows", result.rejected)
            print("\nStep metrics")
            if result.metrics:
                print(pd.DataFrame(result.metrics).to_string(index=False))
            if args.dry_run:
                print(f"\nDry run complete — clean: {len(result.rows)}, rejected: {len(result.rejected)}. No targets written.")
            else:
                print(f"\nLoad complete — {result.targets}")
        expected = config.get("expected", config.get("output", {}).get("expected_dry_run_counts", {}))
        if args.dry_run and expected:
            clean_expected = expected.get("clean", expected.get("rows"))
            reject_expected = expected.get("reject", expected.get("rejected"))
            if ((clean_expected is not None and len(result.rows) != int(clean_expected)) or
                    (reject_expected is not None and len(result.rejected) != int(reject_expected))):
                print(f"Expected clean/rejected counts {clean_expected}/{reject_expected}; observed {len(result.rows)}/{len(result.rejected)}", file=sys.stderr)
                return 1
        return 0
    except (PipelineError, OSError, ValueError, KeyError) as exc:
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
