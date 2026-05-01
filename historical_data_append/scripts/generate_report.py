#!/usr/bin/env python3
"""
Generate a migration status report from the checkpoint database.
Can be run at any time during or after the migration.

Usage:
    python scripts/generate_report.py
    python scripts/generate_report.py --output reports/
    python scripts/generate_report.py --checkpoint checkpoints/checkpoint.db
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.checkpoint import CheckpointStore
from src.config import load_config
from src.reporter import generate_report


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/settings.yaml")
    parser.add_argument("--output", default=".", help="Output directory for report files")
    parser.add_argument("--checkpoint", help="Override checkpoint path")
    args = parser.parse_args()

    config = load_config(args.config)
    cp_path = args.checkpoint or config.pipeline.checkpoint_path

    if not Path(cp_path).exists():
        print(f"Checkpoint not found: {cp_path}")
        sys.exit(1)

    checkpoint = CheckpointStore(cp_path)
    summary = checkpoint.summary()
    print("Status summary:", summary)

    Path(args.output).mkdir(parents=True, exist_ok=True)
    paths = generate_report(checkpoint, args.output)
    print(f"Report written: {paths['html']}")
    print(f"CSV written:    {paths['csv']}")


if __name__ == "__main__":
    main()
