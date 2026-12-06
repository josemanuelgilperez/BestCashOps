#!/usr/bin/env python3
"""Compatibility entry point: only prepare selected Wallapop adverts."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from base.amazon_import.prepare_wallapop_content import main

if __name__ == "__main__":
    raise SystemExit(main())
