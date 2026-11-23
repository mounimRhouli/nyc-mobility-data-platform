"""Download TLC files for the streaming replay demo.

Example: python lambda/producer/download_stream_data.py --year 2025 --months 1 --vehicles yellow
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
from core.config.settings import settings
from src.downloads import download_file, make_session
from src.paths import TAXI_ZONE_LOOKUP, iter_download_targets


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    parser.add_argument("--vehicles", nargs="+", choices=sorted(settings.TLC_FILE_PATTERNS),
                        default=list(settings.TLC_FILE_PATTERNS))
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    if args.year < 2009 or args.year > 9999:
        parser.error("year must be between 2009 and 9999")
    if any(month < 1 or month > 12 for month in args.months):
        parser.error("months must be between 1 and 12")
    return args


def main(argv=None):
    args = parse_args(argv)
    failures = 0
    with make_session(settings.MAX_RETRIES) as session:
        targets = [(f"{settings.TLC_LOOKUP_URL}/taxi_zone_lookup.csv", TAXI_ZONE_LOOKUP)]
        targets.extend((url, path) for _, _, _, url, path in iter_download_targets(
            vehicle_types=args.vehicles, years=[args.year], months=args.months,
            skip_existing=False))
        for url, destination in targets:
            if destination.exists() and not args.overwrite:
                print(f"Skipping existing file: {destination}")
                continue
            try:
                size = download_file(url, destination, session, settings.HTTP_TIMEOUT)
                print(f"Downloaded {destination.name}: {size:,} bytes")
            except (requests.RequestException, OSError, ValueError) as exc:
                failures += 1
                print(f"Failed to download {url}: {exc}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
