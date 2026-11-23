"""Reliable, atomic downloads for TLC source files."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def make_session(retries: int = 3) -> requests.Session:
    session = requests.Session()
    retry = Retry(total=retries, connect=retries, read=retries, status=retries,
                  backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
                  allowed_methods=frozenset({"GET"}), raise_on_status=False)
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "nyc-mobility-data-platform/1.0"})
    return session


def download_file(url: str, destination: Path, session: requests.Session,
                  timeout: int = 300) -> int:
    """Stream a file to a temporary sibling and replace destination only on success."""
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with session.get(url, stream=True, timeout=timeout) as response:
            response.raise_for_status()
            with tempfile.NamedTemporaryFile(dir=destination.parent, suffix=".part", delete=False) as out:
                temporary = Path(out.name)
                size = 0
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        out.write(chunk)
                        size += len(chunk)
            if size == 0:
                raise ValueError(f"Downloaded an empty file: {url}")
            expected = response.headers.get("Content-Length")
            # requests transparently decompresses responses; compare only unencoded bodies.
            if expected and not response.headers.get("Content-Encoding") and size != int(expected):
                raise ValueError(f"Incomplete download: expected {expected} bytes, received {size}")
            os.replace(temporary, destination)
            temporary = None
            return size
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
