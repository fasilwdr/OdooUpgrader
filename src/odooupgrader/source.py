"""Fetching and identifying the source database."""

import gzip
import logging
import os
import re
import shutil
import zipfile
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlsplit, urlunsplit

import requests
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

from .errors import UpgradeError

logger = logging.getLogger("odooupgrader")

CHUNK_SIZE = 1024 * 1024


@dataclass
class DatabaseSource:
    """A dump that is ready to be restored."""

    dump_path: str
    is_archive: bool  # True: pg_restore archive, False: plain SQL
    filestore: Optional[str] = None
    postgres_major: Optional[int] = None


def is_url(location: str) -> bool:
    return location.lower().startswith(("http://", "https://"))


def redact_url(location: str) -> str:
    """Drop credentials and query string (signed URLs) so they never reach a log."""
    if not is_url(location):
        return location
    parts = urlsplit(location)
    return urlunsplit((parts.scheme, parts.netloc.rpartition("@")[2], parts.path, "", ""))


def check_accessible(location: str, label: str) -> None:
    """Fail early, before any container is started, if `location` cannot be read."""
    if is_url(location):
        try:
            # Not HEAD: signed URLs and some file servers only accept GET.
            with requests.get(location, stream=True, timeout=30) as response:
                response.raise_for_status()
        except requests.RequestException as e:
            # The exception text can hold the full URL, so only its type is reported.
            status = (
                f"HTTP {e.response.status_code}" if e.response is not None else type(e).__name__
            )
            raise UpgradeError(f"{label} is not accessible: {redact_url(location)} ({status})")
    elif "://" in location:
        raise UpgradeError(f"{label}: only http and https URLs are supported.")
    elif not os.path.exists(location):
        raise UpgradeError(f"{label} not found: {location}")


def download(url: str, dest: str, description: str, console: Console) -> None:
    logger.info("Downloading %s", redact_url(url))
    try:
        with requests.get(url, stream=True, timeout=60) as response:
            response.raise_for_status()
            total = int(response.headers.get("Content-Length", 0)) or None
            with Progress(
                TextColumn("[cyan]{task.description}"),
                BarColumn(),
                DownloadColumn(),
                TransferSpeedColumn(),
                TimeRemainingColumn(),
                console=console,
            ) as progress:
                task = progress.add_task(description, total=total)
                with open(dest, "wb") as f:
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                        f.write(chunk)
                        progress.update(task, advance=len(chunk))
    except requests.RequestException as e:
        raise UpgradeError(f"Download of {redact_url(url)} failed ({type(e).__name__}).")


def extract_zip(path: str, dest: str) -> None:
    try:
        with zipfile.ZipFile(path) as archive:
            archive.extractall(dest)
    except zipfile.BadZipFile:
        raise UpgradeError(f"Not a valid ZIP file: {os.path.basename(path)}")


def _sql_postgres_major(header: bytes) -> Optional[int]:
    """PostgreSQL major from the comment pg_dump writes at the top of a plain dump."""
    match = re.search(rb"^-- Dumped by pg_dump version (\d+)", header, re.MULTILINE)
    return int(match.group(1)) if match else None


def _archive_postgres_major(header: bytes) -> Optional[int]:
    """Oldest PostgreSQL major whose pg_restore reads this custom-format archive."""
    # Bytes 5-6 hold the archive format version; 1.15 came with PG 16, 1.16 with PG 17.
    archive_version = tuple(header[5:7])
    if archive_version >= (1, 16):
        return 17
    if archive_version == (1, 15):
        return 16
    return None


def _inspect_dump(path: str) -> DatabaseSource:
    with open(path, "rb") as f:
        header = f.read(4096)
    if header.startswith(b"PGDMP"):
        return DatabaseSource(path, True, postgres_major=_archive_postgres_major(header))
    if b"\0" in header or not header.strip():
        raise UpgradeError(
            f"Unrecognised database file: {os.path.basename(path)}. Expected an Odoo .zip "
            "backup, a pg_dump custom-format .dump, or a plain .sql file."
        )
    return DatabaseSource(path, False, postgres_major=_sql_postgres_major(header))


def _find_dump(directory: str) -> str:
    names = sorted(n for n in os.listdir(directory) if n.lower().endswith((".sql", ".dump")))
    if not names:
        raise UpgradeError("No dump.sql found inside the ZIP file.")
    return os.path.join(directory, "dump.sql" if "dump.sql" in names else names[0])


def open_source(path: str, work_dir: str) -> DatabaseSource:
    """Identify a local file by its content and unpack it into `work_dir` if needed."""
    if os.path.isdir(path):
        raise UpgradeError(f"The source must be a file, not a directory: {path}")
    with open(path, "rb") as f:
        magic = f.read(4)

    if magic.startswith(b"PK"):
        extract_zip(path, work_dir)
        source = _inspect_dump(_find_dump(work_dir))
        filestore = os.path.join(work_dir, "filestore")
        source.filestore = filestore if os.path.isdir(filestore) else None
        return source

    if magic.startswith(b"\x1f\x8b"):
        unpacked = os.path.join(work_dir, "dump.sql")
        try:
            with gzip.open(path, "rb") as src, open(unpacked, "wb") as dst:
                shutil.copyfileobj(src, dst, CHUNK_SIZE)
        except (OSError, EOFError) as e:
            raise UpgradeError(f"Could not decompress {os.path.basename(path)}: {e}")
        return _inspect_dump(unpacked)

    return _inspect_dump(path)
