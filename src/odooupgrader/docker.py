"""Thin wrapper around the docker command line."""

import csv
import io
import logging
import subprocess
from typing import IO, Any, Callable, List, Optional

from .errors import UpgradeError

logger = logging.getLogger("odooupgrader")

# Container output is UTF-8 whatever the host locale is (cp1252 on most Windows machines).
TEXT: Any = {"text": True, "encoding": "utf-8", "errors": "replace"}


def run(*args: str, check: bool = True) -> "subprocess.CompletedProcess[str]":
    """Run a short docker command and capture its output."""
    cmd = ["docker", *args]
    logger.debug("Executing: %s", " ".join(cmd))
    result = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, **TEXT)
    if check and result.returncode != 0:
        raise UpgradeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def stream(*args: str, on_line: Callable[[str], None]) -> int:
    """Run a long docker command, passing on each output line, and return its exit code."""
    cmd = ["docker", *args]
    logger.debug("Executing: %s", " ".join(cmd))
    # One pipe for both streams: with two, a full stderr pipe blocks the child for good.
    with subprocess.Popen(
        cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **TEXT
    ) as process:
        assert process.stdout is not None
        for line in process.stdout:
            on_line(line.rstrip())
    return process.returncode


def pipe(*args: str, copy: Callable[[IO[bytes]], None]) -> None:
    """Run a docker command and hand its raw stdout to `copy`."""
    cmd = ["docker", *args]
    logger.debug("Executing: %s", " ".join(cmd))
    with subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as process:
        assert process.stdout is not None
        copy(process.stdout)
    if process.returncode != 0:
        raise UpgradeError(f"docker {args[0]} failed with exit code {process.returncode}.")


def check_available() -> None:
    try:
        result = run("version", "--format", "{{.Server.Version}}", check=False)
    except FileNotFoundError:
        raise UpgradeError("Docker was not found. Install it and make sure it is on your PATH.")
    if result.returncode != 0:
        raise UpgradeError(f"Docker is installed but not usable: {result.stderr.strip()}")


def bind(source: str, target: str, readonly: bool = False) -> List[str]:
    fields = ["type=bind", f"source={source}", f"target={target}"]
    if readonly:
        fields.append("readonly")
    # --mount takes one CSV record, so a path holding a comma has to be quoted.
    spec = io.StringIO()
    csv.writer(spec, lineterminator="").writerow(fields)
    return ["--mount", spec.getvalue()]


def is_running(container: str) -> Optional[bool]:
    result = run("inspect", "--format", "{{.State.Running}}", container, check=False)
    return None if result.returncode != 0 else result.stdout.strip() == "true"
