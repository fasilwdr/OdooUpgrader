import logging
import subprocess
import sys

import pytest
from click.testing import CliRunner

from odooupgrader import UpgradeError, __version__, cli, docker


@pytest.fixture(autouse=True)
def reset_logger():
    logger = logging.getLogger("odooupgrader")
    handlers = list(logger.handlers)
    yield
    for handler in set(logger.handlers) - set(handlers):
        logger.removeHandler(handler)
        handler.close()
    logger.propagate = True


@pytest.mark.parametrize(
    "error, code", [(None, 0), (UpgradeError("boom [/x]"), 1), (KeyboardInterrupt(), 130)]
)
def test_exit_codes(monkeypatch, tmp_path, error, code):
    def run(self):
        if error:
            raise error

    monkeypatch.setattr(cli.OdooUpgrader, "run", run)
    log = tmp_path / "x.log"
    args = ["--source", "x", "--version", "20.0", "--log-file", str(log)]
    result = CliRunner().invoke(cli.main, args)
    assert result.exit_code == code
    if code == 1:
        assert "boom [/x]" in log.read_text()


def test_module_entry_point():
    result = subprocess.run(
        [sys.executable, "-m", "odooupgrader", "-V"], capture_output=True, text=True, check=True
    )
    assert __version__ in result.stdout


def test_missing_docker_is_reported(monkeypatch, backup):
    def not_found(*args, **kwargs):
        raise FileNotFoundError

    # Not by emptying PATH: Windows also searches System32, where docker.exe may be.
    monkeypatch.setattr(docker.subprocess, "run", not_found)
    result = CliRunner().invoke(cli.main, ["--source", str(backup), "--version", "18.0"])
    assert result.exit_code == 1
    assert "Docker was not found" in result.output
