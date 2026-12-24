import subprocess
import zipfile

import pytest

from odooupgrader import core, docker

SQL_DUMP = (
    b"--\n-- PostgreSQL database dump\n--\n\n-- Dumped by pg_dump version 14.2\n\nSELECT 1;\n"
)


@pytest.fixture
def backup(tmp_path):
    """An Odoo .zip backup with one attachment."""
    path = tmp_path / "backup.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("dump.sql", SQL_DUMP)
        archive.writestr("filestore/ab/abcdef", b"attachment")
    return path


class FakeDocker:
    """Stands in for the docker CLI, simulating a database that Odoo upgrades."""

    def __init__(self, version):
        self.version = version
        self.calls = []
        self.scripts = f"{core.SCRIPTS_DIR}/base/1/post-migration.py\n"
        self.is_odoo_database = True
        self.restore_log = []
        self.odoo_exit_code = 0
        self.odoo_advances = True
        self.odoo_log = ["2026-01-01 00:00:00,000 1 ERROR database odoo.test: [/oops]"]

    def run(self, *args, check=True):
        self.calls.append(args)
        out = ""
        if "psql" in args:
            sql = args[-1]
            if "to_regclass" in sql:
                out = "ir_module_module" if self.is_odoo_database else ""
            elif "latest_version" in sql:
                out = self.version
        elif "find" in args:
            out = self.scripts
        return subprocess.CompletedProcess(args, 0, out, "")

    def stream(self, *args, on_line):
        self.calls.append(args)
        if args[0] == "build":
            with open(args[args.index("--iidfile") + 1], "w") as f:
                f.write("sha256:" + args[args.index("--tag") + 1])
        elif "--update=all" in args:
            for line in self.odoo_log:
                on_line(line)
            if self.odoo_exit_code == 0 and self.odoo_advances:
                self.version = f"{int(self.version.split('.')[0]) + 1}.0.1.3"
            return self.odoo_exit_code
        elif "/restore/dump" in args:
            for line in self.restore_log:
                on_line(line)
            return 1 if self.restore_log else 0
        return 0

    def pipe(self, *args, copy):
        import io

        self.calls.append(args)
        copy(io.BytesIO(f"-- dump at {self.version}".encode()))

    def find(self, *words):
        return [call for call in self.calls if all(word in call for word in words)]


@pytest.fixture
def fake_docker(monkeypatch):
    fake = FakeDocker("17.0.1.3")
    for name in ("run", "stream", "pipe"):
        monkeypatch.setattr(docker, name, getattr(fake, name))
    monkeypatch.setattr(core.time, "sleep", lambda _: None)
    return fake
