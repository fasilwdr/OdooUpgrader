import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
import zipfile
from collections import deque
from datetime import datetime, timezone
from typing import IO, Any, Deque, Dict, List, Optional

from rich.console import Console
from rich.markup import escape

from . import docker
from .addons import prepare_addons
from .errors import UpgradeError
from .source import (
    CHUNK_SIZE,
    DatabaseSource,
    check_accessible,
    download,
    is_url,
    open_source,
    redact_url,
)
from .versions import (
    EXPERIMENTAL_VERSIONS,
    MIN_NEUTRALIZE_MAJOR,
    MIN_SOURCE_MAJOR,
    TARGET_VERSIONS,
    parse_major,
    resolve_postgres_version,
)

console = Console()
logger = logging.getLogger("odooupgrader")

DATABASE = "database"
OPENUPGRADE_URL = "https://github.com/OCA/OpenUpgrade/archive/refs/heads/{version}.tar.gz"
OPENUPGRADELIB_URL = "https://github.com/OCA/openupgradelib/archive/refs/heads/master.tar.gz"
SCRIPTS_DIR = "/opt/openupgrade/openupgrade_scripts/scripts"
# Restore errors that mean missing tables or rows, as opposed to e.g. an unknown role.
DATA_LOSS = re.compile(r"^Command was: CREATE TABLE|COPY failed for table|^CONTEXT:\s+COPY ")
LOG_LEVEL = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ \d+ (WARNING|ERROR|CRITICAL) ")

# The database is a throwaway copy, so crash safety is traded for speed.
POSTGRES_SETTINGS = [
    "fsync=off",
    "synchronous_commit=off",
    "full_page_writes=off",
    "shared_buffers=256MB",
    "maintenance_work_mem=256MB",
    "max_wal_size=4GB",
]


class OdooUpgrader:
    VALID_VERSIONS = TARGET_VERSIONS

    def __init__(
        self,
        source: str,
        target_version: str,
        extra_addons: Optional[str] = None,
        verbose: bool = False,
        postgres_version: Optional[str] = None,
        output_dir: str = "output",
        checkpoints: bool = False,
        neutralize: bool = False,
    ):
        self.source = source
        self.target_version = target_version
        self.extra_addons = extra_addons
        self.verbose = verbose
        self.postgres_version = postgres_version
        self.output_dir = os.path.abspath(output_dir)
        self.checkpoints = checkpoints
        self.neutralize = neutralize

        # Unique names, so that several upgrades can run side by side.
        run_id = uuid.uuid4().hex[:8]
        self.network = f"odooupgrader-{run_id}"
        self.db_container = f"odooupgrader-{run_id}-db"
        self.odoo_container = f"odooupgrader-{run_id}-odoo"
        self.db_volume = f"odooupgrader-{run_id}-data"

        self.custom_modules: List[str] = []
        self.work_dir = ""
        self.last_image = ""
        self.report: Dict[str, Any] = {}

    # Output helpers

    def _say(self, message: str, style: str = "blue", level: int = logging.INFO) -> None:
        console.print(f"[{style}]{escape(message)}[/{style}]")
        logger.log(level, message)

    def _warn(self, message: str) -> None:
        self._say(f"Warning: {message}", "yellow", logging.WARNING)

    def _work_path(self, *parts: str) -> str:
        return os.path.join(self.work_dir, *parts)

    @property
    def log_path(self) -> str:
        return os.path.join(self.output_dir, "odoo.log")

    # Preparation

    def validate(self) -> None:
        """Every check that can fail before doing any real work."""
        if self.target_version not in self.VALID_VERSIONS:
            raise UpgradeError(
                f"Invalid target version {self.target_version}. "
                f"Supported: {', '.join(self.VALID_VERSIONS)}"
            )
        if self.neutralize and parse_major(self.target_version) < MIN_NEUTRALIZE_MAJOR:
            raise UpgradeError(f"--neutralize requires a target of {MIN_NEUTRALIZE_MAJOR}.0+.")
        # Reject an impossible --postgres-version now rather than after the download.
        resolve_postgres_version(self.postgres_version, self.target_version)
        docker.check_available()
        self._say("Validating source accessibility...")
        check_accessible(self.source, "Source")
        if self.extra_addons:
            check_accessible(self.extra_addons, "Extra addons")
        if self.target_version in EXPERIMENTAL_VERSIONS:
            self._warn(
                f"support for {self.target_version} is experimental: OpenUpgrade's migration "
                "scripts for it are incomplete. Do not use the result in production."
            )

    def prepare_environment(self) -> None:
        """Create the output folder and a private work folder inside it."""
        os.makedirs(self.output_dir, exist_ok=True)
        self.work_dir = tempfile.mkdtemp(prefix=".work-", dir=self.output_dir)
        for name in ("source", "filestore", "addons", "build"):
            os.mkdir(self._work_path(name))
        open(self.log_path, "w").close()

    def prepare_source(self) -> DatabaseSource:
        path = self.source
        if is_url(path):
            path = self._work_path("download")
            download(self.source, path, "Downloading source database", console)
        self._say("Reading source database...")
        source = open_source(path, self._work_path("source"))
        if is_url(self.source) and source.dump_path != path:
            os.remove(path)
        if source.filestore:
            os.rmdir(self._work_path("filestore"))
            shutil.move(source.filestore, self._work_path("filestore"))
        else:
            self._warn("the source has no filestore, attachments will be missing.")
        return source

    # Database

    def start_database(self, source: DatabaseSource) -> None:
        postgres = resolve_postgres_version(
            self.postgres_version, self.target_version, source.postgres_major
        )
        self.report["postgres_version"] = postgres
        self._say(f"Starting PostgreSQL {postgres}...")
        # A dump may need a newer minor release than the image cached locally, if any.
        docker.run("pull", "--quiet", f"postgres:{postgres}", check=False)
        docker.run("network", "create", self.network)
        settings = [arg for setting in POSTGRES_SETTINGS for arg in ("-c", setting)]
        docker.run(
            "run", "--detach", "--name", self.db_container, "--network", self.network,
            "--shm-size", "256m",
            "--env", f"POSTGRES_DB={DATABASE}",
            "--env", "POSTGRES_USER=odoo",
            "--env", "POSTGRES_PASSWORD=odoo",
            # PostgreSQL 18 images moved the data directory; this layout suits them all.
            "--env", "PGDATA=/var/lib/postgresql/pgdata",
            "--mount", f"type=volume,source={self.db_volume},target=/var/lib/postgresql",
            *docker.bind(os.path.realpath(source.dump_path), "/restore/dump", readonly=True),
            f"postgres:{postgres}", *settings,
        )  # fmt: skip
        self.wait_for_db()

    def wait_for_db(self, timeout: int = 120) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            # Over TCP on purpose: while initialising, the image runs a temporary server
            # that only listens on the Unix socket and is about to be shut down.
            ready = docker.run(
                "exec", self.db_container,
                "pg_isready", "-h", "127.0.0.1", "-U", "odoo", "-d", DATABASE,
                check=False,
            )  # fmt: skip
            if ready.returncode == 0:
                return
            if docker.is_running(self.db_container) is False:
                break
            time.sleep(1)
        logs = docker.run("logs", "--tail", "20", self.db_container, check=False)
        raise UpgradeError(f"PostgreSQL failed to start:\n{logs.stdout}{logs.stderr}".strip())

    def _query(self, sql: str) -> str:
        return docker.run(
            "exec", self.db_container, "psql", "-U", "odoo", "-d", DATABASE, "-tAc", sql
        ).stdout.strip()

    def restore_database(self, source: DatabaseSource) -> None:
        self._say("Restoring database...")
        if source.is_archive:
            jobs = str(min(4, os.cpu_count() or 1))
            cmd = ["pg_restore", "--no-owner", "--no-privileges", "--jobs", jobs]
            target = ["/restore/dump"]
        else:
            cmd = ["psql", "--quiet", "--no-psqlrc", "--output", "/dev/null"]
            target = ["--file", "/restore/dump"]

        errors: Deque[str] = deque(maxlen=10)
        data_loss: List[str] = []

        def on_line(line: str) -> None:
            logger.debug(line)
            if "ERROR:" in line or "error:" in line:
                errors.append(line)
            if DATA_LOSS.search(line) and not data_loss:
                data_loss.extend([*errors][-1:] + [line])

        # Dumps often refer to roles or settings unknown to this server. That is harmless,
        # so other errors are only reported.
        code = docker.stream(
            "exec", self.db_container, *cmd, "-U", "odoo", "-d", DATABASE, *target,
            on_line=on_line,
        )  # fmt: skip
        if data_loss:
            raise UpgradeError(
                "The database could not be restored completely:\n"
                + "\n".join(data_loss)
                + "\nIf the dump comes from a newer PostgreSQL, set --postgres-version."
            )
        details = "\n".join(errors)
        if self._query("SELECT to_regclass('public.ir_module_module')") == "":
            raise UpgradeError(f"The source is not a restorable Odoo database.\n{details}".strip())
        if code != 0 or errors:
            self._warn(f"the restore reported errors, last ones:\n{details}")

    def get_current_version(self) -> str:
        version = self._query("SELECT latest_version FROM ir_module_module WHERE name = 'base'")
        if not version:
            raise UpgradeError("Could not determine the database version.")
        return version

    # Upgrade

    def _dockerfile(self, version: str, with_addons: bool) -> str:
        # ADD revalidates the download on every build, whereas a cached `RUN git clone` would
        # keep serving an old OpenUpgrade. It also avoids apt, whose repositories are gone for
        # the Debian releases behind the oldest images.
        # Not in /mnt/extra-addons: the image declares it as a volume, and the classic builder
        # discards what is written to a volume.
        lines = [
            f"FROM odoo:{version}",
            "USER root",
            "ENV PIP_BREAK_SYSTEM_PACKAGES=1",
            f"ADD {OPENUPGRADE_URL.format(version=version)} /tmp/openupgrade.tar.gz",
            "RUN mkdir -p /opt/openupgrade"
            " && tar -xzf /tmp/openupgrade.tar.gz -C /opt/openupgrade --strip-components=1"
            " && rm /tmp/openupgrade.tar.gz"
            " && pip3 install --no-cache-dir -r /opt/openupgrade/requirements.txt",
            # The scripts are written against the development version of openupgradelib and may
            # call functions that are not on PyPI yet. It is pure Python, so it only has to be
            # found before the release installed above, which provides the dependencies.
            f"ADD {OPENUPGRADELIB_URL} /tmp/openupgradelib.tar.gz",
            "RUN mkdir -p /opt/openupgradelib"
            " && tar -xzf /tmp/openupgradelib.tar.gz -C /opt/openupgradelib --strip-components=1"
            " && rm /tmp/openupgradelib.tar.gz",
            "ENV PYTHONPATH=/opt/openupgradelib",
        ]
        requirements = self._work_path("addons", "requirements.txt")
        if with_addons and os.path.isfile(requirements):
            shutil.copy(requirements, self._work_path("build", "requirements.txt"))
            with open(requirements, encoding="utf-8", errors="replace") as f:
                if "git+" in f.read():
                    lines.append("RUN apt-get update && apt-get install -y git")
            lines.append("COPY requirements.txt /tmp/requirements.txt")
            lines.append("RUN pip3 install --no-cache-dir -r /tmp/requirements.txt")
        lines.append("USER odoo")
        return "\n".join(lines) + "\n"

    def build_image(self, version: str, with_addons: bool) -> str:
        build_dir = self._work_path("build")
        with open(os.path.join(build_dir, "Dockerfile"), "w", newline="\n") as f:
            f.write(self._dockerfile(version, with_addons))
        image_id_file = self._work_path("image-id")
        tail: Deque[str] = deque(maxlen=30)

        def on_line(line: str) -> None:
            tail.append(line)
            self._container_line(line)

        code = docker.stream(
            "build", "--tag", f"odooupgrader:{version}", "--iidfile", image_id_file, build_dir,
            on_line=on_line,
        )  # fmt: skip
        if code != 0:
            raise UpgradeError(f"Building the Odoo {version} image failed:\n" + "\n".join(tail))
        with open(image_id_file) as f:
            return f.read().strip()

    def count_migration_scripts(self, version: str, image: str) -> int:
        """Number of migration scripts in an image, making sure the essential ones exist."""
        scripts = docker.run(
            "run", "--rm", "--entrypoint", "find", image,
            SCRIPTS_DIR, "-name", "*-migration.py",
        ).stdout.split()  # fmt: skip
        # Every database has `base`, and without its scripts Odoo cannot even load it.
        if not any(script.startswith(f"{SCRIPTS_DIR}/base/") for script in scripts):
            raise UpgradeError(
                f"OpenUpgrade cannot upgrade databases to {version} yet: the migration of the "
                "'base' module has not been published. Nothing was upgraded to this version. "
                "Try again later, the current state of OpenUpgrade is checked on every run."
            )
        return len(scripts)

    def check_target_ready(self) -> None:
        """Find out before the first step, not after hours, that the last one cannot work."""
        self._say(f"Checking whether OpenUpgrade is ready for {self.target_version}...")
        self.last_image = self.build_image(self.target_version, with_addons=False)
        self.count_migration_scripts(self.target_version, self.last_image)

    def _container_line(self, line: str) -> None:
        logger.debug(line)
        if self.verbose:
            console.print(line, style="dim", markup=False, highlight=False)

    def _open_filestore(self, image: str) -> None:
        """Let both the container user and the host user manage the filestore."""
        docker.run(
            "run", "--rm", "--user", "root", "--entrypoint", "chmod",
            *docker.bind(self._work_path("filestore"), "/filestore"),
            image, "-R", "a+rwX", "/filestore",
        )  # fmt: skip

    def _run_odoo(self, image: str, args: List[str], mounts: List[str]) -> Dict[str, int]:
        """Run Odoo to completion, writing its log to odoo.log. Returns counts per level."""
        counts = {"WARNING": 0, "ERROR": 0, "CRITICAL": 0}
        tail: Deque[str] = deque(maxlen=30)

        with open(self.log_path, "a", encoding="utf-8") as log:

            def on_line(line: str) -> None:
                log.write(line + "\n")
                tail.append(line)
                match = LOG_LEVEL.match(line)
                if match:
                    counts[match.group(1)] += 1
                self._container_line(line)

            code = docker.stream(
                "run", "--rm", "--name", self.odoo_container, "--network", self.network,
                "--env", f"HOST={self.db_container}",
                "--env", "POSTGRES_USER=odoo",
                "--env", "POSTGRES_PASSWORD=odoo",
                *docker.bind(
                    self._work_path("filestore"), f"/var/lib/odoo/filestore/{DATABASE}"
                ),
                *mounts, image, "odoo", *args,
                on_line=on_line,
            )  # fmt: skip
        if code != 0:
            if not self.verbose:
                console.print("\n".join(tail), style="dim", markup=False, highlight=False)
            raise UpgradeError(f"Odoo exited with code {code}. Full log: {self.log_path}")
        return counts

    def run_upgrade_step(self, version: str) -> None:
        started = time.monotonic()
        is_final = version == self.target_version
        with_addons = is_final and bool(self.custom_modules)
        step: Dict[str, Any] = {"to": version, "status": "failed"}
        self.report["steps"].append(step)

        with console.status(f"[bold magenta]Upgrading to {version}: building image..."):
            image = self.last_image = self.build_image(version, with_addons)
        step["migration_scripts"] = self.count_migration_scripts(version, image)

        addons_path = "/opt/openupgrade"
        load = ["base", "web", "openupgrade_framework"]
        mounts: List[str] = []
        if with_addons:
            addons_path += ",/mnt/custom-addons"
            load += self.custom_modules
            mounts = docker.bind(self._work_path("addons"), "/mnt/custom-addons", readonly=True)
        args = [
            "--database", DATABASE,
            f"--addons-path={addons_path}",
            f"--load={','.join(load)}",
            "--update=all",
            "--stop-after-init",
            "--log-level=info",
            f"--upgrade-path={SCRIPTS_DIR}",
        ]  # fmt: skip

        with console.status(f"[bold magenta]Upgrading to {version}: running OpenUpgrade..."):
            self._open_filestore(image)
            counts = self._run_odoo(image, args, mounts)
            self._open_filestore(image)

        reached = self.get_current_version()
        if parse_major(reached) != parse_major(version):
            raise UpgradeError(
                f"Odoo finished without error but the database is still at {reached}. "
                f"Full log: {self.log_path}"
            )
        pending = self._query(
            "SELECT name FROM ir_module_module "
            "WHERE state IN ('to upgrade', 'to install', 'to remove') ORDER BY name"
        ).split()
        step.update(
            status="success",
            seconds=round(time.monotonic() - started),
            log_errors=counts["ERROR"] + counts["CRITICAL"],
            log_warnings=counts["WARNING"],
            modules_not_upgraded=pending,
        )
        self._say(
            f"Upgrade to {version} done in {step['seconds']}s "
            f"({step['log_errors']} errors, {step['log_warnings']} warnings logged).",
            "green",
        )
        if pending:
            self._warn(f"modules not upgraded (code missing?): {', '.join(pending)}")

    def neutralize_database(self) -> None:
        self._say("Neutralizing database...")
        self._run_odoo(self.last_image, ["neutralize", "--database", DATABASE], [])

    # Result

    def write_package(self, name: str) -> str:
        """Write the current database and filestore as an Odoo backup."""
        path = os.path.join(self.output_dir, name)
        partial = self._work_path(name)
        self._say(f"Creating {name}...")
        with zipfile.ZipFile(
            partial, "w", zipfile.ZIP_DEFLATED, strict_timestamps=False
        ) as archive:

            def copy(dump: IO[bytes]) -> None:
                # Streamed: an uncompressed dump on disk can be several times the package.
                with archive.open("dump.sql", "w", force_zip64=True) as entry:
                    shutil.copyfileobj(dump, entry, CHUNK_SIZE)

            docker.pipe(
                "exec", self.db_container, "pg_dump", "--no-owner", "-U", "odoo", DATABASE,
                copy=copy,
            )  # fmt: skip
            filestore = self._work_path("filestore")
            for parent, _, files in os.walk(filestore):
                for file in files:
                    file_path = os.path.join(parent, file)
                    relative = os.path.relpath(file_path, filestore)
                    archive.write(file_path, os.path.join("filestore", relative))
        os.replace(partial, path)
        return path

    def write_report(self) -> None:
        with open(os.path.join(self.output_dir, "report.json"), "w", encoding="utf-8") as f:
            json.dump(self.report, f, indent=2)

    def cleanup(self) -> None:
        logger.info("Cleaning up...")
        try:
            for container in (self.odoo_container, self.db_container):
                docker.run("rm", "--force", "--volumes", container, check=False)
            docker.run("volume", "rm", "--force", self.db_volume, check=False)
            docker.run("network", "rm", self.network, check=False)
            if self.last_image and sys.platform != "win32":
                # A step that failed half-way leaves files owned by the container user.
                self._open_filestore(self.last_image)
        except (OSError, UpgradeError) as e:
            self._warn(f"Docker cleanup was incomplete: {e}")
        shutil.rmtree(self.work_dir, ignore_errors=True)
        if os.path.exists(self.work_dir):
            self._warn(f"could not remove {self.work_dir}")

    def run(self) -> str:
        """Run the whole upgrade and return the path of the resulting package.

        Raises UpgradeError when the upgrade cannot be completed.
        """
        self.validate()
        started = time.monotonic()
        self.report = {
            "status": "failed",
            "source": redact_url(self.source),
            "target_version": self.target_version,
            "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "steps": [],
        }
        try:
            self.prepare_environment()
            if self.target_version in EXPERIMENTAL_VERSIONS:
                self.check_target_ready()
            if self.extra_addons:
                self._say("Processing custom addons...")
                self.custom_modules = prepare_addons(
                    self.extra_addons, self._work_path("addons"), self.work_dir, console
                )
            source = self.prepare_source()
            self.start_database(source)
            self.restore_database(source)
            self._upgrade_to_target()
            if self.neutralize:
                self.neutralize_database()
            package = self.write_package("upgraded.zip")
            self.report.update(status="success", package=package)
        except UpgradeError as e:
            self.report["error"] = str(e)
            raise
        finally:
            self.report["seconds"] = round(time.monotonic() - started)
            if self.work_dir:
                self.write_report()
                self.cleanup()
        self._say(f"Upgrade complete! Package available at: {package}", "bold green")
        return package

    def _upgrade_to_target(self) -> None:
        current = self.get_current_version()
        self.report["source_version"] = current
        self._say(f"Current database version: {current}", "bold blue")
        major, target = parse_major(current), parse_major(self.target_version)
        if major < MIN_SOURCE_MAJOR:
            raise UpgradeError(
                f"The database is at {major}.0; the oldest supported source is "
                f"{MIN_SOURCE_MAJOR}.0. Older OpenUpgrade releases are full Odoo forks that "
                "have to be run manually."
            )
        if major >= target:
            raise UpgradeError(
                f"The database is already at {major}.0, nothing to upgrade to {target}.0."
            )
        for step in range(major + 1, target + 1):
            self.run_upgrade_step(f"{step}.0")
            if self.checkpoints and step != target:
                self.write_package(f"checkpoint-{step}.0.zip")
