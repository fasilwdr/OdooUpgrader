import json
import zipfile

import pytest

from odooupgrader import OdooUpgrader, UpgradeError, core, docker


@pytest.fixture
def upgrade(backup, tmp_path, fake_docker):
    def _upgrade(target="19.0", **kwargs):
        return OdooUpgrader(str(backup), target, output_dir=str(tmp_path / "out"), **kwargs).run()

    return _upgrade


def report(tmp_path):
    return json.loads((tmp_path / "out/report.json").read_text())


def leftovers(tmp_path):
    return [p.name for p in (tmp_path / "out").glob(".work-*")]


def test_upgrades_one_version_at_a_time(upgrade, fake_docker, tmp_path):
    package = upgrade()
    with zipfile.ZipFile(package) as archive:
        assert archive.read("dump.sql") == b"-- dump at 19.0.1.3"
        assert archive.read("filestore/ab/abcdef") == b"attachment"
    data = report(tmp_path)
    assert data["status"] == "success"
    assert data["source_version"] == "17.0.1.3"
    assert [(s["to"], s["log_errors"]) for s in data["steps"]] == [("18.0", 1), ("19.0", 1)]
    assert leftovers(tmp_path) == []
    assert fake_docker.find("rm", "--force", "--volumes")


def test_files_already_in_the_output_dir_survive(upgrade, tmp_path):
    keep = tmp_path / "out/source/mine.txt"
    keep.parent.mkdir(parents=True)
    keep.write_text("precious")
    upgrade()
    assert keep.read_text() == "precious"


def test_odoo_20_uses_postgres_16_and_is_experimental(upgrade, fake_docker, capsys):
    fake_docker.version = "19.0.1.3"
    upgrade("20.0")
    assert fake_docker.find("--detach", "postgres:16")
    assert "experimental" in capsys.readouterr().out


@pytest.mark.parametrize("scripts", ["", f"{core.SCRIPTS_DIR}/sale/20.0.1.2/pre-migration.py"])
def test_target_without_base_scripts_stops_before_any_upgrade(upgrade, fake_docker, scripts):
    fake_docker.scripts = scripts
    with pytest.raises(UpgradeError, match="cannot upgrade databases to 20.0 yet"):
        upgrade("20.0")
    assert not fake_docker.find("--detach")
    assert not fake_docker.find("--update=all")


def test_custom_addons_only_reach_the_final_step(upgrade, fake_docker, tmp_path):
    (tmp_path / "src/mod_a").mkdir(parents=True)
    (tmp_path / "src/mod_a/__manifest__.py").touch()
    upgrade(extra_addons=str(tmp_path / "src"))
    first, last = fake_docker.find("--update=all")
    assert "--load=base,web,openupgrade_framework" in first
    assert "--load=base,web,openupgrade_framework,mod_a" in last
    assert "--addons-path=/opt/openupgrade,/mnt/custom-addons" in last


def test_checkpoints(upgrade, tmp_path):
    upgrade(checkpoints=True)
    names = sorted(p.name for p in (tmp_path / "out").glob("*.zip"))
    assert names == ["checkpoint-18.0.zip", "upgraded.zip"]


def test_neutralize(upgrade, fake_docker):
    upgrade(neutralize=True)
    assert len(fake_docker.find("neutralize")) == 1
    with pytest.raises(UpgradeError, match="neutralize"):
        upgrade("15.0", neutralize=True)


def test_odoo_failure(upgrade, fake_docker, tmp_path):
    fake_docker.odoo_exit_code = 255
    with pytest.raises(UpgradeError, match="exited with code 255"):
        upgrade()
    data = report(tmp_path)
    assert data["status"] == "failed"
    assert "255" in data["error"]
    assert not (tmp_path / "out/upgraded.zip").exists()
    assert leftovers(tmp_path) == []


def test_version_that_does_not_advance_is_not_retried_forever(upgrade, fake_docker):
    fake_docker.odoo_advances = False
    with pytest.raises(UpgradeError, match="still at 17.0"):
        upgrade()
    assert len(fake_docker.find("--update=all")) == 1


@pytest.mark.parametrize(
    "version, message",
    [
        ("12.0.1.3", "oldest supported source"),
        ("19.0.1.3", "nothing to upgrade"),
        ("saas~17.2.1.3", "SaaS"),
        ("", "Could not determine"),
    ],
)
def test_unsupported_source_version(upgrade, fake_docker, version, message):
    fake_docker.version = version
    with pytest.raises(UpgradeError, match=message):
        upgrade()


def test_not_an_odoo_database(upgrade, fake_docker):
    fake_docker.is_odoo_database = False
    with pytest.raises(UpgradeError, match="not a restorable Odoo database"):
        upgrade()


def test_requirements_are_installed_with_git_only_when_needed(tmp_path):
    upgrader = OdooUpgrader("x", "19.0")
    upgrader.work_dir = str(tmp_path)
    (tmp_path / "addons").mkdir()
    (tmp_path / "build").mkdir()
    assert "requirements.txt /tmp" not in upgrader._dockerfile("19.0", True)
    requirements = tmp_path / "addons/requirements.txt"
    requirements.write_text("xlrd")
    assert "COPY requirements.txt" in upgrader._dockerfile("19.0", True)
    assert "install -y git" not in upgrader._dockerfile("19.0", True)
    requirements.write_text("git+https://example.com/x.git")
    assert "install -y git" in upgrader._dockerfile("19.0", True)
    assert "COPY requirements.txt" not in upgrader._dockerfile("18.0", False)


def test_bind_quotes_commas():
    assert docker.bind("/a,b", "/t", readonly=True) == [
        "--mount",
        'type=bind,"source=/a,b",target=/t,readonly',
    ]


@pytest.mark.parametrize(
    "log",
    [
        ["pg_restore: error: could not execute query: ERROR: x", "Command was: CREATE TABLE a ("],
        ['pg_restore: error: COPY failed for table "a": ERROR: x'],
        ["psql:/restore/dump:9: ERROR: x", "CONTEXT:  COPY a, line 1"],
    ],
)
def test_incomplete_restore_is_fatal(upgrade, fake_docker, log):
    fake_docker.restore_log = log
    with pytest.raises(UpgradeError, match="could not be restored completely"):
        upgrade()
    assert not fake_docker.find("--update=all")


def test_harmless_restore_errors_are_reported(upgrade, fake_docker, capsys):
    fake_docker.restore_log = ['psql:/restore/dump:9: ERROR:  role "x" does not exist']
    upgrade()
    assert 'role "x" does not exist' in capsys.readouterr().out


def test_development_openupgradelib_takes_precedence(tmp_path):
    upgrader = OdooUpgrader("x", "18.0")
    upgrader.work_dir = str(tmp_path)
    dockerfile = upgrader._dockerfile("18.0", False)
    assert core.OPENUPGRADELIB_URL in dockerfile
    assert "ENV PYTHONPATH=/opt/openupgradelib\n" in dockerfile
