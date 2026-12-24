import zipfile

import pytest
from rich.console import Console

from odooupgrader.addons import prepare_addons
from odooupgrader.errors import UpgradeError


@pytest.fixture
def prepare(tmp_path):
    addons, work = tmp_path / "addons", tmp_path / "work"
    addons.mkdir()
    work.mkdir()

    def _prepare(location):
        return prepare_addons(str(location), str(addons), str(work), Console()), addons

    return _prepare


def make_zip(path, *names):
    with zipfile.ZipFile(path, "w") as archive:
        for name in names:
            archive.writestr(name, "")
    return path


def test_directory_of_modules(tmp_path, prepare):
    for name in ("mod_b", "mod_a", "not_a_module"):
        (tmp_path / "src" / name).mkdir(parents=True)
    (tmp_path / "src/mod_a/__manifest__.py").touch()
    (tmp_path / "src/mod_b/__openerp__.py").touch()
    (tmp_path / "src/requirements.txt").write_text("xlrd")
    modules, addons = prepare(tmp_path / "src")
    assert modules == ["mod_a", "mod_b"]
    assert (addons / "requirements.txt").read_text() == "xlrd"


def test_zip_with_wrapper_folder(tmp_path, prepare):
    path = make_zip(
        tmp_path / "x.zip", "repo-main/mod_a/__manifest__.py", "repo-main/requirements.txt"
    )
    modules, addons = prepare(path)
    assert modules == ["mod_a"]
    assert (addons / "requirements.txt").exists()


def test_zip_with_one_module_folder_is_not_unwrapped(tmp_path, prepare):
    modules, _ = prepare(make_zip(tmp_path / "x.zip", "mod_a/__manifest__.py", "mod_a/m/a.py"))
    assert modules == ["mod_a"]


def test_module_directory_keeps_its_name(tmp_path, prepare):
    (tmp_path / "my_module").mkdir()
    (tmp_path / "my_module/__manifest__.py").touch()
    modules, _ = prepare(tmp_path / "my_module")
    assert modules == ["my_module"]


def test_flat_zip_is_named_after_the_file(tmp_path, prepare):
    path = make_zip(tmp_path / "my_module.zip", "__manifest__.py", "requirements.txt")
    modules, addons = prepare(path)
    assert modules == ["my_module"]
    assert (addons / "requirements.txt").exists()


def test_no_module(tmp_path, prepare):
    with pytest.raises(UpgradeError, match="No Odoo module"):
        prepare(make_zip(tmp_path / "x.zip", "readme.txt"))
