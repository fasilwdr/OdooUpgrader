import gzip
import zipfile

import pytest
import requests
from conftest import SQL_DUMP

from odooupgrader.errors import UpgradeError
from odooupgrader.source import check_accessible, open_source, redact_url


@pytest.fixture
def work(tmp_path):
    path = tmp_path / "work"
    path.mkdir()
    return path


def test_zip_backup(backup, work):
    source = open_source(str(backup), str(work))
    assert source.is_archive is False
    assert source.postgres_major == 14
    assert source.filestore == str(work / "filestore")


@pytest.mark.parametrize(
    "archive_version, postgres", [((1, 14), None), ((1, 15), 16), ((1, 16), 17)]
)
def test_custom_format_dump(tmp_path, work, archive_version, postgres):
    path = tmp_path / "db.dump"
    path.write_bytes(b"PGDMP" + bytes(archive_version) + b"\0\4\10")
    source = open_source(str(path), str(work))
    assert source.is_archive is True
    assert source.postgres_major == postgres
    assert source.dump_path == str(path)


def test_content_wins_over_extension(tmp_path, work):
    path = tmp_path / "download"
    path.write_bytes(SQL_DUMP)
    assert open_source(str(path), str(work)).is_archive is False


def test_gzipped_sql(tmp_path, work):
    path = tmp_path / "db.sql.gz"
    path.write_bytes(gzip.compress(SQL_DUMP))
    source = open_source(str(path), str(work))
    assert source.dump_path == str(work / "dump.sql")


@pytest.mark.parametrize("content", [b"", b"\x7fELF\0\0\0", b"PK\3\4broken", b"\x1f\x8bbroken"])
def test_unusable_file(tmp_path, work, content):
    path = tmp_path / "file.zip"
    path.write_bytes(content)
    with pytest.raises(UpgradeError):
        open_source(str(path), str(work))


def test_zip_without_dump(tmp_path, work):
    path = tmp_path / "file.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("readme.txt", "")
    with pytest.raises(UpgradeError, match="No dump.sql"):
        open_source(str(path), str(work))


def test_redact_url():
    assert redact_url("https://me:pw@host/db.zip?sig=secret") == "https://host/db.zip"
    assert redact_url("/local/db.zip") == "/local/db.zip"


def test_inaccessible_url_error_hides_the_signature(monkeypatch):
    def fail(url, **kwargs):
        raise requests.ConnectionError(f"cannot reach {url}")

    monkeypatch.setattr(requests, "get", fail)
    with pytest.raises(UpgradeError) as error:
        check_accessible("https://host/db.zip?sig=secret", "Source")
    assert "secret" not in str(error.value)


def test_missing_file_and_bad_protocol():
    with pytest.raises(UpgradeError, match="not found"):
        check_accessible("/does/not/exist.zip", "Source")
    with pytest.raises(UpgradeError, match="only http"):
        check_accessible("ftp://host/db.zip", "Source")
