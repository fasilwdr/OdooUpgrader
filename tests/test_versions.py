import pytest

from odooupgrader.errors import UpgradeError
from odooupgrader.versions import parse_major, resolve_postgres_version


@pytest.mark.parametrize("text, major", [("17.0.1.3", 17), ("20.0", 20), (" 14.0.1.3\n", 14)])
def test_parse_major(text, major):
    assert parse_major(text) == major


@pytest.mark.parametrize("text", ["", "saas~17.2.1.3", "17.2.1.3", "abc"])
def test_parse_major_rejects_unstable_versions(text):
    with pytest.raises(UpgradeError):
        parse_major(text)


@pytest.mark.parametrize(
    "requested, target, dump_major, expected",
    [
        (None, "19.0", None, "14"),
        (None, "20.0", None, "16"),
        (None, "18.0", 17, "17"),
        (None, "20.0", 14, "16"),
        (None, "19.0", 13, "14"),
        ("15", "18.0", 17, "15"),
        ("16-alpine", "20.0", None, "16-alpine"),
        ("latest", "20.0", None, "latest"),
    ],
)
def test_postgres_version(requested, target, dump_major, expected):
    assert resolve_postgres_version(requested, target, dump_major) == expected


def test_postgres_too_old_for_target():
    with pytest.raises(UpgradeError, match="requires PostgreSQL 16"):
        resolve_postgres_version("13", "20.0")
