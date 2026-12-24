"""Preparing custom add-ons for the final upgrade step."""

import logging
import os
import re
import shutil
from typing import List

from rich.console import Console

from .errors import UpgradeError
from .source import download, extract_zip, is_url

logger = logging.getLogger("odooupgrader")

MANIFESTS = ("__manifest__.py", "__openerp__.py")
IGNORED = shutil.ignore_patterns(".git", "__pycache__", "*.pyc", "node_modules")


def is_module(path: str) -> bool:
    return any(os.path.isfile(os.path.join(path, name)) for name in MANIFESTS)


def list_modules(addons_dir: str) -> List[str]:
    return sorted(n for n in os.listdir(addons_dir) if is_module(os.path.join(addons_dir, n)))


def _module_name(location: str) -> str:
    """Best guess at the technical name of a module packed without its own folder."""
    name = os.path.basename(location.split("?")[0].rstrip("/\\"))
    name = re.sub(r"\.zip$", "", name, flags=re.IGNORECASE)
    return re.sub(r"\W", "_", name) or "custom_module"


def prepare_addons(location: str, addons_dir: str, work_dir: str, console: Console) -> List[str]:
    """Lay the add-ons out as `addons_dir/<module>/` and return the module names."""
    root = os.path.join(work_dir, "addons_raw")
    if is_url(location):
        archive = os.path.join(work_dir, "addons.zip")
        download(location, archive, "Downloading extra addons", console)
        extract_zip(archive, root)
    elif os.path.isdir(location):
        root = os.path.abspath(location)
    elif location.lower().endswith(".zip"):
        extract_zip(location, root)
    else:
        raise UpgradeError(f"--extra-addons must be a folder or a .zip file: {location}")

    # Unwrap the single top-level folder found in GitHub/GitLab archives.
    visible = [n for n in os.listdir(root) if not n.startswith((".", "__MACOSX"))]
    if len(visible) == 1 and not is_module(root):
        only = os.path.join(root, visible[0])
        if os.path.isdir(only) and not is_module(only):
            root = only

    if is_module(root):
        name = _module_name(location if not os.path.isdir(location) else root)
        logger.info("Single module without a parent folder, using the name '%s'", name)
        shutil.copytree(root, os.path.join(addons_dir, name), ignore=IGNORED)
        requirements = os.path.join(root, "requirements.txt")
        if os.path.isfile(requirements):
            shutil.copy(requirements, addons_dir)
    else:
        shutil.copytree(root, addons_dir, ignore=IGNORED, dirs_exist_ok=True)

    modules = list_modules(addons_dir)
    if not modules:
        raise UpgradeError(f"No Odoo module found in the extra addons: {location.split('?')[0]}")

    # The container reads these through a bind mount as an unprivileged user.
    os.chmod(addons_dir, 0o755)
    for parent, dirs, files in os.walk(addons_dir):
        for name in dirs:
            os.chmod(os.path.join(parent, name), 0o755)
        for name in files:
            os.chmod(os.path.join(parent, name), 0o644)
    return modules
