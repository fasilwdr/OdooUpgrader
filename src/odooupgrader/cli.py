import logging
import sys

import click
from rich.console import Console
from rich.markup import escape

from . import __version__
from .core import OdooUpgrader
from .errors import UpgradeError


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.option(
    "--source",
    required=True,
    help="Database to upgrade: path or URL of a .zip, .dump, .sql or .sql.gz file",
)
@click.option(
    "--version",
    required=True,
    type=click.Choice(OdooUpgrader.VALID_VERSIONS),
    help="Target Odoo version (20.0 is experimental)",
)
@click.option(
    "--extra-addons",
    help="Custom addons location: a local folder, a local .zip file, or a URL to a .zip file",
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False),
    default="output",
    show_default=True,
    help="Where to write the upgraded package, the Odoo log and the report",
)
@click.option(
    "--postgres-version",
    help="PostgreSQL version for the database container (default: chosen automatically)",
)
@click.option(
    "--checkpoints",
    is_flag=True,
    help="Save a package after each intermediate version, usable as --source to resume",
)
@click.option(
    "--neutralize",
    is_flag=True,
    help="Neutralize the result for testing: no emails, crons or payments (target 16.0+)",
)
@click.option("--verbose", is_flag=True, help="Show the Docker and Odoo output")
@click.option("--log-file", type=click.Path(dir_okay=False), help="Path to log file")
@click.version_option(__version__, "-V", "--tool-version", prog_name="odooupgrader")
def main(
    source,
    version,
    extra_addons,
    output_dir,
    postgres_version,
    checkpoints,
    neutralize,
    verbose,
    log_file,
):
    """
    Odoo Database Upgrade Tool.

    Automates the upgrade of an Odoo database (zip or dump)
    to a target version using OCA/OpenUpgrade.
    """
    logger = logging.getLogger("odooupgrader")
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    logger.propagate = False
    if log_file:
        handler: logging.Handler = logging.FileHandler(log_file, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    else:
        handler = logging.NullHandler()
    logger.addHandler(handler)

    errors = Console(stderr=True)
    try:
        OdooUpgrader(
            source=source,
            target_version=version,
            extra_addons=extra_addons,
            verbose=verbose,
            postgres_version=postgres_version,
            output_dir=output_dir,
            checkpoints=checkpoints,
            neutralize=neutralize,
        ).run()
    except UpgradeError as e:
        logger.error(str(e))
        errors.print(f"[bold red]Error:[/bold red] {escape(str(e))}")
        sys.exit(1)
    except KeyboardInterrupt:
        logger.info("Operation cancelled by user")
        errors.print("[bold red]Operation cancelled by user.[/bold red]")
        sys.exit(130)
    except Exception:
        logger.exception("Unexpected error")
        raise


if __name__ == "__main__":
    main()
