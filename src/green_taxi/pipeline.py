"""Entry point: run extract -> transform -> load in order.

    uv run green-taxi                    # download if needed, then process
    uv run green-taxi --force-download   # download every file again
    uv run green-taxi --months 2025-04 --months 2025-05   # other months
"""

import json
import logging

import click

from .config import MONTHS
from .extract import extract
from .load import load
from .transform import transform


def run(force_download: bool = False, months: tuple[str, ...] = MONTHS) -> list:
    paths = extract(months, force=force_download)
    daily, report = transform(paths, months)
    return load(daily, report)


@click.command()
@click.option("--force-download", is_flag=True, help="Download files even if already staged.")
@click.option(
    "--months",
    multiple=True,
    help="Month to process as YYYY-MM (repeat for several). Default: GREEN_TAXI_MONTHS or Jan-Mar 2025.",
)
def main(force_download: bool, months: tuple[str, ...]) -> None:
    """Build daily revenue for Green Taxi trips, Jan-Mar 2025 by default."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    outputs = run(force_download, months or MONTHS)
    for path in outputs:
        click.echo(f"wrote {path}")
    click.echo(json.dumps(json.loads(outputs[-1].read_text()), indent=2))


if __name__ == "__main__":
    main()
