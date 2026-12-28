import sys
import time
from typing import Any

import click
from django.core.management.base import BaseCommand, CommandParser

from scheduler.views import get_statistics

ANSI_LIGHT_GREEN = "\033[1;32m"
ANSI_LIGHT_WHITE = "\033[1;37m"
ANSI_RESET = "\033[0m"

COLUMNS = {
    "scheduled_jobs": "Scheduled",
    "deferred_jobs": "Deferred",
    "queued_jobs": "Queued",
    "started_jobs": "Active",
    "finished_jobs": "Finished",
    "failed_jobs": "Failed",
    "canceled_jobs": "Canceled",
    "workers": "Workers",
}


class Command(BaseCommand):
    """Print statistics"""

    help = __doc__

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.table_width = 20 + 12 * len(COLUMNS)
        self.interval = None

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "-j",
            "--json",
            action="store_true",
            dest="json",
            help="Output statistics as JSON",
        )

        parser.add_argument(
            "-y",
            "--yaml",
            action="store_true",
            dest="yaml",
            help="Output statistics as YAML",
        )

        parser.add_argument(
            "-i",
            "--interval",
            dest="interval",
            type=float,
            help="Poll statistics every N seconds",
        )

    def _print_separator(self) -> None:
        click.echo("-" * self.table_width)

    def _print_stats_dashboard(
        self,
        statistics: dict[str, list[dict[str, Any]]],
        prev_stats: dict[str, list[dict[str, Any]]] | None = None,
        with_color: bool = True,
    ) -> None:
        if self.interval:
            click.clear()
        click.echo()
        click.echo("Django-Scheduler CLI Dashboard")
        click.echo()
        self._print_separator()
        click.echo(f"| {'Name':<16} | {' | '.join(f'{title:>9}' for title in COLUMNS.values())} |")
        self._print_separator()
        for ind, queue in enumerate(statistics["queues"]):
            vals = [queue[k] for k in COLUMNS]
            # Deal with colors
            if not with_color:
                colors = ["" for _ in COLUMNS]
            if prev_stats and len(prev_stats["queues"]) > ind:
                prev = prev_stats["queues"][ind]
                prev_vals = tuple(prev[k] for k in COLUMNS)
                colors = [
                    ANSI_LIGHT_GREEN if vals[i] != prev_vals[i] else ANSI_LIGHT_WHITE for i in range(len(prev_vals))
                ]
            else:
                colors = [ANSI_LIGHT_WHITE for _ in range(len(vals))]
            to_print = " | ".join([f"{colors[i]}{vals[i]:9}{ANSI_RESET}" for i in range(len(vals))])
            click.echo(f"| {queue['name']:<16} | {to_print} |", color=with_color)

        self._print_separator()

        if self.interval:
            click.echo()
            click.echo("Press 'Ctrl+c' to quit")

    def handle(self, *args: Any, **options: Any) -> None:
        if options.get("json") and options.get("yaml"):
            click.secho("Aborting. Cannot output as both json and yaml", err=True, fg="red")
            sys.exit(1)
        if options.get("json"):
            import json

            click.secho(
                json.dumps(get_statistics(), indent=2),
            )
            return

        if options.get("yaml"):
            try:
                import yaml
            except ImportError:
                click.secho("Aborting. yaml not supported", err=True, fg="red")
                return

            click.secho(yaml.dump(get_statistics(), default_flow_style=False))
            return

        self.interval = options.get("interval")

        if not self.interval or self.interval < 0:
            self._print_stats_dashboard(get_statistics(), with_color=not options.get("no_color"))
            return

        try:
            prev = None
            while True:
                statistics = get_statistics()
                self._print_stats_dashboard(statistics, prev, with_color=not options.get("no_color"))
                prev = statistics
                time.sleep(self.interval)
        except KeyboardInterrupt:
            pass
