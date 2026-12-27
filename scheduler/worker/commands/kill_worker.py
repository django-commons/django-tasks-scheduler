import os
import signal

from scheduler.settings import logger
from scheduler.types import ConnectionType
from scheduler.worker.commands.worker_commands import WorkerCommand


class KillWorkerCommand(WorkerCommand):
    """kill-worker command"""

    command_name = "kill-worker"

    def process_command(self, connection: ConnectionType) -> None:
        # The command runs in a thread of the worker, so the worker's own SIGTERM handler has to do the rest: it runs in
        # the main thread, the only one that may install signal handlers. Signal this process alone, as its process
        # group may include whatever started it, and other workers.
        logger.info(f"Received kill-worker command for {self.worker_name}, sending SIGTERM signal.")
        os.kill(os.getpid(), signal.SIGTERM)
