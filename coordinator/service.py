"""Run independent Git polling and execution loops around a durable PostgreSQL queue."""

import logging
import threading
import time

from .catalog import GitCatalog
from .config import CoordinatorConfig
from .delta import DeltaMigrator, StorageBoundary
from .ledger import Ledger
from .worker import ExecutionWorker


class Coordinator:
    def __init__(
        self,
        catalog: GitCatalog,
        ledger: Ledger,
        boundary: StorageBoundary,
        reviewers: dict[str, str],
        writable: bool,
        interval: float = 5,
        approval_mode: str = "git",
    ):
        self.catalog = catalog
        self.ledger = ledger
        self.boundary = boundary
        self.reviewers = reviewers
        self.interval = interval
        self.worker = ExecutionWorker(
            ledger,
            {("platform.example.io/v1", "DeltaTable"): DeltaMigrator(boundary)},
            writable,
            approval_mode,
        )
        self.synced = threading.Event()
        self.stop = threading.Event()
        self.threads = []
        self.last_success = {"git": None, "worker": None}
        self.loop_errors = {}

    @classmethod
    def from_config(cls, config: CoordinatorConfig):
        reviewers = config.reviewers()
        database_url = config.read_secret(config.database_url_file)
        return cls(
            GitCatalog(config.git_remote, config.git_branch, config.git_cache),
            Ledger(database_url, config.environment),
            StorageBoundary(config.table_root, config.s3),
            reviewers,
            config.writes_enabled,
            config.poll_seconds,
            config.approval_mode,
        )

    def poll(self):
        with self.ledger.lock("poll") as guard:
            if guard is None:
                return
            head = self.catalog.fetch()
            base = self.ledger.observe(
                self.catalog.remote, self.catalog.branch, head, self.catalog.revisions
            )
            revisions = self.catalog.revisions(base, head)
            for sha in revisions or [head]:
                try:
                    catalog = self.catalog.snapshot(sha)
                    ordered = {key: catalog[key] for key in self.catalog.order(catalog)}
                    self.boundary.validate_catalog(ordered)
                except ValueError as exc:
                    self.ledger.enqueue(sha, {}, issue=str(exc))
                    if sha == head:
                        self.synced.clear()
                        return
                    continue
                self.ledger.enqueue(sha, ordered)
                if sha == head:
                    for manifest in ordered.values():
                        self.worker.check_observation(head, manifest)
            self.synced.set()

    def execute(self):
        if self.synced.is_set():
            self.worker.tick()

    def start(self):
        self.ledger.upgrade()
        for name, task in (("git", self.poll), ("worker", self.execute)):
            thread = threading.Thread(target=self._loop, args=(name, task), daemon=True)
            thread.start()
            self.threads.append(thread)

    def _loop(self, name, task):
        while not self.stop.is_set():
            try:
                task()
                self.last_success[name] = time.time()
                self.loop_errors.pop(name, None)
            except Exception as exc:  # noqa: BLE001 - isolate independent service loops
                # Git URLs and provider exceptions may contain credentials.
                if name == "git":
                    self.synced.clear()
                self.loop_errors[name] = type(exc).__name__
                logging.getLogger(__name__).error("%s loop failed (%s)", name, type(exc).__name__)
            self.stop.wait(self.interval)

    def close(self):
        self.stop.set()
        for thread in self.threads:
            thread.join()
        self.ledger.engine.dispose()
