"""Run independent Git polling and execution loops around a durable PostgreSQL queue."""

import json
import logging
import os
import threading
import time
from pathlib import Path

from .catalog import GitCatalog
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
    ):
        self.catalog = catalog
        self.ledger = ledger
        self.boundary = boundary
        self.reviewers = reviewers
        self.interval = interval
        self.worker = ExecutionWorker(
            ledger, {("platform.example.io/v1", "DeltaTable"): DeltaMigrator(boundary)}, writable
        )
        self.stop = threading.Event()
        self.threads = []
        self.last_success = {"git": None, "worker": None}
        self.loop_errors = {}

    @classmethod
    def from_env(cls):
        get = os.environ.__getitem__
        reviewers = json.loads(get("REVIEWER_TOKENS"))
        if (
            not isinstance(reviewers, dict)
            or not reviewers
            or len(set(reviewers.values())) != len(reviewers)
            or any(not k or not isinstance(v, str) or len(v) < 24 for k, v in reviewers.items())
        ):
            raise ValueError("configure unique reviewer tokens of at least 24 characters")
        catalog = GitCatalog(
            get("GIT_REMOTE"), get("GIT_BRANCH"), Path(os.getenv("GIT_CACHE", "/tmp/catalog.git"))
        )
        interval = float(os.getenv("POLL_SECONDS", "5"))
        if interval < 0.1:
            raise ValueError("POLL_SECONDS must be at least 0.1")
        return cls(
            catalog,
            Ledger(get("DATABASE_URL"), get("COORDINATOR_ENV")),
            StorageBoundary(get("TABLE_ROOT")),
            reviewers,
            os.getenv("WRITES_ENABLED") == "true",
            interval,
        )

    def poll(self):
        with self.ledger.lock("poll") as guard:
            if guard is None:
                return
            head = self.catalog.fetch()
            base = self.ledger.observe(self.catalog.remote, self.catalog.branch, head)
            for sha in self.catalog.revisions(base, head):
                try:
                    catalog = self.catalog.snapshot(sha)
                    ordered = {key: catalog[key] for key in self.catalog.order(catalog)}
                    self.boundary.validate_catalog(ordered)
                except ValueError as exc:
                    self.ledger.enqueue(sha, {}, issue=str(exc))
                    continue
                self.ledger.enqueue(sha, ordered)

    def start(self):
        self.ledger.upgrade()
        for name, task in (("git", self.poll), ("worker", self.worker.tick)):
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
                self.loop_errors[name] = type(exc).__name__
                logging.getLogger(__name__).error("%s loop failed (%s)", name, type(exc).__name__)
            self.stop.wait(self.interval)

    def close(self):
        self.stop.set()
        for thread in self.threads:
            thread.join()
        self.ledger.engine.dispose()
