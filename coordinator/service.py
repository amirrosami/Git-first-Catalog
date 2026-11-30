"""Run independent Git polling and execution loops around a durable PostgreSQL queue."""

import threading
import time
from uuid import uuid4

from .activity import ActivityLog, activity_context
from .catalog import GitCatalog
from .config import CoordinatorConfig
from .delta import DeltaMigrator, StorageBoundary
from .ledger import Ledger
from .worker import ExecutionWorker

log = ActivityLog(__name__)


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
        spark_connect_url: str | None = None,
    ):
        self.catalog = catalog
        self.ledger = ledger
        self.boundary = boundary
        self.reviewers = reviewers
        self.interval = interval
        self.worker = ExecutionWorker(
            ledger,
            {("platform.example.io/v1", "DeltaTable"): DeltaMigrator(boundary, spark_connect_url)},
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
            config.spark_connect_url,
        )

    def poll(self):
        with activity_context(poll_id=uuid4().hex, env=self.ledger.env, branch=self.catalog.branch):
            started = time.monotonic()
            log.info("poll.started")
            try:
                outcome = self._poll()
            except Exception as exc:
                log.error(
                    "poll.failed",
                    error=type(exc).__name__,
                    duration_ms=round((time.monotonic() - started) * 1000),
                )
                raise
            log.info(
                "poll.finished", outcome=outcome, duration_ms=round((time.monotonic() - started) * 1000)
            )

    def _poll(self):
        with self.ledger.lock("poll") as guard:
            if guard is None:
                return "lock_busy"
            head = self.catalog.fetch()
            base = self.ledger.observe(
                self.catalog.remote, self.catalog.branch, head, self.catalog.revisions
            )
            revisions = self.catalog.revisions(base, head)
            log.info("git.compared", previous_sha=base, sha=head, new_revisions=len(revisions))
            for sha in revisions or [head]:
                try:
                    catalog = self.catalog.snapshot(sha)
                    self.boundary.validate_catalog(catalog)
                except ValueError as exc:
                    log.warning("catalog.invalid", sha=sha, error=type(exc).__name__)
                    self.ledger.enqueue(sha, {}, issue=str(exc))
                    if sha == head:
                        self.synced.clear()
                        return "invalid_catalog"
                    continue
                if sha != base:
                    self.ledger.enqueue(sha, catalog)
                if sha == head:
                    for manifest in catalog.values():
                        with activity_context(sha=head, resource=manifest.metadata.id):
                            self.worker.check_observation(head, manifest)
            self.synced.set()
            return "new_revision" if revisions else "unchanged"

    def execute(self):
        if self.synced.is_set():
            self.worker.tick()
        else:
            log.info("worker.waiting_for_git", env=self.ledger.env)

    def start(self):
        log.info(
            "service.starting",
            env=self.ledger.env,
            branch=self.catalog.branch,
            poll_seconds=self.interval,
            writes_enabled=self.worker.writable,
            approval_mode="git" if self.worker.git_approval else "manual",
        )
        log.info("ledger.upgrading", env=self.ledger.env)
        self.ledger.upgrade()
        log.info("ledger.schema_ready", env=self.ledger.env)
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
                self.loop_errors[name] = type(exc).__name__
                if name == "git":
                    self.synced.clear()
                else:
                    log.error("worker.failed", env=self.ledger.env, error=type(exc).__name__)
            self.stop.wait(self.interval)

    def close(self):
        log.info("service.stopping", env=self.ledger.env)
        self.stop.set()
        for thread in self.threads:
            thread.join()
        self.ledger.engine.dispose()
        log.info("service.stopped", env=self.ledger.env)
