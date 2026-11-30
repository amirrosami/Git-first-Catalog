"""Claim approved work, verify each Delta commit, and reconcile interrupted attempts."""

import logging
from uuid import uuid4

from sqlalchemy import select, text

from .activity import ActivityLog, activity_context
from .delta import Migrator, matches
from .ledger import Conflict, Ledger, one
from .models import Manifest, Plan
from .schema import events, jobs, releases, reviews

log = ActivityLog(__name__)


class ExecutionWorker:
    def __init__(
        self,
        ledger: Ledger,
        registry: dict[tuple[str, str], Migrator],
        writable: bool,
        approval_mode: str = "git",
    ):
        self.ledger = ledger
        self.registry = registry
        self.writable = writable
        self.git_approval = approval_mode == "git"
        self.active = ["RUNNING", "QUEUED", "READY"]
        if self.git_approval:
            self.active.append("WAITING_APPROVAL")

    def check_observation(self, head: str, manifest: Manifest):
        """Requeue a settled resource only when the observed physical state has changed."""
        with self.ledger.engine.begin() as conn:
            row = one(
                conn,
                select(jobs)
                .where(jobs.c.env == self.ledger.env, jobs.c.resource == manifest.metadata.id)
                .order_by(jobs.c.id.desc())
                .limit(1)
                .with_for_update(),
            )
            if not row or row["status"] not in {"VERIFIED", "BLOCKED", "STALE"} or not row["plan"]:
                log.debug(
                    "storage.check_deferred",
                    sha=head,
                    resource=manifest.metadata.id,
                    status=row["status"] if row else None,
                )
                return
            previous = row["plan"]["actual"]
            if row["status"] == "VERIFIED":
                previous = self.ledger.baseline(conn, manifest.metadata.id)["state"]
            adapter = self.registry[(manifest.apiVersion, manifest.kind)]
            policy_changed = (
                row["status"] == "BLOCKED"
                and row["plan"].get("capability_version") != adapter.capability_version
            )
            if row["status"] != "STALE" and not policy_changed:
                native = adapter.inspect(manifest.spec.location)
                unchanged = native.model_dump() == previous
                log.info(
                    "storage.checked",
                    sha=head,
                    resource=manifest.metadata.id,
                    job=row["id"],
                    native_status=native.status,
                    changed=not unchanged,
                )
                if unchanged:
                    return
            release = conn.scalar(
                select(releases.c.id).where(releases.c.env == self.ledger.env, releases.c.sha == head)
            )
            replacement = conn.scalar(
                jobs.insert()
                .values(
                    release_id=release,
                    env=self.ledger.env,
                    resource=manifest.metadata.id,
                    manifest=manifest.model_dump(),
                    status="QUEUED",
                )
                .returning(jobs.c.id)
            )
            if row["status"] in {"BLOCKED", "STALE"}:
                self.ledger.state(conn, row["id"], "SUPERSEDED", superseded_by=replacement)

        log.info(
            "job.requeued",
            sha=head,
            resource=manifest.metadata.id,
            job=replacement,
            previous_job=row["id"],
        )

    def record_git_decision(self, conn, job, plan):
        conn.execute(
            reviews.insert().values(
                job=job, digest=plan.fingerprint, actor="git:" + plan.sha, decision="APPROVE"
            )
        )

        log.info("plan.git_approval", digest=plan.fingerprint)

    def tick(self):
        with self.ledger.lock("worker") as guard:
            if guard is None:
                log.info("worker.skipped", env=self.ledger.env, reason="lock_busy")
                return
            with self.ledger.engine.connect() as conn:
                pending = conn.execute(
                    select(jobs.c.id, jobs.c.resource, releases.c.sha)
                    .join(releases)
                    .where(jobs.c.env == self.ledger.env, jobs.c.status.in_(self.active))
                    .order_by(jobs.c.id)
                ).all()
            log.info("worker.scanned", env=self.ledger.env, pending=len(pending))
            for job, resource, sha in pending:
                with activity_context(env=self.ledger.env, job=job, resource=resource, sha=sha):
                    try:
                        self._process(guard, job)
                    except Exception as exc:
                        log.error("job.failed", error=type(exc).__name__)
                        raise

    def _process(self, guard, job: int):
        with self.ledger.engine.begin() as conn:
            row = self.ledger.job(conn, job, lock=True)
            if row["status"] not in self.active:
                return
            earlier = conn.scalar(
                select(jobs.c.id)
                .where(
                    jobs.c.env == self.ledger.env,
                    jobs.c.resource == row["resource"],
                    jobs.c.id < job,
                    jobs.c.status.in_(["RUNNING", "RECOVERY_REQUIRED"]),
                )
                .limit(1)
            )
            if earlier or not self.ledger.dependencies_ready(conn, row):
                log.info(
                    "job.waiting",
                    reason="earlier_work" if earlier else "dependencies",
                    earlier_job=earlier,
                )
                return
            manifest = Manifest.model_validate(row["manifest"])
            migrator = self.registry[(manifest.apiVersion, manifest.kind)]
            if row["status"] == "QUEUED":
                log.info("plan.started")
                baseline = self.ledger.baseline(conn, row["resource"])
                plan = migrator.plan(self.ledger.env, row["sha"], manifest, baseline)
                if self.ledger.binding_conflict(conn, row):
                    plan.reasons.append("PHYSICAL_OWNERSHIP_CONFLICT")
                    plan.risk = "REVIEW_BLOCKER"
                status = "BLOCKED" if plan.reasons else "WAITING_APPROVAL"
                log.log(
                    logging.WARNING if plan.reasons else logging.INFO,
                    "plan.generated",
                    operations=[op.kind for op in plan.operations],
                    changes=[op.details() for op in plan.operations],
                    executor=plan.executor,
                    risk=plan.risk,
                    native_status=plan.actual.status,
                    digest=plan.fingerprint,
                    reasons=[reason.partition(":")[0] for reason in plan.reasons],
                )
                if self.git_approval and plan.operations and not plan.reasons:
                    self.record_git_decision(conn, job, plan)
                    status = "READY"
                self.ledger.state(
                    conn,
                    job,
                    status,
                    ", ".join(plan.reasons) or None,
                    plan=plan.model_dump(),
                    digest=plan.fingerprint,
                )
                if not plan.reasons and not plan.operations:
                    native = migrator.inspect(plan.location)
                    if native == plan.actual:
                        self.ledger.verified(conn, row, native)
                    else:
                        self.ledger.state(conn, job, "STALE", "state changed during verification")
                return
            if not self.writable:
                log.info("job.waiting", reason="writes_disabled")
                return
            plan = Plan.model_validate(row["plan"])
            if plan.fingerprint != row["digest"]:
                raise Conflict("stored plan digest mismatch")
            if row["status"] == "WAITING_APPROVAL":
                # Carry forward eligible plans saved before switching to Git authorization.
                if plan.reasons or not plan.operations:
                    self.ledger.state(conn, job, "BLOCKED", "ineligible persisted plan")
                    return
                self.record_git_decision(conn, job, plan)
            if self.ledger.binding_conflict(conn, row):
                self.ledger.state(conn, job, "RECOVERY_REQUIRED", "physical ownership conflict")
                return
            self.ledger.state(conn, job, "RUNNING")
        self._execute(guard, row, plan, migrator)

    def _stop(self, job: int, status: str, reason: str):
        with self.ledger.engine.begin() as conn:
            self.ledger.state(conn, job, status, reason)

        log.warning("job.stopped", job=job, status=status, reason=reason)

    def _execute(self, guard, row, plan, migrator):
        job = row["id"]
        table_id = plan.actual.table_id
        for index, op in enumerate(plan.operations):
            with self.ledger.engine.begin() as conn:
                last = one(
                    conn,
                    select(events)
                    .where(events.c.job == job, events.c.step == index)
                    .order_by(events.c.id.desc())
                    .limit(1),
                )
            if last and last["state"] == "VERIFIED":
                log.info("operation.already_verified", step=index, operation=op.kind)
                table_id = last["detail"]
                continue
            if last and last["state"] in {"STARTED", "UNKNOWN"}:
                log.info("operation.resuming", step=index, operation=op.kind, attempt=last["attempt"])
                if not self._reconcile(job, index, plan, op, last["attempt"], migrator, table_id):
                    return
            else:
                if not migrator.can_execute(plan.executor):
                    self._stop(
                        job,
                        "RECOVERY_REQUIRED" if index or last else "BLOCKED",
                        "configured executor unavailable",
                    )
                    return
                native = migrator.inspect(plan.location)
                if not matches(plan, native, op.before, table_id):
                    self._stop(
                        job, "RECOVERY_REQUIRED" if index or last else "STALE", "precondition changed"
                    )
                    return
                attempt = str(uuid4())
                self._event(job, index, attempt, "STARTED")
                log.info(
                    "operation.started",
                    step=index,
                    operation=op.kind,
                    attempt=attempt,
                    **op.details(),
                )
                try:
                    guard.execute(text("SELECT 1"))
                    migrator.apply(plan, op, attempt, table_id)
                except Exception as exc:  # noqa: BLE001 - native outcomes require reconciliation
                    log.warning(
                        "operation.unknown",
                        step=index,
                        operation=op.kind,
                        attempt=attempt,
                        error=type(exc).__name__,
                    )
                    self._event(job, index, attempt, "UNKNOWN", type(exc).__name__)
                if not self._reconcile(job, index, plan, op, attempt, migrator, table_id):
                    return
            # Capture the verified ID from durable evidence, including a new table's ID.
            with self.ledger.engine.connect() as conn:
                table_id = conn.scalar(
                    select(events.c.detail)
                    .where(events.c.job == job, events.c.step == index, events.c.state == "VERIFIED")
                    .order_by(events.c.id.desc())
                    .limit(1)
                )
        native = migrator.inspect(plan.location)
        if not matches(plan, native, plan.operations[-1].after, table_id):
            self._stop(job, "RECOVERY_REQUIRED", "final managed state differs")
            return
        with self.ledger.engine.begin() as conn:
            self.ledger.verified(conn, row, native)

    def _event(self, job: int, step: int, attempt: str, state: str, detail=None):
        with self.ledger.engine.begin() as conn:
            conn.execute(
                events.insert().values(job=job, step=step, attempt=attempt, state=state, detail=detail)
            )

    def _reconcile(self, job, index, plan, op, attempt, migrator, table_id) -> bool:
        log.info("operation.verifying", step=index, operation=op.kind, attempt=attempt)
        native = migrator.inspect(plan.location)
        proven = matches(plan, native, op.after, table_id)
        try:
            committed = proven and migrator.has_commit(plan.location, attempt)
        except Exception as exc:  # noqa: BLE001 - native outcomes require reconciliation
            self._stop(job, "RECOVERY_REQUIRED", "commit history unreadable: " + type(exc).__name__)
            return False
        if committed:
            self._event(job, index, attempt, "VERIFIED", native.table_id)
            log.info(
                "operation.verified",
                step=index,
                operation=op.kind,
                attempt=attempt,
                table_id=native.table_id,
            )
            return True
        self._stop(job, "RECOVERY_REQUIRED", "effect uncertain; inspect native evidence before retry")
        return False

    def recover(self, job: int, sha: str, fingerprint: str, actor: str, quiescent: bool):
        """Recheck a proven commit or permit one retry after an operator confirms quiescence."""
        with self.ledger.lock("worker") as guard:
            if guard is None:
                raise Conflict("worker active; retry recovery request")
            with self.ledger.engine.begin() as conn:
                row = self.ledger.job(conn, job, lock=True)
                if (row["status"], row["sha"], row["digest"]) != (
                    "RECOVERY_REQUIRED",
                    sha,
                    fingerprint,
                ):
                    raise Conflict("work is not recoverable with this plan")
                manifest = Manifest.model_validate(row["manifest"])
                adapter = self.registry[(manifest.apiVersion, manifest.kind)]
                plan = Plan.model_validate(row["plan"])
                last = one(
                    conn,
                    select(events).where(events.c.job == job).order_by(events.c.id.desc()).limit(1),
                )
                if not last:
                    raise Conflict("no operation evidence; manual investigation required")
                step = last["step"]
                if last["state"] != "VERIFIED":
                    op = plan.operations[step]
                    state = adapter.inspect(plan.location)
                    seen = state.status == "EXISTS" and adapter.has_commit(
                        plan.location, last["attempt"]
                    )
                    if not seen:
                        old_id = plan.actual.table_id
                        attempts = conn.execute(
                            select(events.c.id).where(
                                events.c.job == job, events.c.step == step, events.c.state == "STARTED"
                            )
                        ).all()
                        if (
                            not quiescent
                            or len(attempts) >= 2
                            or not matches(plan, state, op.before, old_id)
                        ):
                            raise Conflict(
                                "retry requires unchanged before-state and a quiescent writer; limit two attempts"
                            )
                        conn.execute(
                            events.insert().values(
                                job=job,
                                step=step,
                                attempt=last["attempt"],
                                state="RETRY_AUTHORIZED",
                                detail=actor,
                            )
                        )
                conn.execute(
                    reviews.insert().values(
                        job=job, digest=fingerprint, actor=actor, decision="RECOVER"
                    )
                )
                self.ledger.state(conn, job, "RUNNING")
