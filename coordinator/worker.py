"""Claim approved work, verify each Delta commit, and reconcile interrupted attempts."""

from uuid import uuid4

from sqlalchemy import select, text

from .delta import Migrator, matches
from .ledger import Conflict, Ledger, one
from .models import Manifest, Plan
from .schema import events, jobs, reviews


class ExecutionWorker:
    def __init__(self, ledger: Ledger, registry: dict[tuple[str, str], Migrator], writable: bool):
        self.ledger = ledger
        self.registry = registry
        self.writable = writable

    def tick(self):
        with self.ledger.lock("worker") as guard:
            if guard is None:
                return
            with self.ledger.engine.connect() as conn:
                pending = conn.scalars(
                    select(jobs.c.id)
                    .where(
                        jobs.c.env == self.ledger.env, jobs.c.status.in_(["RUNNING", "QUEUED", "READY"])
                    )
                    .order_by(jobs.c.id)
                ).all()
            for job in pending:
                self._process(guard, job)

    def _process(self, guard, job: int):
        with self.ledger.engine.begin() as conn:
            row = self.ledger.job(conn, job, lock=True)
            if row["status"] not in {"QUEUED", "READY", "RUNNING"}:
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
                return
            manifest = Manifest.model_validate(row["manifest"])
            migrator = self.registry[(manifest.apiVersion, manifest.kind)]
            if row["status"] == "QUEUED":
                baseline = self.ledger.baseline(conn, row["resource"])
                plan = migrator.plan(self.ledger.env, row["sha"], manifest, baseline)
                if self.ledger.binding_conflict(conn, row):
                    plan.reasons.append("PHYSICAL_OWNERSHIP_CONFLICT")
                    plan.risk = "REVIEW_BLOCKER"
                status = "BLOCKED" if plan.reasons else "WAITING_APPROVAL"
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
                return
            plan = Plan.model_validate(row["plan"])
            if plan.fingerprint != row["digest"]:
                raise Conflict("stored plan digest mismatch")
            if self.ledger.binding_conflict(conn, row):
                self.ledger.state(conn, job, "RECOVERY_REQUIRED", "physical ownership conflict")
                return
            self.ledger.state(conn, job, "RUNNING")
        self._execute(guard, row, plan, migrator)

    def _stop(self, job: int, status: str, reason: str):
        with self.ledger.engine.begin() as conn:
            self.ledger.state(conn, job, status, reason)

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
                table_id = last["detail"]
                continue
            if last and last["state"] in {"STARTED", "UNKNOWN"}:
                if not self._reconcile(job, index, plan, op, last["attempt"], migrator, table_id):
                    return
            else:
                native = migrator.inspect(plan.location)
                if not matches(plan, native, op.before, table_id):
                    self._stop(
                        job, "RECOVERY_REQUIRED" if index or last else "STALE", "precondition changed"
                    )
                    return
                attempt = str(uuid4())
                self._event(job, index, attempt, "STARTED")
                try:
                    guard.execute(text("SELECT 1"))
                    migrator.apply(plan, op, attempt, table_id)
                except Exception as exc:  # noqa: BLE001 - native outcomes require reconciliation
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
        native = migrator.inspect(plan.location)
        proven = matches(plan, native, op.after, table_id)
        try:
            committed = proven and migrator.has_commit(plan.location, attempt)
        except Exception as exc:  # noqa: BLE001 - native outcomes require reconciliation
            self._stop(job, "RECOVERY_REQUIRED", "commit history unreadable: " + type(exc).__name__)
            return False
        if committed:
            self._event(job, index, attempt, "VERIFIED", native.table_id)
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
