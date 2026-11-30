"""Persist releases atomically and give each staging resource one execution history."""

import logging
from contextlib import contextmanager
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .activity import ActivityLog
from .models import Manifest
from .schema import bindings, events, jobs, releases, reviews, utcnow, watch

log = ActivityLog(__name__)


class Conflict(ValueError):
    """A requested action would use obsolete approval or unresolved work."""


def one(conn, query):
    row = conn.execute(query).mappings().first()
    return dict(row) if row else None


class Ledger:
    def __init__(self, url: str, env: str):
        self.engine = create_engine(url, pool_pre_ping=True)
        if self.engine.dialect.name != "postgresql":
            raise ValueError("the migration ledger requires PostgreSQL")
        self.env = env

    def upgrade(self):
        with self.engine.begin() as conn:
            conn.execute(text("SELECT pg_advisory_xact_lock(3648821)"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
            )
            config.attributes["connection"] = conn
            command.upgrade(config, "head")

    @contextmanager
    def lock(self, key: str):
        # A dedicated transaction holds the advisory lock across attempt commits.
        with self.engine.begin() as conn:
            locked = conn.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": self.env + "/" + key},
            )
            yield conn if locked else None

    def observe(self, repo: str, branch: str, sha: str, revisions) -> str | None:
        with self.engine.begin() as conn:
            stmt = pg_insert(watch).values(
                env=self.env, repo=repo, branch=branch, observed=sha, last_poll=utcnow()
            )
            conn.execute(stmt.on_conflict_do_nothing())
            row = one(conn, select(watch).where(watch.c.env == self.env).with_for_update())
            if (row["repo"], row["branch"]) != (repo, branch):
                # The original Compose release polled a one-time clone. Only adopt its
                # upstream when the existing cursor belongs to the fetched main history.
                legacy = (self.env, row["repo"], row["branch"], repo, branch) == (
                    "local",
                    "/home/coordinator/catalogs",
                    "main",
                    "https://github.com/amirrosami/catalogs.git",
                    "main",
                )
                if not legacy:
                    raise Conflict("environment already bound to a different Git source")
                revisions(row["enqueued"], sha)
                conn.execute(update(watch).where(watch.c.env == self.env).values(repo=repo))
            conn.execute(
                update(watch).where(watch.c.env == self.env).values(observed=sha, last_poll=utcnow())
            )
            return row["enqueued"]

    def enqueue(self, sha: str, catalog: dict[str, Manifest], issue: str | None = None):
        snapshot = {key: m.model_dump() for key, m in catalog.items()}
        with self.engine.begin() as conn:
            if conn.scalar(
                select(releases.c.id).where(releases.c.env == self.env, releases.c.sha == sha)
            ):
                return
            previous = (
                conn.scalar(
                    select(releases.c.snapshot)
                    .where(releases.c.env == self.env, releases.c.issue.is_(None))
                    .order_by(releases.c.id.desc())
                    .limit(1)
                )
                or {}
            )
            rid = conn.scalar(
                insert(releases)
                .values(env=self.env, sha=sha, snapshot=snapshot, issue=issue)
                .returning(releases.c.id)
            )
            work = [] if issue else self._enqueue_resources(conn, rid, previous, snapshot)
            conn.execute(watch.update().where(watch.c.env == self.env).values(enqueued=sha))

        log.info("release.stored", sha=sha, release=rid, jobs=len(work), valid=issue is None)
        for job, resource, reason, superseded in work:
            log.log(
                logging.WARNING if reason else logging.INFO,
                "job.created",
                sha=sha,
                release=rid,
                job=job,
                resource=resource,
                status="BLOCKED" if reason else "QUEUED",
                reason=reason,
                superseded=superseded,
            )

    def _enqueue_resources(self, conn, rid: int, previous: dict, snapshot: dict):
        work = []
        changed = {
            key for key in previous.keys() | snapshot.keys() if previous.get(key) != snapshot.get(key)
        }
        # A dependency change also invalidates the dependent's old review.
        for key, item in snapshot.items():
            if changed.intersection(item["metadata"]["dependsOn"]):
                changed.add(key)
        for key in sorted(changed):
            item = snapshot.get(key) or previous[key]
            retired = key not in snapshot
            reason = "RETIREMENT_REVIEW" if retired else None
            if any(
                owner != key and old["spec"]["location"] == item["spec"]["location"]
                for owner, old in previous.items()
            ):
                reason = "LOGICAL_OWNERSHIP_CHANGED"
            if key in previous and previous[key]["spec"]["location"] != item["spec"]["location"]:
                reason = "PHYSICAL_BINDING_CHANGED"
            prior = jobs.c.env == self.env, jobs.c.resource == key, jobs.c.release_id < rid
            job = conn.scalar(
                insert(jobs)
                .values(
                    release_id=rid,
                    env=self.env,
                    resource=key,
                    manifest=item,
                    status="BLOCKED" if reason else "QUEUED",
                    reason=reason,
                )
                .returning(jobs.c.id)
            )
            started = select(events.c.job).distinct()
            superseded = conn.execute(
                update(jobs)
                .where(
                    *prior,
                    jobs.c.status.in_(
                        ["QUEUED", "WAITING_APPROVAL", "READY", "BLOCKED", "STALE", "REJECTED"]
                    ),
                    jobs.c.id.not_in(started),
                )
                .values(status="SUPERSEDED", superseded_by=job)
            )

            work.append((job, key, reason, superseded.rowcount))
        return work

    def baseline(self, conn, resource: str):
        return one(
            conn, select(bindings).where(bindings.c.env == self.env, bindings.c.resource == resource)
        )

    def job(self, conn, job: int, lock=False):
        query = (
            select(jobs, releases.c.sha).join(releases).where(jobs.c.env == self.env, jobs.c.id == job)
        )
        row = one(conn, query.with_for_update(of=jobs) if lock else query)
        if not row:
            raise KeyError("unknown work ID")
        return row

    def state(self, conn, job: int, status: str, reason: str | None = None, **values):
        conn.execute(
            jobs.update()
            .where(jobs.c.env == self.env, jobs.c.id == job)
            .values(status=status, reason=reason, **values)
        )

        log.log(
            logging.WARNING if status in {"BLOCKED", "STALE", "RECOVERY_REQUIRED"} else logging.INFO,
            "job.set_status",
            job=job,
            status=status,
        )

    def dependencies_ready(self, conn, row: dict) -> bool:
        for dep in row["manifest"]["metadata"]["dependsOn"]:
            status = conn.scalar(
                select(jobs.c.status)
                .where(
                    jobs.c.env == self.env,
                    jobs.c.resource == dep,
                    jobs.c.release_id <= row["release_id"],
                )
                .order_by(jobs.c.release_id.desc(), jobs.c.id.desc())
                .limit(1)
            )
            if status != "VERIFIED":
                return False
        return True

    def binding_conflict(self, conn, row: dict) -> bool:
        location = row["manifest"]["spec"]["location"]
        # Retirements keep ownership. Uncertain creates also reserve their target.
        owners = conn.execute(
            select(bindings.c.resource, bindings.c.location).where(bindings.c.env == self.env)
        ).all()
        pending = conn.execute(
            select(jobs.c.resource, jobs.c.manifest).where(
                jobs.c.env == self.env, jobs.c.id.in_(select(events.c.job))
            )
        ).all()
        owners.extend((resource, item["spec"]["location"]) for resource, item in pending)
        for resource, bound in owners:
            if resource == row["resource"]:
                if bound != location:
                    return True
            elif overlapping(bound, location):
                return True
        return False

    def verified(self, conn, row: dict, native):
        values = {
            "env": self.env,
            "resource": row["resource"],
            "manifest": row["manifest"],
            "location": row["manifest"]["spec"]["location"],
            "table_id": native.table_id,
            "state": native.model_dump(),
            "sha": row["sha"],
            "verified": utcnow(),
        }
        stmt = pg_insert(bindings).values(**values)
        conn.execute(stmt.on_conflict_do_update(index_elements=["env", "resource"], set_=values))
        log.info(
            "delta.verified",
            job=row["id"],
            resource=row["resource"],
            sha=row["sha"],
            table_id=native.table_id,
        )
        self.state(conn, row["id"], "VERIFIED")

    def replan(self, job: int, sha: str, fingerprint: str, actor: str):
        with self.engine.begin() as conn:
            row = self.job(conn, job, lock=True)
            if (row["sha"], row["digest"]) != (sha, fingerprint) or row["status"] not in {
                "STALE",
                "BLOCKED",
                "REJECTED",
            }:
                raise Conflict("only an unstarted blocked, stale, or rejected plan can be replaced")
            if not fingerprint or conn.scalar(select(events.c.id).where(events.c.job == job).limit(1)):
                raise Conflict("an attempted operation requires recovery")
            new_job = conn.scalar(
                insert(jobs)
                .values(
                    release_id=row["release_id"],
                    env=self.env,
                    resource=row["resource"],
                    manifest=row["manifest"],
                    status="QUEUED",
                )
                .returning(jobs.c.id)
            )
            conn.execute(
                insert(reviews).values(job=job, digest=fingerprint, actor=actor, decision="REPLAN")
            )
            self.state(conn, job, "SUPERSEDED", superseded_by=new_job)

    def review(self, job: int, sha: str, fingerprint: str, actor: str, approve: bool):
        with self.engine.begin() as conn:
            row = self.job(conn, job, lock=True)
            if (row["status"], row["sha"], row["digest"]) != ("WAITING_APPROVAL", sha, fingerprint):
                raise Conflict("plan is obsolete or not awaiting review")
            conn.execute(
                insert(reviews).values(
                    job=job,
                    digest=fingerprint,
                    actor=actor,
                    decision="APPROVE" if approve else "REJECT",
                )
            )
            self.state(conn, job, "READY" if approve else "REJECTED")


def overlapping(a: str, b: str) -> bool:
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")
