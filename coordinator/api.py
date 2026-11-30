"""Expose authenticated plans, release status, decisions, and recovery evidence."""

import secrets
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select, text

from .activity import ActivityLog, activity_context
from .ledger import Conflict, one
from .schema import bindings, events, jobs, releases, reviews, watch
from .service import Coordinator

log = ActivityLog(__name__)


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    env: str
    sha: str
    digest: str


class Review(Decision):
    approve: bool


class Recovery(Decision):
    writer_quiescent: bool = False


def build_api(service: Coordinator, background: bool = True) -> FastAPI:
    ledger = service.ledger

    @asynccontextmanager
    async def lifespan(app):
        if background:
            service.start()
        try:
            yield
        finally:
            if background:
                service.close()

    app = FastAPI(title="Git catalog migration coordinator", lifespan=lifespan)

    def actor(authorization: str = Header(default="")):
        for name, token in service.reviewers.items():
            if secrets.compare_digest(authorization.encode(), ("Bearer " + token).encode()):
                return name
        raise HTTPException(
            401, "valid reviewer bearer token required", headers={"WWW-Authenticate": "Bearer"}
        )

    reviewer = Depends(actor)

    def decision_action(body, method, job, *args):
        with activity_context(env=ledger.env, job=job, action=method.__name__):
            if body.env != ledger.env:
                log.warning("operator.denied", reason="environment_mismatch")
                raise HTTPException(409, "target environment mismatch")
            try:
                method(job, body.sha, body.digest, *args)
            except Conflict as exc:
                log.warning("operator.denied", reason="conflict")
                raise HTTPException(409, str(exc)) from exc
            except KeyError as exc:
                log.warning("operator.denied", reason="unknown_job")
                raise HTTPException(404, "unknown job") from exc
            log.info("operator.accepted", sha=body.sha)
            return {"accepted": True, "job": job}

    @app.get("/health/live")
    def live():
        return {"live": True}

    @app.get("/health/ready")
    def ready():
        if service.loop_errors or (background and not all(service.last_success.values())):
            raise HTTPException(
                503, {"loops": service.loop_errors, "last_success": service.last_success}
            )
        with ledger.engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"ready": True, "writes_enabled": service.worker.writable}

    @app.get("/releases")
    def list_releases(before: int | None = None, limit: int = Query(50, ge=1, le=200), user=reviewer):
        with ledger.engine.connect() as conn:
            query = select(releases.c.id, releases.c.sha, releases.c.issue, releases.c.created).where(
                releases.c.env == ledger.env
            )
            if before:
                query = query.where(releases.c.id < before)
            return conn.execute(query.order_by(releases.c.id.desc()).limit(limit)).mappings().all()

    @app.get("/releases/{rid}")
    def release(rid: int, user=reviewer):
        with ledger.engine.connect() as conn:
            item = one(
                conn,
                select(releases.c.sha, releases.c.issue).where(
                    releases.c.id == rid, releases.c.env == ledger.env
                ),
            )
            if not item:
                raise HTTPException(404)
            rows = (
                conn.execute(
                    select(jobs.c.id, jobs.c.resource, jobs.c.status, jobs.c.reason, jobs.c.digest)
                    .where(jobs.c.release_id == rid)
                    .order_by(jobs.c.id)
                )
                .mappings()
                .all()
            )
            latest = {r["resource"]: r for r in rows}
            return {
                **item,
                "jobs": rows,
                "scope": "physical migration",
                "physical_verified": not item["issue"]
                and all(row["status"] == "VERIFIED" for row in latest.values()),
            }

    @app.get("/jobs/{job}")
    def detail(job: int, user=reviewer):
        with ledger.engine.connect() as conn:
            try:
                item = ledger.job(conn, job)
            except KeyError as exc:
                raise HTTPException(404) from exc
            item["events"] = (
                conn.execute(select(events).where(events.c.job == job).order_by(events.c.id))
                .mappings()
                .all()
            )
            item["reviews"] = (
                conn.execute(select(reviews).where(reviews.c.job == job).order_by(reviews.c.id))
                .mappings()
                .all()
            )
            return item

    @app.get("/resources/{resource}")
    def resource(resource: str, user=reviewer):
        with ledger.engine.connect() as conn:
            verified = ledger.baseline(conn, resource)
            latest = one(
                conn,
                select(jobs.c.id, jobs.c.status, jobs.c.reason)
                .where(jobs.c.env == ledger.env, jobs.c.resource == resource)
                .order_by(jobs.c.id.desc())
                .limit(1),
            )
            if not latest:
                raise HTTPException(404)
            return {"latest_work": latest, "last_physically_verified": verified}

    @app.post("/jobs/{job}/review")
    def review(job: int, body: Review, user=reviewer):
        return decision_action(body, ledger.review, job, user, body.approve)

    @app.post("/jobs/{job}/recover")
    def recover(job: int, body: Recovery, user=reviewer):
        return decision_action(body, service.worker.recover, job, user, body.writer_quiescent)

    @app.post("/jobs/{job}/replan")
    def replan(job: int, body: Decision, user=reviewer):
        return decision_action(body, ledger.replan, job, user)

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics(user=reviewer):
        with ledger.engine.connect() as conn:
            counts = conn.execute(
                select(jobs.c.status, func.count())
                .where(jobs.c.env == ledger.env)
                .group_by(jobs.c.status)
            )
            lines = [f'coordinator_work{{status="{status}"}} {count}' for status, count in counts]
            cursor = one(conn, select(watch).where(watch.c.env == ledger.env))
            now = datetime.now(UTC)
            for label, value in (
                (
                    "oldest_queue",
                    conn.scalar(
                        select(func.min(jobs.c.created)).where(
                            jobs.c.env == ledger.env, jobs.c.status == "QUEUED"
                        )
                    ),
                ),
                ("git_poll", cursor and cursor["last_poll"]),
                (
                    "last_verification",
                    conn.scalar(
                        select(func.max(bindings.c.verified)).where(bindings.c.env == ledger.env)
                    ),
                ),
            ):
                if value:
                    lines.append(f"coordinator_{label}_age_seconds {(now - value).total_seconds():.3f}")
            return "\n".join(lines) + "\n"

    return app
