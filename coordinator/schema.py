"""Define PostgreSQL tables for Git intake, approval, and migration evidence."""

from datetime import UTC, datetime

from sqlalchemy import (
    JSON,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
)


def utcnow():
    return datetime.now(UTC)


schema = MetaData()
watch = Table(
    "git_watch",
    schema,
    Column("env", String, primary_key=True),
    Column("repo", String, nullable=False),
    Column("branch", String, nullable=False),
    Column("observed", String),
    Column("enqueued", String),
    Column("last_poll", DateTime(timezone=True)),
)
releases = Table(
    "releases",
    schema,
    Column("id", Integer, primary_key=True),
    Column("env", String, nullable=False),
    Column("sha", String, nullable=False),
    Column("snapshot", JSON, nullable=False),
    Column("issue", String),
    Column("created", DateTime(timezone=True), default=utcnow),
    UniqueConstraint("env", "sha"),
)
jobs = Table(
    "resource_work",
    schema,
    Column("id", Integer, primary_key=True),
    Column("release_id", ForeignKey("releases.id"), nullable=False),
    Column("env", String, nullable=False),
    Column("resource", String, nullable=False, index=True),
    Column("manifest", JSON, nullable=False),
    Column("status", String, nullable=False, index=True),
    Column("reason", String),
    Column("plan", JSON),
    Column("digest", String),
    Column("superseded_by", Integer),
    Column("created", DateTime(timezone=True), default=utcnow),
)
reviews = Table(
    "plan_reviews",
    schema,
    Column("id", Integer, primary_key=True),
    Column("job", ForeignKey("resource_work.id"), nullable=False),
    Column("digest", String, nullable=False),
    Column("actor", String, nullable=False),
    Column("decision", String, nullable=False),
    Column("created", DateTime(timezone=True), default=utcnow),
)
events = Table(
    "operation_events",
    schema,
    Column("id", Integer, primary_key=True),
    Column("job", ForeignKey("resource_work.id"), nullable=False, index=True),
    Column("step", Integer, nullable=False),
    Column("attempt", String, nullable=False),
    Column("state", String, nullable=False),
    Column("detail", String),
    Column("created", DateTime(timezone=True), default=utcnow),
)
bindings = Table(
    "verified_resources",
    schema,
    Column("env", String, primary_key=True),
    Column("resource", String, primary_key=True),
    Column("location", String, nullable=False),
    Column("table_id", String, nullable=False),
    Column("state", JSON, nullable=False),
    Column("manifest", JSON, nullable=False),
    Column("sha", String, nullable=False),
    Column("verified", DateTime(timezone=True), default=utcnow),
    UniqueConstraint("env", "location"),
)
