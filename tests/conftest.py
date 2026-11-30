"""Provide a fresh Git repository, real PostgreSQL ledger, and native Delta storage per test."""

import os
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from fastapi.testclient import TestClient
from sqlalchemy import select

from coordinator.api import build_api
from coordinator.catalog import GitCatalog
from coordinator.delta import StorageBoundary
from coordinator.ledger import Ledger
from coordinator.schema import jobs
from coordinator.service import Coordinator


@pytest.fixture(scope="session")
def db_url(tmp_path_factory):
    if os.getenv("TEST_DATABASE_URL"):
        yield os.environ["TEST_DATABASE_URL"]
        return
    from pgserver import get_server

    pg = get_server(tmp_path_factory.mktemp("pg"))
    try:
        yield pg.get_uri().replace("postgresql://", "postgresql+psycopg://")
    finally:
        pg.cleanup()


class Pilot:
    def __init__(self, tmp: Path, url: str, approval_mode: str = "manual"):
        self.repo = tmp / "repo"
        self.repo.mkdir()
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        self.folder = self.repo / "catalogs" / "delta"
        self.folder.mkdir(parents=True)
        self.root = tmp / "tables"
        self.root.mkdir()
        self.env = uuid4().hex
        self.ledger = Ledger(url, self.env)
        self.ledger.upgrade()
        self.service = Coordinator(
            GitCatalog(str(self.repo), "main", tmp / "cache"),
            self.ledger,
            StorageBoundary(str(self.root)),
            {"tester": "test-token"},
            True,
            approval_mode=approval_mode,
        )
        self.client = TestClient(build_api(self.service, background=False))
        self.client.headers.update({"Authorization": "Bearer test-token"})

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], text=True).strip()

    def spec(self, resource="sms"):
        return {
            "apiVersion": "platform.example.io/v1",
            "kind": "DeltaTable",
            "metadata": {
                "id": resource,
                "catalog": "lakehouse",
                "namespace": "silver",
                "name": resource,
            },
            "spec": {
                "location": str(self.root / resource),
                "columns": [{"name": "id", "type": "long", "nullable": False}],
            },
        }

    def commit(self, *specs):
        for spec in specs:
            path = self.folder / (spec["metadata"]["id"] + ".yaml")
            path.write_text(yaml.safe_dump(spec))
        self.git("add", ".")
        self.git("commit", "-qm", "edit catalog", "--allow-empty")
        return self.git("rev-parse", "HEAD")

    def tick(self):
        self.service.poll()
        self.service.worker.tick()

    def job(self, resource="sms"):
        with self.ledger.engine.connect() as conn:
            return dict(
                conn.execute(
                    select(jobs)
                    .where(jobs.c.env == self.env, jobs.c.resource == resource)
                    .order_by(jobs.c.id.desc())
                    .limit(1)
                )
                .mappings()
                .one()
            )

    def decide(self, job=None, approve=True):
        job = job or self.job()
        return self.client.post(
            f"/jobs/{job['id']}/review",
            json={
                "env": self.env,
                "sha": job["plan"]["sha"],
                "digest": job["digest"],
                "approve": approve,
            },
        )

    def bootstrap(self):
        spec = self.spec()
        self.commit(spec)
        self.tick()
        assert self.decide().status_code == 200
        self.service.worker.tick()
        assert self.job()["status"] == "VERIFIED"
        return spec


@pytest.fixture
def pilot(tmp_path, db_url, request):
    sample = Pilot(tmp_path, db_url, getattr(request, "param", "manual"))
    try:
        yield sample
    finally:
        sample.client.close()
        sample.ledger.engine.dispose()
