"""Exercise the Git approval path against a real branch, PostgreSQL, and native Delta tables."""

import time

import pytest
from deltalake import DeltaTable, Field
from fastapi.testclient import TestClient
from sqlalchemy import update

from coordinator.api import build_api
from coordinator.catalog import CatalogError
from coordinator.schema import watch


@pytest.mark.parametrize("pilot", ["git"], indirect=True)
def test_running_coordinator_applies_main_and_merged_column(pilot):
    spec = pilot.spec()
    columns = spec["spec"]["columns"]
    columns.append({"name": "message", "type": "string"})
    initial = pilot.commit(spec)
    pilot.service.interval = 0.1
    location = spec["spec"]["location"]

    def wait_verified(sha):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            response = pilot.client.get("/resources/sms")
            if response.is_success:
                baseline = response.json()["last_physically_verified"]
                if baseline and baseline["sha"] == sha:
                    return
            time.sleep(0.05)
        pytest.fail(f"Git revision {sha} was not physically verified")

    def wait_for_background_poll():
        previous = pilot.service.last_success["git"]
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if pilot.service.last_success["git"] != previous:
                return
            time.sleep(0.02)
        pytest.fail("service did not poll Git again")

    # Opening the service starts its normal application lifespan, as in the container.
    with TestClient(build_api(pilot.service)):
        wait_verified(initial)
        native = DeltaTable(location)
        assert native.version() == 0
        table_id = native.metadata().id
        pilot.git("switch", "-qc", "propose-column")
        columns.append({"name": "ingest_source", "type": "string", "nullable": True})
        proposal = pilot.commit(spec)
        wait_for_background_poll()
        assert [r["sha"] for r in pilot.client.get("/releases").json()] == [initial]
        pilot.git("switch", "-q", "main")
        pilot.git("merge", "--no-ff", "-m", "Merge ingest_source", proposal)
        merged = pilot.git("rev-parse", "main")
        wait_verified(merged)
        job = pilot.job()
        detail = pilot.client.get(f"/jobs/{job['id']}").json()
        assert [op["kind"] for op in detail["plan"]["operations"]] == ["ADD_COLUMN"]
        assert [(r["actor"], r["digest"]) for r in detail["reviews"]] == [
            ("git:" + merged, job["digest"])
        ]
        wait_for_background_poll()
        native = DeltaTable(location)
        assert native.version() == 1
        assert native.metadata().id == table_id
        assert [(f.name, f.nullable) for f in native.schema().fields][-1] == ("ingest_source", True)
        assert pilot.job()["id"] == job["id"]


def test_poll_loads_only_changed_manifest_blobs(pilot, monkeypatch):
    sms, calls = pilot.spec(), pilot.spec("calls")
    pilot.commit(sms, calls)
    git = pilot.service.catalog
    commands = []
    run = git.run

    def record(*args):
        commands.append(args)
        return run(*args)

    monkeypatch.setattr(git, "run", record)
    pilot.service.poll()
    assert sum(args[0] == "cat-file" for args in commands) == 2

    commands.clear()
    pilot.service.poll()
    assert any(args[0] == "fetch" for args in commands)
    assert not any(args[0] in {"ls-tree", "cat-file"} for args in commands)

    commands.clear()
    sms["spec"]["columns"].append({"name": "ingest_source", "type": "string"})
    pilot.commit(sms)
    pilot.service.poll()
    changed_blob = pilot.git("rev-parse", "HEAD:catalogs/delta/sms.yaml")
    assert [args for args in commands if args[0] == "cat-file"] == [("cat-file", "blob", changed_blob)]
    release = pilot.client.get("/releases").json()[0]
    assert [
        job["resource"] for job in pilot.client.get(f"/releases/{release['id']}").json()["jobs"]
    ] == ["sms"]


@pytest.mark.parametrize("pilot", ["git"], indirect=True)
def test_poll_detects_physical_change_without_git_commit(pilot):
    spec = pilot.spec()
    sha = pilot.commit(spec)
    pilot.tick()
    pilot.service.execute()
    native = DeltaTable(spec["spec"]["location"])
    native.alter.add_columns([Field("external", "string")])
    pilot.tick()
    blocked = pilot.job()
    assert blocked["status"] == "BLOCKED"
    assert blocked["plan"]["sha"] == sha
    assert "MANAGED_METADATA_DRIFT" in blocked["reason"]
    pilot.tick()
    assert pilot.job()["id"] == blocked["id"]
    assert DeltaTable(spec["spec"]["location"]).version() == 1


def test_upgrade_adopts_old_pending_plan_once(pilot):
    from coordinator.service import Coordinator

    spec = pilot.spec()
    sha = pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    assert job["status"] == "WAITING_APPROVAL"
    service = Coordinator(pilot.service.catalog, pilot.ledger, pilot.service.boundary, {}, True)
    service.execute()
    assert pilot.job()["status"] == "WAITING_APPROVAL"
    service.poll()
    service.execute()
    assert pilot.job()["id"] == job["id"]
    assert pilot.job()["status"] == "VERIFIED"
    assert pilot.client.get(f"/jobs/{job['id']}").json()["reviews"][0]["actor"] == "git:" + sha


def test_compose_source_upgrade_validates_existing_history(pilot):
    repo = "https://github.com/amirrosami/catalogs.git"
    original = pilot.commit(pilot.spec())
    pilot.tick()
    catalog = pilot.service.catalog
    # Move just this disposable watcher into the legacy Compose binding.
    with pilot.ledger.engine.begin() as conn:
        conn.execute(
            update(watch)
            .where(watch.c.env == pilot.env)
            .values(env="local", repo="/home/coordinator/catalogs")
        )
    pilot.ledger.env = "local"
    try:
        pilot.git("switch", "--orphan", "unrelated")
        unrelated = pilot.commit()
        catalog.run("fetch", str(pilot.repo), "unrelated")
        with pytest.raises(CatalogError, match="diverged"):
            pilot.ledger.observe(repo, "main", unrelated, catalog.revisions)
        pilot.git("switch", "main")
        current = pilot.commit()
        catalog.fetch()
        assert pilot.ledger.observe(repo, "main", current, catalog.revisions) == original
        with pilot.ledger.engine.connect() as conn:
            assert (
                conn.scalar(
                    watch.select().with_only_columns(watch.c.repo).where(watch.c.env == "local")
                )
                == repo
            )
    finally:
        with pilot.ledger.engine.begin() as conn:
            conn.execute(update(watch).where(watch.c.env == "local").values(env=pilot.env))
