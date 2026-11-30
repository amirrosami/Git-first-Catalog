"""Exercise approvals, real Delta effects, recovery, Git ordering, and resource safety."""

import os
import subprocess
import sys

import pyarrow as pa
import pytest
from deltalake import DeltaTable, Field, write_deltalake

from coordinator.catalog import CatalogError
from coordinator.delta import DeltaMigrator
from coordinator.models import Manifest


def add_field(spec, name="status"):
    spec["spec"]["columns"].append({"name": name, "type": "string", "nullable": True})


def test_create_review_and_idempotent_poll(pilot):
    spec = pilot.bootstrap()
    assert DeltaTable(spec["spec"]["location"]).version() == 0
    for _ in range(2):
        pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    assert pilot.client.get("/resources/sms").json()["last_physically_verified"]["table_id"]
    assert pilot.client.get("/releases", headers={"Authorization": ""}).status_code == 401
    assert "VERIFIED" in pilot.client.get("/metrics").text


def test_stale_plan_and_drift(pilot):
    spec = pilot.bootstrap()
    add_field(spec)
    pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    assert pilot.decide(job).status_code == 200
    dt = DeltaTable(spec["spec"]["location"])
    dt.alter.add_columns([Field("external", "string")])
    pilot.service.worker.tick()
    assert pilot.job()["status"] == "STALE"
    response = pilot.client.post(
        f"/jobs/{job['id']}/replan",
        json={"env": pilot.env, "sha": job["plan"]["sha"], "digest": job["digest"]},
    )
    assert response.status_code == 200
    pilot.service.worker.tick()
    assert "MANAGED_METADATA_DRIFT" in pilot.job()["reason"]
    assert DeltaTable(spec["spec"]["location"]).version() == 1


def test_unsupported_cdf_blocks_combined_plan(pilot):
    spec = pilot.bootstrap()
    add_field(spec)
    spec["spec"]["properties"] = {"delta.enableChangeDataFeed": "true"}
    pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    assert [o["kind"] for o in job["plan"]["operations"]] == ["ADD_COLUMN", "SET_TABLE_PROPERTY"]
    assert "UNQUALIFIED_PROPERTY" in job["reason"]
    assert pilot.decide(job).status_code == 409
    assert DeltaTable(spec["spec"]["location"]).version() == 0


def test_kill_process_after_native_commit_then_resume(pilot):
    spec = pilot.bootstrap()
    add_field(spec)
    spec["spec"]["properties"] = {"delta.logRetentionDuration": "interval 45 days"}
    pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    assert pilot.decide(job).status_code == 200
    # A separate process exits inside the native adapter, before ledger verification.
    script = """
import os
from coordinator.delta import DeltaMigrator, StorageBoundary
from coordinator.ledger import Ledger
from coordinator.worker import ExecutionWorker

class CrashAfterCommit(DeltaMigrator):
    def apply(self, *args):
        super().apply(*args)
        os._exit(71)

db = Ledger(os.environ["PILOT_DB"], os.environ["PILOT_ENV"])
adapter = CrashAfterCommit(StorageBoundary(os.environ["PILOT_ROOT"]))
ExecutionWorker(db, {("platform.example.io/v1", "DeltaTable"): adapter}, True).tick()
"""
    url = pilot.ledger.engine.url.render_as_string(hide_password=False)
    process = subprocess.run(
        [sys.executable, "-c", script],
        timeout=30,
        check=False,
        env={**os.environ, "PILOT_DB": url, "PILOT_ENV": pilot.env, "PILOT_ROOT": str(pilot.root)},
    )
    assert process.returncode == 71
    assert DeltaTable(spec["spec"]["location"]).version() == 1
    pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    details = pilot.client.get(f"/jobs/{job['id']}").json()
    assert [e["state"] for e in details["events"]] == ["STARTED", "VERIFIED", "STARTED", "VERIFIED"]
    assert DeltaTable(spec["spec"]["location"]).version() == 2


def test_later_commit_supersedes_pending_review(pilot):
    spec = pilot.spec()
    pilot.commit(spec)
    pilot.tick()
    old = pilot.job()
    add_field(spec)
    pilot.commit(spec)
    pilot.tick()
    assert pilot.decide(old).status_code == 409
    assert pilot.client.get(f"/jobs/{old['id']}").json()["superseded_by"] == pilot.job()["id"]


def test_dependency_waits_and_retirement_preserves_data(pilot):
    a, b = pilot.spec("parent"), pilot.spec("child")
    b["metadata"]["dependsOn"] = ["parent"]
    pilot.commit(a, b)
    pilot.tick()
    assert pilot.job("child")["status"] == "QUEUED"
    assert pilot.decide(pilot.job("parent")).status_code == 200
    pilot.service.worker.tick()
    pilot.service.worker.tick()
    assert pilot.job("child")["status"] == "WAITING_APPROVAL"
    (pilot.folder / "child.yaml").unlink()
    (pilot.folder / "parent.yaml").unlink()
    pilot.commit()
    pilot.tick()
    assert pilot.job("parent")["reason"] == "RETIREMENT_REVIEW"
    assert DeltaTable(a["spec"]["location"]).version() == 0


def test_native_inspection_occupied_denied_and_noop(pilot, tmp_path):
    spec = pilot.bootstrap()
    location = spec["spec"]["location"]
    adapter = DeltaMigrator(pilot.service.boundary)
    m = Manifest.model_validate(spec)
    first = adapter.plan("test", "a", m, None)
    assert not first.operations and not first.reasons
    assert first.fingerprint == adapter.plan("test", "a", m, None).fingerprint
    occupied = pilot.root / "ordinary"
    occupied.mkdir()
    (occupied / "data.txt").write_text("occupied")
    assert adapter.inspect(str(occupied)).status == "OCCUPIED"
    assert adapter.inspect(str(tmp_path / "outside")).status == "INACCESSIBLE"
    assert adapter.inspect(location).status == "EXISTS"


def test_data_append_preserves_metadata_plan(pilot):
    spec = pilot.bootstrap()
    add_field(spec)
    pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    location = spec["spec"]["location"]
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    write_deltalake(location, pa.Table.from_pylist([{"id": 1}], schema=schema), mode="append")
    assert pilot.decide(job).status_code == 200
    pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    assert DeltaTable(location).version() == 2


def test_invalid_catalog_recorded_then_corrected(pilot):
    a, b = pilot.spec(), pilot.spec("duplicate")
    b["spec"]["location"] = a["spec"]["location"]
    pilot.commit(a, b)
    pilot.tick()
    rid = pilot.client.get("/releases").json()[0]["id"]
    assert "overlapping" in pilot.client.get(f"/releases/{rid}").json()["issue"]
    (pilot.folder / "duplicate.yaml").unlink()
    pilot.commit(a)
    pilot.tick()
    assert pilot.job()["status"] == "WAITING_APPROVAL"


def test_history_divergence_and_intermediate_revisions(pilot):
    a = pilot.spec()
    base = pilot.commit(a)
    pilot.tick()
    add_field(a)
    intermediate = pilot.commit(a)
    add_field(a, "next")
    final = pilot.commit(a)
    pilot.tick()
    assert [r["sha"] for r in pilot.client.get("/releases").json()] == [final, intermediate, base]
    pilot.git("reset", "--hard", base)
    pilot.commit()
    with pytest.raises(CatalogError, match="diverged"):
        pilot.service.poll()


def test_unknown_result_needs_native_evidence_before_retry(pilot, monkeypatch):
    spec = pilot.spec()
    pilot.commit(spec)
    pilot.tick()
    job = pilot.job()
    adapter = next(iter(pilot.service.worker.registry.values()))
    native_apply = adapter.apply

    def timeout(*args):
        raise TimeoutError("simulated transport loss")

    monkeypatch.setattr(adapter, "apply", timeout)
    assert pilot.decide(job).status_code == 200
    pilot.tick()
    assert pilot.job()["status"] == "RECOVERY_REQUIRED"
    body = {"env": pilot.env, "sha": job["plan"]["sha"], "digest": job["digest"]}
    url = f"/jobs/{job['id']}/recover"
    assert pilot.client.post(url, json=body).status_code == 409
    monkeypatch.setattr(adapter, "apply", native_apply)
    assert pilot.client.post(url, json={**body, "writer_quiescent": True}).status_code == 200
    pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    assert DeltaTable(spec["spec"]["location"]).version() == 0


def test_worker_lock_and_disabled_writes(pilot):
    pilot.commit(pilot.spec())
    pilot.tick()
    assert pilot.decide().status_code == 200
    with pilot.ledger.lock("worker"):
        pilot.service.worker.tick()
    assert pilot.job()["status"] == "READY"
    pilot.service.worker.writable = False
    pilot.tick()
    assert pilot.job()["status"] == "READY"
    assert not (pilot.root / "sms").exists()


def test_rename_manifest_and_change_ownership(pilot):
    spec = pilot.bootstrap()
    (pilot.folder / "sms.yaml").rename(pilot.folder / "moved.yaml")
    pilot.commit()
    pilot.tick()
    assert pilot.client.get("/releases").json()[0]["issue"] is None
    assert pilot.job()["status"] == "VERIFIED"
    (pilot.folder / "moved.yaml").unlink()
    spec["metadata"]["id"] = "replacement"
    pilot.commit(spec)
    pilot.tick()
    assert pilot.job("replacement")["reason"] == "LOGICAL_OWNERSHIP_CHANGED"


def test_invalid_dependencies_and_duplicate_yaml_keys(pilot):
    a, b = pilot.spec("a"), pilot.spec("b")
    a["metadata"]["dependsOn"] = ["b"]
    b["metadata"]["dependsOn"] = ["a"]
    pilot.commit(a, b)
    pilot.tick()
    assert "cycle" in pilot.client.get("/releases").json()[0]["issue"]
    (pilot.folder / "a.yaml").write_text("kind: DeltaTable\nkind: DeltaTable\n")
    pilot.commit()
    pilot.tick()
    assert "invalid" in pilot.client.get("/releases").json()[0]["issue"]


def test_baseline_matching_noop_and_unsupported_rename(pilot):
    spec = pilot.bootstrap()
    location = spec["spec"]["location"]
    add_field(spec)
    DeltaTable(location).alter.add_columns([Field("status", "string")])
    pilot.commit(spec)
    pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    assert pilot.job()["plan"]["operations"] == []
    spec["spec"]["columns"][-1]["name"] = "new_status"
    pilot.commit(spec)
    pilot.tick()
    assert "RENAME" in pilot.job()["reason"]
    assert DeltaTable(location).version() == 1
