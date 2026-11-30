"""Check poll and migration activity against real Git, PostgreSQL and native Delta operations."""

import json
import logging

import pytest

from coordinator.activity import ActivityFormatter


def entries(caplog):
    return [
        json.loads(ActivityFormatter().format(record))
        for record in caplog.records
        if record.name.startswith("coordinator.")
    ]


@pytest.mark.parametrize("pilot", ["git"], indirect=True)
def test_trace_poll_and_delta_operation(pilot, caplog):
    caplog.set_level(logging.INFO, logger="coordinator")
    spec = pilot.spec()
    pilot.commit(spec)
    pilot.tick()
    pilot.service.execute()
    caplog.clear()

    spec["spec"]["columns"].append({"name": "ingest_source", "type": "string"})
    sha = pilot.commit(spec)
    pilot.tick()
    pilot.service.execute()
    pilot.tick()
    logs = entries(caplog)
    starts = [r for r in logs if r["event"] == "poll.started"]
    finishes = [r for r in logs if r["event"] == "poll.finished"]
    assert len(starts) == len(finishes) == 2
    assert [r["outcome"] for r in finishes] == ["new_revision", "unchanged"]
    assert len({r["poll_id"] for r in starts}) == 2
    assert [r["poll_id"] for r in starts] == [r["poll_id"] for r in finishes]
    assert all(r["duration_ms"] >= 0 for r in finishes)
    created = next(r for r in logs if r["event"] == "job.created")
    assert created["poll_id"] == starts[0]["poll_id"]
    job_logs = [r for r in logs if r.get("job") == created["job"] and r.get("sha") == sha]
    names = [r["event"] for r in job_logs]
    for event in (
        "plan.generated",
        "plan.git_approval",
        "operation.started",
        "operation.verifying",
        "operation.verified",
        "delta.verified",
    ):
        assert event in names
    start = next(r for r in job_logs if r["event"] == "operation.started")
    finish = next(r for r in job_logs if r["event"] == "operation.verified")
    assert start["attempt"] == finish["attempt"]
    assert (start["operation"], start["column"], start["resource"]) == (
        "ADD_COLUMN",
        "ingest_source",
        "sms",
    )
    assert "poll_id" not in start
    assert any(r["event"] == "worker.scanned" and r["pending"] == 0 for r in logs)


def test_poll_failure_is_correlated_and_omits_provider_text(pilot, caplog, monkeypatch):
    caplog.set_level(logging.DEBUG, logger="coordinator")
    secret = "example-secret-never-log"

    def fail():
        raise RuntimeError("https://user:" + secret + "@example.invalid")

    monkeypatch.setattr(pilot.service.catalog, "fetch", fail)
    with pytest.raises(RuntimeError):
        pilot.service.poll()
    start, failure = entries(caplog)
    assert start["poll_id"] == failure["poll_id"]
    assert (failure["event"], failure["level"], failure["error"]) == (
        "poll.failed",
        "ERROR",
        "RuntimeError",
    )
    assert secret not in json.dumps(entries(caplog))
