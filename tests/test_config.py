"""Cover JSON validation, mounted credentials, and the pod's actual service entry point."""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from coordinator.config import CoordinatorConfig

SAMPLE = Path(__file__).resolve().parents[1] / "deploy" / "config.json"


def test_staging_json_loads():
    config = CoordinatorConfig.load(SAMPLE)
    assert config.git_branch == "main"
    assert config.writes_enabled is True
    assert config.approval_mode == "git"


@pytest.mark.parametrize(
    "edits", [{"writes_enabled": "true"}, {"poll_seconds": -1}, {"git_brnch": "main"}]
)
def test_invalid_config_reports_field(tmp_path, edits):
    path = tmp_path / "config.json"
    path.write_text(json.dumps(json.loads(SAMPLE.read_text()) | edits))
    with pytest.raises(ValueError, match=next(iter(edits))):
        CoordinatorConfig.load(path)


def test_secret_reference_and_invalid_token_redaction(tmp_path):
    path = tmp_path / "config.json"
    data = json.loads(SAMPLE.read_text()) | {"reviewer_tokens_file": "reviewers.json"}
    path.write_text(json.dumps(data))
    config = CoordinatorConfig.load(path)
    with pytest.raises(ValueError, match="Cannot read credential file"):
        config.reviewers()
    config.reviewer_tokens_file.write_text('{"alice":"short-test-value"}')
    with pytest.raises(ValueError, match="distinct token") as error:
        config.reviewers()
    assert "short-test-value" not in str(error.value)


def test_service_starts_from_json(pilot, tmp_path):
    pilot.commit(pilot.spec())
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    token = "isolated-test-reviewer-token"
    (tmp_path / "reviewers.json").write_text(json.dumps({"test": token}))
    (tmp_path / "db-url").write_text(pilot.ledger.engine.url.render_as_string(hide_password=False))
    data = json.loads(SAMPLE.read_text()) | {
        "git_remote": str(pilot.repo),
        "git_cache": "json-cache",
        "environment": pilot.env,
        "table_root": str(pilot.root),
        "poll_seconds": 0.1,
        "writes_enabled": False,
        "port": port,
        "database_url_file": "db-url",
        "reviewer_tokens_file": "reviewers.json",
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(data))
    process = subprocess.Popen(
        [sys.executable, "-m", "coordinator", "serve", "--config", str(path)],
        env={**os.environ, "WRITES_ENABLED": "true"},
    )
    try:
        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}",
            trust_env=False,
            headers={"Authorization": f"Bearer {token}"},
        ) as client:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                assert process.poll() is None, "coordinator exited during startup"
                try:
                    ready = client.get("/health/ready")
                    if ready.is_success and client.get("/resources/sms").is_success:
                        assert ready.json()["writes_enabled"] is False
                        assert client.get("/releases").json()[0]["sha"] == pilot.git(
                            "rev-parse", "HEAD"
                        )
                        return
                except httpx.ConnectError:
                    pass
                time.sleep(0.1)
            pytest.fail("coordinator did not process the catalog using config.json")
    finally:
        process.terminate()
        process.wait(timeout=15)
