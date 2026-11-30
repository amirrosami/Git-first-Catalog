"""Approve the local SMS demo table creation and verify its native Delta identity."""

import json
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from deltalake import DeltaTable

from coordinator.config import CoordinatorConfig

RESOURCE = "sms.sourcing.demo"


class SmokeTest:
    def __init__(self, config: CoordinatorConfig):
        self.config = config
        self.base_url = f"http://127.0.0.1:{config.port}"
        self.location = config.table_root + "/sms_sourcing_demo"
        self.token = config.reviewers()["local"]

    def request(self, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json"}
        with urlopen(Request(self.base_url + path, data=data, headers=headers), timeout=5) as response:
            return json.load(response)

    def run(self):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                resource = self.request("/resources/" + RESOURCE)
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                time.sleep(1)
                continue
            job = self.request(f"/jobs/{resource['latest_work']['id']}")
            status = job["status"]
            if status == "VERIFIED":
                native = DeltaTable(self.location, storage_options=self.config.s3.delta_options())
                baseline = resource["last_physically_verified"]
                if baseline is None or baseline["sha"] != job["sha"]:
                    time.sleep(1)
                    continue
                if native.metadata().id != baseline["table_id"]:
                    raise RuntimeError(
                        "The native Delta identity differs from the verified ledger entry"
                    )
                fields = json.loads(native.schema().to_json())["fields"]
                if fields != baseline["state"]["managed"]["columns"]:
                    raise RuntimeError("The native Delta schema differs from the verified ledger entry")
                print(f"VERIFIED {RESOURCE} at Git {job['sha'][:12]}, Delta version {native.version()}")
                return
            if status == "WAITING_APPROVAL":
                self.approve_create(job)
            elif status not in {"QUEUED", "READY", "RUNNING"}:
                raise RuntimeError(f"Unexpected job state {status}: {job.get('reason')}")
            time.sleep(1)
        raise TimeoutError("The SMS demo did not reach VERIFIED within 90 seconds")

    def approve_create(self, job):
        plan = job["plan"]
        kinds = [op["kind"] for op in plan["operations"]]
        if (
            plan["env"] != "local"
            or plan["resource"] != RESOURCE
            or plan["location"] != self.location
            or kinds != ["CREATE_TABLE"]
        ):
            raise RuntimeError("This smoke test only reviews creation of the local SMS demo table")
        self.request(
            f"/jobs/{job['id']}/review",
            {
                "env": "local",
                "sha": job["sha"],
                "digest": job["digest"],
                "approve": True,
            },
        )


if __name__ == "__main__":
    SmokeTest(CoordinatorConfig.load(Path(__file__).with_name("config.json"))).run()
