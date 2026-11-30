"""Wait for Git reconciliation of the SMS demo and verify its native Delta identity."""

import json
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from deltalake import DeltaTable

from coordinator.catalog import GitCatalog
from coordinator.config import CoordinatorConfig

RESOURCE = "sms.sourcing.demo"


class SmokeTest:
    def __init__(self, config: CoordinatorConfig):
        self.config = config
        self.base_url = f"http://127.0.0.1:{config.port}"
        self.token = config.reviewers()["local"]

    def request(self, path):
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json"}
        with urlopen(Request(self.base_url + path, headers=headers), timeout=5) as response:
            return json.load(response)

    def run(self):
        with TemporaryDirectory() as cache:
            catalog = GitCatalog(self.config.git_remote, self.config.git_branch, Path(cache))
            expected = catalog.snapshot(catalog.fetch())[RESOURCE].spec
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
                native = DeltaTable(expected.location, storage_options=self.config.s3.delta_options())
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
                if fields != [col.model_dump() for col in expected.columns]:
                    time.sleep(1)
                    continue
                names = ", ".join(field["name"] for field in fields)
                print(
                    f"VERIFIED {RESOURCE} at Git {job['sha'][:12]}, Delta version {native.version()}, columns: {names}"
                )
                return
            if status not in {"QUEUED", "READY", "RUNNING"}:
                raise RuntimeError(f"Unexpected job state {status}: {job.get('reason')}")
            time.sleep(1)
        raise TimeoutError("The SMS demo did not reach VERIFIED within 90 seconds")


if __name__ == "__main__":
    SmokeTest(CoordinatorConfig.load(Path(__file__).with_name("config.json"))).run()
