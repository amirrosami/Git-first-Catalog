"""Inspect and alter native Delta tables inside the configured staging prefix."""

import json
import os
import re
from pathlib import Path
from typing import Protocol
from urllib.parse import urlparse

import boto3
from deltalake import CommitProperties, DeltaTable, Schema
from deltalake.exceptions import DeltaProtocolError, TableNotFoundError

from .activity import ActivityLog
from .config import S3Config
from .models import Manifest, Operation, Plan, PropertyPolicy, Snapshot
from .planner import DeltaPlanner
from .spark_ddl import SparkDeltaDDL

log = ActivityLog(__name__)


class Migrator(Protocol):
    @property
    def capability_version(self) -> str: ...
    def can_execute(self, executor: str) -> bool: ...
    def inspect(self, location: str) -> Snapshot: ...
    def plan(self, env: str, sha: str, manifest: Manifest, baseline: dict | None) -> Plan: ...
    def apply(self, plan: Plan, op: Operation, attempt: str, table_id: str | None) -> None: ...
    def has_commit(self, location: str, attempt: str) -> bool: ...


class StorageBoundary:
    def __init__(self, root: str, s3: S3Config | None = None):
        self.s3 = s3 or S3Config()
        self.root = self.canonical(root.rstrip("/"))

    @staticmethod
    def canonical(value: str) -> str:
        if value.startswith("s3://"):
            uri = urlparse(value)
            if not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", uri.netloc) or uri.query or uri.fragment:
                raise ValueError("invalid S3 location")
            parts = uri.path.lstrip("/").split("/") if uri.path else []
            if uri.path.startswith("//") or any(
                not re.fullmatch(r"[A-Za-z0-9_.=-]+", p) or p in {".", ".."} for p in parts
            ):
                raise ValueError("invalid S3 prefix")
            return "s3://" + uri.netloc + uri.path
        path = Path(value)
        if not path.is_absolute() or str(path.resolve()) != value:
            raise ValueError("local table paths must be absolute, canonical, and symlink-free")
        return value

    def check(self, location: str):
        if not self.canonical(location).startswith(self.root + "/"):
            raise ValueError("table is outside the approved prefix")

    def validate_catalog(self, catalog: dict[str, Manifest]):
        paths = set()
        for manifest in catalog.values():
            path = manifest.spec.location
            self.check(path)
            if path in paths:
                raise ValueError("overlapping physical table locations")
            paths.add(path)
        # Component boundaries matter: /sms/child overlaps /sms, while /sms2 does not.
        for path in paths:
            parent = path.rsplit("/", 1)[0]
            while len(parent) > len(self.root):
                if parent in paths:
                    raise ValueError("overlapping physical table locations")
                parent = parent.rsplit("/", 1)[0]

    def occupied(self, location: str) -> bool:
        if location.startswith("s3://"):
            uri = urlparse(location)
            client = boto3.client(
                "s3",
                endpoint_url=self.s3.endpoint_url or os.environ.get("AWS_ENDPOINT_URL"),
                region_name=self.s3.region,
            )
            result = client.list_objects_v2(Bucket=uri.netloc, Prefix=uri.path[1:] + "/", MaxKeys=1)
            return bool(result["KeyCount"])
        path = Path(location)
        return path.exists() and (not path.is_dir() or next(path.iterdir(), None) is not None)


class DeltaMigrator:
    def __init__(self, boundary: StorageBoundary, spark_url: str | None = None):
        self.boundary = boundary
        self.spark = SparkDeltaDDL(spark_url) if spark_url else None
        self.planner = DeltaPlanner(self.spark is not None)
        self.storage_options = boundary.s3.delta_options()

    @property
    def capability_version(self):
        return self.planner.capability_version

    def can_execute(self, executor: str) -> bool:
        return executor == "DELTA_RS" or (executor == "SPARK_SQL" and self.spark is not None)

    def inspect(self, location: str) -> Snapshot:
        log.debug("delta.inspecting")
        try:
            self.boundary.check(location)
            try:
                return self.observe(DeltaTable(location, storage_options=self.storage_options))
            except TableNotFoundError:
                if self.boundary.occupied(location):
                    return Snapshot(status="OCCUPIED", reason="location contains objects")
                return Snapshot(status="MISSING")
        except DeltaProtocolError:
            log.warning("delta.unsupported_protocol")
            return Snapshot(status="UNSUPPORTED", reason="unsupported native protocol")
        except Exception as exc:  # noqa: BLE001 - unclassified storage failures must block create
            log.warning("delta.inaccessible", error=type(exc).__name__)
            return Snapshot(status="INACCESSIBLE", reason=type(exc).__name__)

    @staticmethod
    def observe(table: DeltaTable) -> Snapshot:
        metadata, protocol = table.metadata(), table.protocol()
        features = sorted((protocol.reader_features or []) + (protocol.writer_features or []))
        props = metadata.configuration
        special = {
            k: v for k, v in props.items() if k.startswith("delta.") and k not in PropertyPolicy.owned
        }
        versions = [protocol.min_reader_version, protocol.min_writer_version]
        columns = json.loads(table.schema().to_json())["fields"]
        supported = versions == [1, 2] and not features
        if props.get("delta.columnMapping.mode") == "name":
            # Keep physical identities for drift and recovery, separate from user-declared columns.
            identities = {}
            for field in columns:
                metadata_fields = field["metadata"]
                identities[field["name"]] = [
                    metadata_fields.pop("delta.columnMapping.id", None),
                    metadata_fields.pop("delta.columnMapping.physicalName", None),
                ]
            ids = [identity[0] for identity in identities.values()]
            physical = [identity[1] for identity in identities.values()]
            max_id = props.get("delta.columnMapping.maxColumnId", "")
            supported = (
                (
                    versions == [2, 5]
                    and not features
                    or versions == [2, 7]
                    and "columnMapping" in features
                    and set(features) <= {"columnMapping", "invariants", "appendOnly"}
                )
                and all(isinstance(f["type"], str) and not f["metadata"] for f in columns)
                and max_id.isdigit()
                and all(isinstance(i, int) and 0 < i <= int(max_id) for i in ids)
                and all(isinstance(n, str) and n for n in physical)
                and len(set(ids)) == len(set(physical)) == len(columns)
                and set(special) <= {"delta.columnMapping.mode", "delta.columnMapping.maxColumnId"}
                and props.get("delta.enableChangeDataFeed", "false") == "false"
            )
            special["identities"] = identities
        managed = {
            "columns": columns,
            "partitionColumns": metadata.partition_columns,
            "description": metadata.description,
            "properties": {k: v for k, v in props.items() if k in PropertyPolicy.owned},
        }
        return Snapshot(
            status="EXISTS" if supported else "UNSUPPORTED",
            table_id=metadata.id,
            managed=managed,
            protocol=versions,
            features=features,
            special=special,
        )

    def plan(self, env: str, sha: str, manifest: Manifest, baseline: dict | None) -> Plan:
        return self.planner.plan(env, sha, manifest, self.inspect(manifest.spec.location), baseline)

    def has_commit(self, location: str, attempt: str) -> bool:
        self.boundary.check(location)
        return any(
            event.get("coordinatorAttempt") == attempt
            or event.get("userMetadata") == "catalog-coordinator:" + attempt
            for event in DeltaTable(location, storage_options=self.storage_options).history()
        )

    def apply(self, plan: Plan, op: Operation, attempt: str, table_id: str | None):
        self.boundary.check(plan.location)
        commit = CommitProperties(
            custom_metadata={"coordinatorAttempt": attempt, "coordinatorPlan": plan.fingerprint},
            max_commit_retries=0,
        )
        if op.kind == "CREATE_TABLE":
            if self.inspect(plan.location).status != "MISSING":
                raise ValueError("create precondition failed")
            schema = Schema.from_json(
                json.dumps({"type": "struct", "fields": [col.model_dump() for col in op.args.columns]})
            )
            DeltaTable.create(
                plan.location,
                schema,
                mode="error",
                storage_options=self.storage_options,
                partition_by=op.args.partitionColumns,
                configuration=op.args.properties,
                description=op.args.description,
                commit_properties=commit,
            )
            return
        table = DeltaTable(plan.location, storage_options=self.storage_options)
        state = self.observe(table)
        if not matches(plan, state, op.before, table_id):
            raise ValueError("operation precondition failed")
        if plan.executor == "SPARK_SQL":
            if self.spark is None:
                raise ValueError("Spark DDL executor is unavailable")
            self.spark.apply(plan.location, op, attempt, state.table_id)
            return
        if op.kind == "ADD_COLUMN":
            schema = Schema.from_json(json.dumps({"type": "struct", "fields": [op.args.model_dump()]}))
            table.alter.add_columns(schema.fields, commit_properties=commit)
        elif op.kind == "SET_TABLE_PROPERTY":
            table.alter.set_table_properties(op.args, commit_properties=commit)
        else:
            raise ValueError("operation requires Spark DDL")


def matches(plan: Plan, state: Snapshot, expected: dict | None, table_id: str | None) -> bool:
    if expected is None:
        return state.status == "MISSING"
    return (
        state.status == "EXISTS"
        and state.managed == expected
        and (table_id is None or state.table_id == table_id)
        and (
            plan.actual.status == "MISSING"
            or (state.protocol == plan.actual.protocol and state.features == plan.actual.features)
        )
        and mapping_matches(plan, state)
    )


def mapping_matches(plan: Plan, state: Snapshot) -> bool:
    """Prove each surviving or renamed column still points to the same physical data."""
    before = plan.actual.special
    if "identities" not in before:
        return state.special == before
    after = state.special
    if "identities" not in after:
        return False
    generated = {"identities", "delta.columnMapping.maxColumnId"}
    if {k: v for k, v in before.items() if k not in generated} != {
        k: v for k, v in after.items() if k not in generated
    }:
        return False
    renames = {op.args.target: op.args.source for op in plan.operations if op.kind == "RENAME_COLUMN"}
    old_max = int(before["delta.columnMapping.maxColumnId"])
    added_ids = set()
    for name, identity in after["identities"].items():
        old = before["identities"].get(renames.get(name, name))
        if old is None:
            added_ids.add(identity[0])
        elif old != identity:
            return False
    new_max = int(after["delta.columnMapping.maxColumnId"])
    return new_max == old_max + len(added_ids) and all(old_max < i <= new_max for i in added_ids)
