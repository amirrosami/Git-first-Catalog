"""Verify managed properties and column migrations against Git, PostgreSQL and a Spark Delta reader."""

import os
from uuid import uuid4

import pytest
from deltalake import DeltaTable

from coordinator.config import S3Config
from coordinator.delta import StorageBoundary
from coordinator.service import Coordinator
from coordinator.spark_ddl import identifier


def test_unmapped_drop_blocks_other_operations(pilot):
    spec = pilot.spec()
    spec["spec"]["columns"].append({"name": "test", "type": "string"})
    pilot.commit(spec)
    pilot.tick()
    pilot.decide()
    pilot.service.execute()
    spec["spec"]["columns"].pop()
    spec["spec"]["properties"] = {"delta.logRetentionDuration": "interval 45 days"}
    pilot.commit(spec)
    pilot.tick()
    plan = pilot.job()["plan"]
    assert "COLUMN_MAPPING_REQUIRED:test" in plan["reasons"]
    assert [op["kind"] for op in plan["operations"]] == ["DROP_COLUMN", "SET_TABLE_PROPERTY"]
    assert pilot.job()["status"] == "BLOCKED"
    assert DeltaTable(spec["spec"]["location"]).version() == 0


def test_unset_requires_executor_and_prior_git_ownership(pilot):
    spec = pilot.bootstrap()
    table = DeltaTable(spec["spec"]["location"])
    table.alter.set_table_properties({"delta.logRetentionDuration": "interval 40 days"})
    adapter = next(iter(pilot.service.worker.registry.values()))
    from coordinator.models import Manifest

    manifest = Manifest.model_validate(spec)
    assert adapter.plan("test", "a", manifest, None).operations == []
    spec["spec"]["properties"] = dict(table.metadata().configuration)
    pilot.commit(spec)
    pilot.tick()
    assert pilot.job()["status"] == "VERIFIED"
    del spec["spec"]["properties"]
    pilot.commit(spec)
    pilot.tick()
    plan = pilot.job()["plan"]
    assert plan["operations"][0]["kind"] == "UNSET_TABLE_PROPERTY"
    assert "SPARK_DDL_EXECUTOR_REQUIRED" in plan["reasons"]


def test_external_retention_change_does_not_block_git_column(pilot):
    spec = pilot.bootstrap()
    table = DeltaTable(spec["spec"]["location"])
    table.alter.set_table_properties({"delta.logRetentionDuration": "interval 55 days"})
    spec["spec"]["columns"].append({"name": "source", "type": "string"})
    pilot.commit(spec)
    pilot.tick()
    assert pilot.job()["status"] == "WAITING_APPROVAL"
    assert [op["kind"] for op in pilot.job()["plan"]["operations"]] == ["ADD_COLUMN"]
    pilot.decide()
    pilot.service.execute()
    assert pilot.job()["status"] == "VERIFIED"
    assert DeltaTable(spec["spec"]["location"]).metadata().configuration == {
        "delta.logRetentionDuration": "interval 55 days"
    }


@pytest.mark.skipif(
    not os.getenv("SPARK_CONNECT_TEST_URL"), reason="requires an isolated Spark Delta endpoint"
)
@pytest.mark.parametrize("writer_version", [5, 7])
def test_spark_git_migrations_preserve_rows_and_recover(pilot, writer_version):
    from pyspark.sql.connect.session import SparkSession

    url = os.environ["SPARK_CONNECT_TEST_URL"]
    session = SparkSession.builder.remote(url).create()
    root = os.getenv("SPARK_TEST_TABLE_ROOT") or str(pilot.root)
    s3 = S3Config(
        endpoint_url=os.getenv("S3_TEST_ENDPOINT"),
        allow_http=True,
        region="us-east-1",
        conditional_put="etag",
    )
    boundary = StorageBoundary(root, s3)
    location = root + "/" + uuid4().hex
    relation = "delta." + identifier(location.replace("s3://", "s3a://", 1))

    def coordinator():
        return Coordinator(
            pilot.service.catalog, pilot.ledger, boundary, {}, True, spark_connect_url=url
        )

    service = coordinator()
    spec = pilot.spec()
    spec["spec"].update(
        location=location,
        columns=[
            {"name": "id", "type": "long"},
            {"name": "test", "type": "string"},
            {"name": "old", "type": "string"},
        ],
    )

    def reconcile():
        service.poll()
        service.execute()
        service.execute()
        job = pilot.job()
        assert job["status"] == "VERIFIED", (job["reason"], job["plan"])
        return [op["kind"] for op in job["plan"]["operations"]]

    def native():
        return DeltaTable(location, storage_options=s3.delta_options())

    try:
        session.sql(
            f"CREATE TABLE {relation} (id BIGINT, test STRING, old STRING) USING DELTA "
            "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'team'='sms', "
            f"'delta.minReaderVersion'='2', 'delta.minWriterVersion'='{writer_version}')"
        ).collect()
        session.sql(f"INSERT INTO {relation} VALUES (7, 'remove', 'preserve')").collect()
        pilot.commit(spec)
        assert reconcile() == []
        assert native().protocol().min_writer_version == writer_version
        identity = native().metadata().id
        spec["spec"]["properties"] = {"delta.logRetentionDuration": "interval 45 days"}
        pilot.commit(spec)
        assert reconcile() == ["SET_TABLE_PROPERTY"]
        assert native().metadata().configuration["delta.logRetentionDuration"] == "interval 45 days"
        del spec["spec"]["properties"]
        pilot.commit(spec)
        assert reconcile() == ["UNSET_TABLE_PROPERTY"]
        assert "delta.logRetentionDuration" not in native().metadata().configuration

        spec["spec"]["columns"][-1]["name"] = "renamed"
        spec["spec"]["renameColumns"] = {"old": "renamed"}
        pilot.commit(spec)
        assert reconcile() == ["RENAME_COLUMN"]
        spec["spec"]["columns"].pop(1)
        pilot.commit(spec)
        service.poll()
        service.execute()
        # Stop immediately after Spark commits, before the worker records native proof.
        adapter = next(iter(service.worker.registry.values()))
        apply = adapter.apply

        class ProcessExit(BaseException):
            pass

        def crash(*args):
            apply(*args)
            raise ProcessExit()

        adapter.apply = crash
        with pytest.raises(ProcessExit):
            service.execute()
        version = native().version()
        assert pilot.job()["status"] == "RUNNING"
        service = coordinator()
        assert reconcile() == ["DROP_COLUMN"]
        assert native().version() == version
        assert native().metadata().id == identity
        assert native().metadata().configuration["team"] == "sms"
        assert [r.asDict() for r in session.sql(f"SELECT * FROM {relation}").collect()] == [
            {"id": 7, "renamed": "preserve"}
        ]
        # A retained rename declaration stays idempotent on the next Git revision.
        spec["spec"]["columns"].append({"name": "added", "type": "string"})
        pilot.commit(spec)
        assert reconcile() == ["ADD_COLUMN"]
        assert session.sql(f"SELECT added FROM {relation}").first()[0] is None
    finally:
        session.stop()


@pytest.mark.skipif(
    not os.getenv("SPARK_CONNECT_TEST_URL"), reason="requires an isolated Spark Delta endpoint"
)
def test_unset_basic_table_keeps_protocol(pilot):
    root = os.getenv("SPARK_TEST_TABLE_ROOT") or str(pilot.root)
    s3 = S3Config(
        endpoint_url=os.getenv("S3_TEST_ENDPOINT"),
        allow_http=True,
        region="us-east-1",
        conditional_put="etag",
    )
    spec = pilot.spec()
    spec["spec"]["location"] = root + "/" + uuid4().hex
    spec["spec"]["properties"] = {"delta.logRetentionDuration": "interval 40 days"}
    service = Coordinator(
        pilot.service.catalog,
        pilot.ledger,
        StorageBoundary(root, s3),
        {},
        True,
        spark_connect_url=os.environ["SPARK_CONNECT_TEST_URL"],
    )
    for create in (True, False):
        if not create:
            del spec["spec"]["properties"]
        pilot.commit(spec)
        service.poll()
        service.execute()
        service.execute()
        assert pilot.job()["status"] == "VERIFIED", pilot.job()["reason"]
    native = DeltaTable(spec["spec"]["location"], storage_options=s3.delta_options())
    assert (native.protocol().min_reader_version, native.protocol().min_writer_version) == (1, 2)
    assert "delta.logRetentionDuration" not in native.metadata().configuration
