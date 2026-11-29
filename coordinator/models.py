"""Validate catalog definitions and model immutable migration evidence."""

import hashlib
import json
import re
from typing import Annotated, Any, Literal

from deltalake import Schema
from pydantic import BaseModel, ConfigDict, Field, model_validator


def digest(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(payload.encode()).hexdigest()


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Column(Model):
    name: str = Field(min_length=1)
    type: str | dict
    nullable: bool = True
    metadata: dict = Field(default_factory=dict)


class Metadata(Model):
    id: str = Field(pattern=r"^[A-Za-z0-9_.-]+$")
    catalog: str
    namespace: str
    name: str
    dependsOn: list[str] = Field(default_factory=list)


class ManagedTable(Model):
    columns: list[Column] = Field(min_length=1)
    partitionColumns: list[str] = Field(default_factory=list)
    properties: dict[str, str] = Field(default_factory=dict)
    description: str | None = None

    @model_validator(mode="after")
    def validate_schema(self):
        names = [column.name for column in self.columns]
        if len({name.casefold() for name in names}) != len(names):
            raise ValueError("duplicate column name")
        if len(set(self.partitionColumns)) != len(self.partitionColumns):
            raise ValueError("duplicate partition column")
        if not set(self.partitionColumns).issubset(names):
            raise ValueError("partition column missing from schema")
        # Round-trip Delta's schema to keep nested fields and decimal precision.
        fields = [col.model_dump() for col in self.columns]
        native = Schema.from_json(json.dumps({"type": "struct", "fields": fields}))
        self.columns = [Column.model_validate(col) for col in json.loads(native.to_json())["fields"]]
        return self


class TableSpec(ManagedTable):
    location: str

    def managed(self) -> dict:
        return self.model_dump(exclude={"location"})


class Manifest(Model):
    apiVersion: Literal["platform.example.io/v1"]
    kind: Literal["DeltaTable"]
    metadata: Metadata
    spec: TableSpec


class Snapshot(Model):
    status: Literal["EXISTS", "MISSING", "INACCESSIBLE", "OCCUPIED", "UNSUPPORTED"]
    table_id: str | None = None
    managed: dict | None = None
    protocol: list[int] | None = None
    features: list[str] = Field(default_factory=list)
    special: dict = Field(default_factory=dict)
    reason: str | None = None


class Step(Model):
    before: dict | None
    after: dict


class CreateTable(Step):
    kind: Literal["CREATE_TABLE"] = "CREATE_TABLE"
    args: ManagedTable


class AddColumn(Step):
    kind: Literal["ADD_COLUMN"] = "ADD_COLUMN"
    args: Column


class SetTableProperty(Step):
    kind: Literal["SET_TABLE_PROPERTY"] = "SET_TABLE_PROPERTY"
    args: dict[str, str] = Field(min_length=1, max_length=1)


Operation = Annotated[CreateTable | AddColumn | SetTableProperty, Field(discriminator="kind")]


class Plan(Model):
    env: str
    sha: str
    resource: str
    location: str
    desired_hash: str
    baseline_sha: str | None
    risk: Literal["METADATA_WRITE", "REVIEW_BLOCKER", "NO_CHANGE"] = "NO_CHANGE"
    depends_on: list[str]
    actual: Snapshot
    operations: list[Operation]
    reasons: list[str]
    executor: Literal["DELTA_RS"] = "DELTA_RS"
    policy_version: str = "staging-single-writer-v1"
    capability_version: str = "deltalake-1.5.1-basic-protocol-v1"

    @property
    def fingerprint(self) -> str:
        return digest(self.model_dump())


class PropertyPolicy:
    """Own only explicitly understood Delta properties in the pilot."""

    owned = frozenset({"delta.logRetentionDuration", "delta.enableChangeDataFeed"})

    @staticmethod
    def supported(name: str, value: str) -> bool:
        if name == "delta.logRetentionDuration":
            match = re.fullmatch(r"interval ([1-9][0-9]{0,4}) days", value)
            return bool(match and int(match[1]) >= 30)
        return name == "delta.enableChangeDataFeed" and value == "false"
