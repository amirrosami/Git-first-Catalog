"""Derive ordered, reviewable Delta operations without performing any I/O."""

from copy import deepcopy

from .models import (
    AddColumn,
    CreateTable,
    DropColumn,
    Manifest,
    Plan,
    PropertyPolicy,
    Rename,
    RenameColumn,
    SetTableProperty,
    Snapshot,
    UnsetTableProperty,
    digest,
)


class DeltaPlanner:
    def __init__(self, spark_enabled: bool = False):
        self.spark_enabled = spark_enabled
        self.capability_version = "delta-ddl-v2-spark" if spark_enabled else "delta-ddl-v2-basic"

    def plan(
        self, env: str, sha: str, manifest: Manifest, actual: Snapshot, baseline: dict | None = None
    ) -> Plan:
        desired = manifest.spec.managed()
        plan = Plan(
            env=env,
            sha=sha,
            resource=manifest.metadata.id,
            location=manifest.spec.location,
            desired_hash=digest(manifest.model_dump()),
            baseline_sha=baseline["sha"] if baseline else None,
            actual=actual,
            depends_on=manifest.metadata.dependsOn,
            operations=[],
            reasons=[],
            capability_version=self.capability_version,
        )
        if baseline:
            previous = baseline["manifest"]["metadata"]
            if any(
                previous[key] != getattr(manifest.metadata, key)
                for key in ("catalog", "namespace", "name")
            ):
                plan.reasons.append("LOGICAL_BINDING_CHANGED")
            if baseline["location"] != plan.location or baseline["table_id"] != actual.table_id:
                plan.reasons.append("BINDING_CHANGED")
            elif self.has_drift(baseline, actual, desired):
                plan.reasons.append("MANAGED_METADATA_DRIFT")
        if actual.status not in {"EXISTS", "MISSING"}:
            plan.reasons.append(actual.status)
            return self.classify(plan)
        for key, value in desired["properties"].items():
            if (
                not PropertyPolicy.supported(key, value)
                and (actual.managed or {}).get("properties", {}).get(key) != value
            ):
                plan.reasons.append("UNQUALIFIED_PROPERTY:" + key)
        existing_names = {f["name"] for f in (actual.managed or {}).get("columns", [])}
        for column in manifest.spec.columns:
            if column.name not in existing_names and not self.qualified_column(column):
                plan.reasons.append("UNQUALIFIED_COLUMN:" + column.name)
        if actual.status == "MISSING":
            plan.operations.append(CreateTable(args=desired, before=None, after=desired))
            return self.classify(plan)
        state = deepcopy(actual.managed)
        state = self.plan_columns(plan, manifest, state, desired, baseline)
        owned_before = (baseline or {}).get("manifest", {}).get("spec", {}).get("properties", {})
        for key in sorted(state["properties"].keys() - desired["properties"].keys()):
            if key not in owned_before:
                # Adopt the table without claiming a property previously set outside Git.
                desired["properties"][key] = state["properties"][key]
                continue
            updated = deepcopy(state)
            del updated["properties"][key]
            plan.operations.append(UnsetTableProperty(args=key, before=state, after=updated))
            state = updated
        for key in sorted(desired["properties"]):
            value = desired["properties"][key]
            if state["properties"].get(key) == value:
                continue
            updated = deepcopy(state)
            updated["properties"][key] = value
            plan.operations.append(SetTableProperty(args={key: value}, before=state, after=updated))
            state = updated
        if plan.operations and (
            actual.special.get("delta.columnMapping.mode") == "name"
            or any(
                op.kind in {"DROP_COLUMN", "RENAME_COLUMN", "UNSET_TABLE_PROPERTY"}
                for op in plan.operations
            )
        ):
            plan.executor = "SPARK_SQL"
            if not self.spark_enabled:
                plan.reasons.append("SPARK_DDL_EXECUTOR_REQUIRED")
        if state != desired:
            plan.reasons.append("UNSUPPORTED_MANAGED_CHANGE")
        return self.classify(plan)

    @staticmethod
    def has_drift(baseline: dict, actual: Snapshot, desired: dict) -> bool:
        previous = baseline["state"]
        if (previous["special"], previous["protocol"], previous["features"]) != (
            actual.special,
            actual.protocol,
            actual.features,
        ):
            return True
        # A supported property is owned only after Git declares it for this resource.
        owned = baseline["manifest"]["spec"].get("properties", {}).keys() | desired["properties"].keys()

        def managed_fields(state):
            if state is None:
                return None
            return {**state, "properties": {k: v for k, v in state["properties"].items() if k in owned}}

        live = managed_fields(actual.managed)
        return live != managed_fields(previous["managed"]) and live != desired

    def plan_columns(self, plan, manifest, state, desired, baseline):
        wanted = {field["name"]: field for field in desired["columns"]}
        original = {field["name"] for field in state["columns"]}
        declared_before = {
            field["name"]
            for field in (baseline or {}).get("manifest", {}).get("spec", {}).get("columns", [])
        }
        mapped = plan.actual.special.get("delta.columnMapping.mode") == "name"
        renames = manifest.spec.renameColumns
        missing = original - wanted.keys() - renames.keys()
        added = wanted.keys() - original - set(renames.values())
        if missing and added:
            plan.reasons.append("AMBIGUOUS_RENAME:" + ",".join(sorted(missing | added)))
            return state
        for old, target in sorted(renames.items()):
            if old not in original:
                if target not in original:
                    plan.reasons.append("RENAME_SOURCE_MISSING:" + old)
                continue
            if target in original:
                plan.reasons.append("RENAME_TARGET_EXISTS:" + target)
                continue
            updated = deepcopy(state)
            for field in updated["columns"]:
                if field["name"] == old:
                    field["name"] = target
            plan.operations.append(
                RenameColumn(args=Rename(source=old, target=target), before=state, after=updated)
            )
            state = updated
        for name in sorted(missing):
            updated = deepcopy(state)
            updated["columns"] = [f for f in updated["columns"] if f["name"] != name]
            plan.operations.append(DropColumn(args=name, before=state, after=updated))
            state = updated
        for name in sorted(missing | (renames.keys() & original)):
            if name not in declared_before:
                plan.reasons.append("COLUMN_NOT_PREVIOUSLY_MANAGED:" + name)
            if not mapped:
                plan.reasons.append("COLUMN_MAPPING_REQUIRED:" + name)
            if name in state["partitionColumns"]:
                plan.reasons.append("PARTITION_COLUMN_CHANGE:" + name)
        existing = {field["name"]: field for field in state["columns"]}
        for column in manifest.spec.columns:
            name = column.name
            field = wanted[name]
            if name in existing:
                if existing[name] != field:
                    plan.reasons.append("COLUMN_DEFINITION_CHANGED:" + name)
                continue
            if not column.nullable or not self.qualified_column(column):
                plan.reasons.append("UNQUALIFIED_COLUMN_ADD:" + name)
                continue
            updated = deepcopy(state)
            updated["columns"].append(field)
            plan.operations.append(AddColumn(args=field, before=state, after=updated))
            state = updated
        if [f["name"] for f in state["columns"]] != list(wanted):
            plan.reasons.append("COLUMN_ORDER_CHANGED")
        return state

    @staticmethod
    def qualified_column(column) -> bool:
        # The pilot writes only standard primitive/decimal fields without feature metadata.
        import re

        return (
            isinstance(column.type, str)
            and not column.metadata
            and (
                column.type
                in {
                    "string",
                    "binary",
                    "boolean",
                    "byte",
                    "short",
                    "integer",
                    "long",
                    "float",
                    "double",
                    "date",
                    "timestamp",
                }
                or bool(re.fullmatch(r"decimal\(\d+,\d+\)", column.type))
            )
        )

    @staticmethod
    def classify(plan: Plan) -> Plan:
        if plan.reasons:
            plan.risk = "REVIEW_BLOCKER"
        elif plan.operations:
            plan.risk = "METADATA_WRITE"
        return plan
