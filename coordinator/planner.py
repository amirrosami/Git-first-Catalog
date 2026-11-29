"""Derive ordered, reviewable Delta operations without performing any I/O."""

from copy import deepcopy

from .models import (
    AddColumn,
    CreateTable,
    Manifest,
    Plan,
    PropertyPolicy,
    SetTableProperty,
    Snapshot,
    digest,
)


class DeltaPlanner:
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
            elif baseline["state"] != actual.model_dump() and (
                actual.managed != desired
                or baseline["state"]["special"] != actual.special
                or baseline["state"]["protocol"] != actual.protocol
                or baseline["state"]["features"] != actual.features
            ):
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
        if state["columns"] != desired["columns"][: len(state["columns"])]:
            plan.reasons.append("COLUMN_REMOVAL_RENAME_REORDER_OR_TYPE_CHANGE")
        for field in desired["columns"][len(state["columns"]) :]:
            if not field["nullable"] or isinstance(field["type"], dict):
                plan.reasons.append("UNQUALIFIED_COLUMN_ADD:" + field["name"])
                continue
            updated = deepcopy(state)
            updated["columns"].append(field)
            plan.operations.append(AddColumn(args=field, before=state, after=updated))
            state = updated
        for key in sorted(desired["properties"]):
            value = desired["properties"][key]
            if state["properties"].get(key) == value:
                continue
            updated = deepcopy(state)
            updated["properties"][key] = value
            plan.operations.append(SetTableProperty(args={key: value}, before=state, after=updated))
            state = updated
        if state != desired:
            plan.reasons.append("UNSUPPORTED_MANAGED_CHANGE")
        return self.classify(plan)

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
