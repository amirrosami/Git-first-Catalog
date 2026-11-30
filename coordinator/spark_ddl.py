"""Execute metadata-only Delta DDL in an isolated Spark Connect session for each attempt."""

from .models import Operation, PropertyPolicy


def identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


class SparkDeltaDDL:
    def __init__(self, url: str):
        try:
            from pyspark.sql.connect.session import SparkSession
        except ImportError as exc:
            raise ValueError("install the coordinator spark extra for Spark Connect DDL") from exc
        self.session_class = SparkSession
        self.url = url

    @staticmethod
    def relation(location: str) -> str:
        # Both storage clients must address the same bucket and prefix.
        path = "s3a://" + location[5:] if location.startswith("s3://") else location
        return "delta." + identifier(path)

    def statement(self, location: str, op: Operation) -> str:
        prefix = f"ALTER TABLE {self.relation(location)} "
        if op.kind == "DROP_COLUMN":
            return prefix + "DROP COLUMN " + identifier(op.args)
        if op.kind == "RENAME_COLUMN":
            return (
                prefix + f"RENAME COLUMN {identifier(op.args.source)} TO {identifier(op.args.target)}"
            )
        if op.kind == "UNSET_TABLE_PROPERTY" and op.args in PropertyPolicy.owned:
            return prefix + f"UNSET TBLPROPERTIES ('{op.args}')"
        if op.kind == "SET_TABLE_PROPERTY":
            key, value = next(iter(op.args.items()))
            if PropertyPolicy.supported(key, value):
                return prefix + f"SET TBLPROPERTIES ('{key}' = '{value}')"
        if op.kind == "ADD_COLUMN":
            from .planner import DeltaPlanner

            if op.args.nullable and DeltaPlanner.qualified_column(op.args):
                return prefix + f"ADD COLUMNS ({identifier(op.args.name)} {op.args.type})"
        raise ValueError("unsupported Spark DDL operation")

    def apply(self, location: str, op: Operation, attempt: str, table_id: str):
        statement = self.statement(location, op)
        session = self.session_class.builder.remote(self.url).create()
        try:
            session.conf.set("spark.sql.variable.substitute", "false")
            details = session.sql(f"DESCRIBE DETAIL {self.relation(location)}").first()
            if details["id"] != table_id:
                raise ValueError("Spark and the coordinator resolved different physical tables")
            session.conf.set(
                "spark.databricks.delta.commitInfo.userMetadata", "catalog-coordinator:" + attempt
            )
            session.sql(statement).collect()
        finally:
            session.stop()
