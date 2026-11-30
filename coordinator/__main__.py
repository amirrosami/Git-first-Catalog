"""Start the service or preview a pinned catalog revision using read-only native inspection."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import uvicorn

from .activity import configure_logging
from .api import build_api
from .catalog import GitCatalog
from .config import DEFAULT_CONFIG, CoordinatorConfig
from .delta import DeltaMigrator, StorageBoundary
from .service import Coordinator


def main():
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers(dest="command", required=True)
    server = subs.add_parser("serve")
    server.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="Path to config.json")
    server.add_argument("--port", type=int, help="Override the port in config.json")
    preview = subs.add_parser("plan")
    preview.add_argument(
        "--spark-connect-url", help="Spark DDL endpoint available to the target environment"
    )
    for option in ("repo", "branch", "sha", "env", "root", "resource"):
        preview.add_argument("--" + option, required=True)
    args = parser.parse_args()
    if args.command == "serve":
        try:
            config = CoordinatorConfig.load(args.config)
            configure_logging(config.log_level)
            service = Coordinator.from_config(config)
        except ValueError as exc:
            parser.error(str(exc))
        uvicorn.run(
            build_api(service), host="0.0.0.0", port=config.port if args.port is None else args.port
        )
        return
    with TemporaryDirectory() as cache:
        git = GitCatalog(args.repo, args.branch, Path(cache))
        head = git.fetch()
        if args.sha not in git.run("rev-list", "--first-parent", head).splitlines():
            parser.error("SHA must be a full first-parent commit of the selected branch")
        catalog = git.snapshot(args.sha)
        boundary = StorageBoundary(args.root)
        boundary.validate_catalog(catalog)
        manifest = catalog[args.resource]
        adapter = DeltaMigrator(boundary, args.spark_connect_url)
        plan = adapter.plan(args.env, args.sha, manifest, None)
        print(
            json.dumps(
                {"preview": True, "digest": plan.fingerprint, "plan": plan.model_dump()}, indent=2
            )
        )


if __name__ == "__main__":
    main()
