"""Read pinned Git trees and validate resource identity and dependencies."""

import os
import subprocess
from pathlib import Path

import yaml

from .models import Manifest


class CatalogError(ValueError):
    """A revision cannot be admitted as a consistent catalog."""


class CatalogLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        pairs = self.construct_pairs(node, deep)
        result = dict(pairs)
        if len(result) != len(pairs):
            raise CatalogError("duplicate YAML key")
        return result


class GitCatalog:
    def __init__(self, remote: str, branch: str, cache: Path):
        self.remote = remote
        self.branch = branch
        self.cache = cache
        self.cache.mkdir(parents=True, exist_ok=True)
        self.run("init", "--bare", "--quiet")
        self.run("check-ref-format", "refs/heads/" + branch)

    def run(self, *args: str) -> str:
        # Read blobs directly. Catalog-controlled files never execute hooks or filters.
        result = subprocess.run(
            ["git", "-C", str(self.cache), *args],
            capture_output=True,
            check=False,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
            timeout=90,
        )
        if result.returncode:
            raise RuntimeError("git " + args[0] + " failed")
        return result.stdout.decode("utf-8")

    def fetch(self) -> str:
        self.run(
            "fetch",
            "--quiet",
            "--no-tags",
            "--",
            self.remote,
            "+refs/heads/" + self.branch + ":refs/coordinator/approved",
        )
        return self.run("rev-parse", "refs/coordinator/approved").strip()

    def revisions(self, base: str | None, head: str) -> list[str]:
        if not base:
            return [head]
        if base == head:
            return []
        history = self.run("rev-list", "--first-parent", head, "^" + base).splitlines()
        if not history or base not in self.run("show", "-s", "--format=%P", history[-1]).split()[:1]:
            raise CatalogError("approved branch history diverged; operator resynchronization required")
        return list(reversed(history))

    def snapshot(self, sha: str) -> dict[str, Manifest]:
        catalog = {}
        entries = self.run("ls-tree", "-rz", sha, "--", "catalogs/delta").split("\0")
        for entry in filter(None, entries):
            info, path = entry.split("\t", 1)
            if not path.endswith((".yaml", ".yml")):
                continue
            if info.split()[0] not in {"100644", "100755"}:
                raise CatalogError("catalog manifest must be a regular file")
            content = self.run("cat-file", "blob", info.split()[2])
            try:
                raw = yaml.load(content, Loader=CatalogLoader)
                manifest = Manifest.model_validate(raw)
            except Exception as exc:
                # Validation messages may contain input values. Expose only field paths.
                fields = getattr(exc, "errors", list)()
                paths = [str(e["loc"]) for e in fields]
                raise CatalogError(f"invalid {path} ({type(exc).__name__}) {' '.join(paths)}") from exc
            key = manifest.metadata.id
            if key in catalog:
                raise CatalogError(f"duplicate resource ID {key}")
            catalog[key] = manifest
        self.order(catalog)
        return catalog

    @staticmethod
    def order(catalog: dict[str, Manifest]) -> list[str]:
        import graphlib

        graph = {key: item.metadata.dependsOn for key, item in catalog.items()}
        missing = {dep for deps in graph.values() for dep in deps} - graph.keys()
        if missing:
            raise CatalogError(f"unknown dependencies {sorted(missing)}")
        try:
            return list(graphlib.TopologicalSorter(graph).static_order())
        except graphlib.CycleError as exc:
            raise CatalogError("catalog contains a dependency cycle") from exc
