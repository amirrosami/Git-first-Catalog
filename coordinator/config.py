"""Load the pod's JSON properties and resolve its mounted credential files."""

import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

DEFAULT_CONFIG = Path("/etc/catalog-coordinator/config.json")


class S3Config(BaseModel):
    """Supply the same storage endpoint and region to Delta and S3 inspection."""

    model_config = ConfigDict(extra="forbid", strict=True, str_min_length=1)
    endpoint_url: str | None = None
    region: str | None = None
    allow_http: bool | None = None
    conditional_put: str | None = None

    def delta_options(self) -> dict[str, str]:
        options = {
            "AWS_ENDPOINT_URL": self.endpoint_url,
            "AWS_REGION": self.region,
            "AWS_CONDITIONAL_PUT": self.conditional_put,
        }
        if self.allow_http is not None:
            options["AWS_ALLOW_HTTP"] = str(self.allow_http).lower()
        return {key: value for key, value in options.items() if value is not None}


class CoordinatorConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_min_length=1, allow_inf_nan=False)
    environment: str
    git_remote: str
    git_branch: str
    git_cache: Path = Path("/tmp/catalog.git")
    table_root: str
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    poll_seconds: float = Field(default=5, ge=0.1)
    approval_mode: Literal["git", "manual"] = "git"
    writes_enabled: bool = False
    port: int = Field(default=8080, ge=1, le=65535)
    database_url_file: Path
    reviewer_tokens_file: Path
    spark_connect_url: str | None = Field(default=None, pattern=r"^sc://[^/\s]+")
    s3: S3Config = Field(default_factory=S3Config)

    @classmethod
    def load(cls, path: Path):
        try:
            config = cls.model_validate_json(path.read_bytes())
        except OSError as exc:
            raise ValueError(f"Cannot read configuration file {path}: {exc.strerror}") from None
        except ValidationError as exc:
            # Report the bad field or JSON syntax without echoing supplied values.
            issues = [f"{'.'.join(map(str, e['loc'])) or 'JSON'} ({e['type']})" for e in exc.errors()]
            raise ValueError(f"Invalid configuration in {path}: {', '.join(issues)}") from None
        config.database_url_file = path.parent / config.database_url_file
        config.reviewer_tokens_file = path.parent / config.reviewer_tokens_file
        config.git_cache = path.parent / config.git_cache
        return config

    @staticmethod
    def read_secret(path: Path) -> str:
        try:
            value = path.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError):
            raise ValueError(f"Cannot read credential file {path}") from None
        if not value:
            raise ValueError(f"Empty credential file {path}")
        return value

    def reviewers(self) -> dict[str, str]:
        try:
            tokens = json.loads(self.read_secret(self.reviewer_tokens_file))
        except json.JSONDecodeError:
            raise ValueError(f"Invalid reviewer JSON in {self.reviewer_tokens_file}") from None
        if (
            not isinstance(tokens, dict)
            or not tokens
            or any(
                not name or not isinstance(token, str) or len(token) < 24
                for name, token in tokens.items()
            )
            or len(set(tokens.values())) != len(tokens)
        ):
            raise ValueError(
                "Configure a distinct token of at least 24 characters for each named reviewer"
            )
        return tokens
