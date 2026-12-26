"""Environment-driven settings and path resolution (no hardcoded absolute paths)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def detect_project_root() -> Path:
    """Resolve the repository root relative to this package or CWD."""
    env_root = os.getenv("LAKE_PROJECT_ROOT")
    if env_root:
        return Path(env_root).resolve()
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "pyproject.toml").exists():
        return pkg_root
    return Path.cwd().resolve()


@dataclass(frozen=True)
class Settings:
    project_root: Path
    source_dir: Path
    warehouse_dir: Path
    work_dir: Path
    artifacts_dir: Path
    sql_dir: Path
    portal_dir: Path
    database_url: str | None
    readonly_database_url: str | None
    pg_schema: str
    default_mode: str
    api_pool_min: int
    api_pool_max: int

    def resolve_relative(self, target: Path) -> str:
        """Return a POSIX relative path against project_root (or warehouse_dir)."""
        resolved = target.resolve()
        try:
            return resolved.relative_to(self.project_root).as_posix()
        except ValueError:
            try:
                return resolved.relative_to(self.warehouse_dir).as_posix()
            except ValueError:
                return resolved.name


def load_settings(
    project_root: Path | None = None,
    warehouse_dir: Path | None = None,
    work_dir: Path | None = None,
    artifacts_dir: Path | None = None,
    source_dir: Path | None = None,
    database_url: str | None = None,
    pg_schema: str | None = None,
) -> Settings:
    root = (project_root or detect_project_root()).resolve()

    def _path(override: Path | None, env_name: str, default_rel: str) -> Path:
        if override is not None:
            p = Path(override)
        else:
            raw = os.getenv(env_name, default_rel)
            p = Path(raw)
        if not p.is_absolute():
            p = (root / p).resolve()
        return p

    db_url = database_url if database_url is not None else os.getenv("LAKE_DATABASE_URL") or None
    ro_url = os.getenv("LAKE_READONLY_DATABASE_URL") or db_url
    schema = pg_schema or os.getenv("LAKE_PG_SCHEMA", "fs")
    return Settings(
        project_root=root,
        source_dir=_path(
            source_dir,
            "LAKE_SOURCE_DIR",
            "../nyc-tlc-lakehouse-tuning/data/iceberg_warehouse/lakehouse/bronze_trips/data",
        ),
        warehouse_dir=_path(warehouse_dir, "LAKE_WAREHOUSE_DIR", "warehouse"),
        work_dir=_path(work_dir, "LAKE_WORK_DIR", "work"),
        artifacts_dir=_path(artifacts_dir, "LAKE_ARTIFACTS_DIR", "artifacts"),
        sql_dir=(root / "sql").resolve(),
        portal_dir=(root / "portal").resolve(),
        database_url=db_url,
        readonly_database_url=ro_url,
        pg_schema=schema,
        default_mode=os.getenv("LAKE_MODE", "demo"),
        api_pool_min=int(os.getenv("LAKE_API_POOL_MIN", "2")),
        api_pool_max=int(os.getenv("LAKE_API_POOL_MAX", "16")),
    )
