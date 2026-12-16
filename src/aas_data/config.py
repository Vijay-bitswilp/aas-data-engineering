"""Runtime location for generated local storage."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    data_root: Path

    @classmethod
    def from_environment(cls) -> "Settings":
        return cls(Path(os.environ.get("AAS_DATA_ROOT", "data/runtime")).expanduser())

    @property
    def bronze(self) -> Path:
        return self.data_root / "bronze"

    @property
    def silver(self) -> Path:
        return self.data_root / "silver"

    @property
    def duckdb_path(self) -> Path:
        return self.data_root / "olap.duckdb"

    @property
    def sqlite_path(self) -> Path:
        return self.data_root / "operations.sqlite3"
