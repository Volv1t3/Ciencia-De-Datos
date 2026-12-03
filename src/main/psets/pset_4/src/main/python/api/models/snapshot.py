from dataclasses import dataclass
from typing import Any
from pydantic import BaseModel

@dataclass(frozen=True)
class Snapshot:
    name: str
    alias: str
    version: str
    run_id: str
    threshold: float
    pipeline: Any
    schema: type[BaseModel]
    columns: tuple[str, ...]
    dataset_sha256: str | None = None
