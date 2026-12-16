"""Atomic per-stream checkpoint persistence."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass
class StreamCheckpoint:
    """Saved cursor for a single stream tailer."""

    stream: str
    rel_file: str | None = None
    inode: int | None = None
    byte_offset: int = 0
    last_block_number: int | None = None
    last_block_time: str | None = None
    updated_at: str | None = None


class CheckpointStore:
    """Persists one JSON checkpoint file per stream using atomic temp-file replace."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def path_for(self, stream: str) -> Path:
        return self.directory / f"{stream}.json"

    def load(self, stream: str) -> StreamCheckpoint | None:
        path = self.path_for(stream)
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        return StreamCheckpoint(
            stream=str(data.get("stream", stream)),
            rel_file=data.get("rel_file"),
            inode=data.get("inode"),
            byte_offset=int(data.get("byte_offset", 0)),
            last_block_number=(
                int(data["last_block_number"])
                if data.get("last_block_number") is not None
                else None
            ),
            last_block_time=data.get("last_block_time"),
            updated_at=data.get("updated_at"),
        )

    def save(self, checkpoint: StreamCheckpoint) -> None:
        checkpoint.updated_at = datetime.now(timezone.utc).isoformat()
        target = self.path_for(checkpoint.stream)
        tmp = self.directory / f".{checkpoint.stream}.json.tmp.{os.getpid()}"
        payload = json.dumps(asdict(checkpoint), indent=2, sort_keys=True) + "\n"
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
