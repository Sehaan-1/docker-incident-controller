"""Single-writer Raft WAL. A checkpoint and its retained suffix are one
atomic replacement, so recovery never pairs an old log with a new snapshot.
"""

import json
import os
import zlib
from base64 import b64decode, b64encode
from dataclasses import dataclass, field
from pathlib import Path

from agent.raft.messages import LogEntry
from agent.raft.snapshot import Snapshot


def _record(**fields) -> bytes:
    payload = json.dumps(fields, separators=(",", ":")).encode()
    # JSONL [crc32, record]. Check the exact on-disk bytes, not reserialized JSON.
    return b"[%d," % zlib.crc32(payload) + payload + b"]\n"


def _entries(entries):
    return [[e.index, e.term, b64encode(e.command).decode()] for e in entries]


def _sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass
class Recovery:
    term: int = 0
    vote: str | None = None
    commit: int = 0
    log: list[LogEntry] = field(default_factory=lambda: [LogEntry(0, 0)])
    snapshot: bytes = b""
    state: bytes = b""

    def replay(self, record: dict) -> None:
        if "snapshot" in record:
            self.snapshot = b64decode(record["snapshot"], validate=True)
            snap = Snapshot.decode(self.snapshot)
            self.state = snap.state
            self.log = [LogEntry(snap.term, snap.index)]
        if "term" in record:
            self.term, self.vote = record["term"], record["vote"]
        for index, term, data in record.get("entries", []):
            if not self.commit < index <= self.log[-1].index + 1:
                raise ValueError("invalid WAL suffix")
            self.log[index - self.log[0].index :] = [
                LogEntry(term, index, b64decode(data, validate=True))
            ]
        self.commit = record.get("commit", self.commit)
        if not self.log[0].index <= self.commit <= self.log[-1].index:
            raise ValueError("invalid WAL commit")


class WAL:
    def __init__(self, directory: Path | str):
        self.path = Path(directory) / "raft.wal"
        parent = self.path.parent
        # Persist each new directory entry, including intermediate parents.
        missing = []
        current = parent
        while not current.exists():
            missing.append(current)
            current = current.parent
        for directory in reversed(missing):
            directory.mkdir(exist_ok=True)
            _sync_dir(directory.parent)
        with self.path.open("ab") as f:
            os.fsync(f.fileno())
        _sync_dir(parent)

    def recover(self) -> Recovery:
        state = Recovery()
        with self.path.open("r+b") as f:
            while line := f.readline():
                if not line.endswith(b"\n"):
                    # Only an unterminated final append is disposable. Never
                    # silently discard a complete but corrupt vote or entry.
                    f.truncate(f.tell() - len(line))
                    os.fsync(f.fileno())
                    break
                prefix, _, payload = line[:-2].partition(b",")
                if not line.endswith(b"]\n") or prefix != b"[%d" % zlib.crc32(payload):
                    raise ValueError("WAL CRC mismatch")
                state.replay(json.loads(payload))
        return state

    def append(self, **fields) -> None:
        if "entries" in fields:
            fields["entries"] = _entries(fields["entries"])
        with self.path.open("ab") as f:
            f.write(_record(**fields))
            f.flush()
            os.fsync(f.fileno())

    def compact(
        self, snapshot: bytes, term: int, vote: str | None, commit: int, suffix: list[LogEntry]
    ) -> None:
        tmp = self.path.with_suffix(".tmp")
        with tmp.open("wb") as f:
            f.write(
                _record(
                    snapshot=b64encode(snapshot).decode(),
                    term=term,
                    vote=vote,
                    commit=commit,
                    entries=_entries(suffix),
                )
            )
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)
        _sync_dir(self.path.parent)
