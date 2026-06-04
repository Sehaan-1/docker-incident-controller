"""A checkpoint travels unchanged between disk and InstallSnapshot."""

import struct
import zlib
from dataclasses import dataclass

_HEADER = struct.Struct(">QQ")
_CRC = struct.Struct(">I")


@dataclass(frozen=True)
class Snapshot:
    index: int
    term: int
    state: bytes

    def encode(self) -> bytes:
        body = _HEADER.pack(self.index, self.term) + zlib.compress(self.state, 1)
        return _CRC.pack(zlib.crc32(body)) + body

    @classmethod
    def decode(cls, data: bytes) -> "Snapshot":
        body = data[_CRC.size :]
        if not body or zlib.crc32(body) != _CRC.unpack_from(data)[0]:
            raise ValueError("snapshot CRC mismatch")
        index, term = _HEADER.unpack_from(body)
        return cls(index, term, zlib.decompress(body[_HEADER.size :]))
