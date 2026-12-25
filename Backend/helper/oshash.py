"""Pure-Python OpenSubtitles Hash (OSHash v2.0.0) helper.

Mirrors ``dataplane/internal/probe/oshash.go`` bit-for-bit, including all
four OSHash v2.0.0 safety guards.
"""

from __future__ import annotations

import os
import struct
from typing import Optional

OSHASH_CHUNK_SIZE = 65536  # 64 KiB
OSHASH_MIN_FILE_SIZE = 131072  # 128 KiB
_UINT64_MASK = 0xFFFFFFFFFFFFFFFF
_CHUNK_UNPACK = struct.Struct(f"<{OSHASH_CHUNK_SIZE // 8}Q")


def _is_repeated_8byte_pattern(block: bytes) -> bool:
    """Return True if a 64 KiB block repeats a single 8-byte word throughout."""
    if len(block) < OSHASH_CHUNK_SIZE:
        return False
    first = block[:8]
    return block == first * (OSHASH_CHUNK_SIZE // 8)


def compute_oshash(file_size: int, first_64k: bytes, last_64k: bytes) -> Optional[str]:
    """Compute the 16-char lowercase hex OSHash v2.0.0 for a media file.

    Returns ``None`` when any of the four safety guards trips:
      1. ``file_size < 131072`` (128 KiB)
      2. ``len(first_64k) < 65536`` or ``len(last_64k) < 65536``
      3. either 64 KiB block consists of a single repeated 8-byte pattern
         (including all ``0x00`` or all ``0xFF`` sparse/unallocated fill)
      4. the resulting hash equals ``uint64(file_size)``

    If callers pass buffers larger than 64 KiB, the first 64 KiB of
    ``first_64k`` and the last 64 KiB of ``last_64k`` are hashed.
    """
    if not isinstance(file_size, int) or isinstance(file_size, bool):
        return None
    if file_size < OSHASH_MIN_FILE_SIZE:
        return None
    if not first_64k or not last_64k:
        return None
    if len(first_64k) < OSHASH_CHUNK_SIZE or len(last_64k) < OSHASH_CHUNK_SIZE:
        return None

    head = bytes(first_64k[:OSHASH_CHUNK_SIZE])
    tail = bytes(last_64k[-OSHASH_CHUNK_SIZE:])

    if _is_repeated_8byte_pattern(head) or _is_repeated_8byte_pattern(tail):
        return None

    base = file_size & _UINT64_MASK
    total = base
    total = (total + sum(_CHUNK_UNPACK.unpack(head))) & _UINT64_MASK
    total = (total + sum(_CHUNK_UNPACK.unpack(tail))) & _UINT64_MASK

    if total == base:
        return None

    return f"{total:016x}"


def compute_oshash_from_file(path: str | os.PathLike[str]) -> Optional[str]:
    """Read head/tail 64 KiB blocks from ``path`` and compute its OSHash."""
    try:
        file_size = os.path.getsize(path)
        if file_size < OSHASH_MIN_FILE_SIZE:
            return None
        with open(path, "rb") as fh:
            first_64k = fh.read(OSHASH_CHUNK_SIZE)
            fh.seek(file_size - OSHASH_CHUNK_SIZE)
            last_64k = fh.read(OSHASH_CHUNK_SIZE)
        return compute_oshash(file_size, first_64k, last_64k)
    except OSError:
        return None
