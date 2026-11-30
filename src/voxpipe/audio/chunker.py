"""Re-chunking a byte stream into fixed-size pieces."""


class AudioChunker:
    """Collects PCM16 bytes and hands them out in chunks of exactly ``chunk_size`` bytes."""

    def __init__(self, chunk_size: int) -> None:
        if chunk_size <= 0 or chunk_size % 2:
            raise ValueError(
                f"chunk_size must be a positive even number of bytes, got {chunk_size}"
            )
        self.chunk_size = chunk_size
        self._buffer = bytearray()

    def push(self, audio: bytes) -> list[bytes]:
        """Add audio; return every complete chunk now available, in order."""
        self._buffer += audio
        complete = len(self._buffer) - len(self._buffer) % self.chunk_size
        chunks = [
            bytes(self._buffer[i : i + self.chunk_size])
            for i in range(0, complete, self.chunk_size)
        ]
        del self._buffer[:complete]
        return chunks

    def flush(self, *, pad: bool = True) -> bytes | None:
        """Return the leftover partial chunk (zero-padded to full size by default), or None."""
        if not self._buffer:
            return None
        rest = bytes(self._buffer)
        self._buffer.clear()
        return rest.ljust(self.chunk_size, b"\x00") if pad else rest

    def reset(self) -> None:
        self._buffer.clear()
