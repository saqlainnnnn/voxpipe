"""MemoryTransport: a transport whose "device" is memory. For tests and file demos."""

from voxpipe.frames import StartFrame
from voxpipe.transports.base import BaseTransport, TransportParams
from voxpipe.utils.clock import Clock


class MemoryTransport(BaseTransport):
    """Feed input audio with ``feed_input``; read played audio with ``output_audio``.

    Records every connection call and the clock time of each write, so tests can
    assert sharing and real-time pacing (use a fake clock).
    """

    def __init__(
        self,
        params: TransportParams | None = None,
        *,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        super().__init__(params, clock=clock, name=name)
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.clear_calls = 0
        self.chunks_written: list[int] = []
        self.written_at: list[float] = []
        self._out = bytearray()

    def feed_input(self, audio: bytes, sample_rate: int = 16000) -> None:
        """Deliver audio as if a microphone had captured it."""
        self.input().feed_audio(audio, sample_rate)

    def output_audio(self) -> bytes:
        """Everything written to the "speaker" so far (PCM16 at the output rate)."""
        return bytes(self._out)

    async def connect(self, start: StartFrame) -> None:
        self.connect_calls += 1

    async def disconnect(self) -> None:
        self.disconnect_calls += 1

    async def write_audio(self, chunk: bytes) -> None:
        self._out += chunk
        self.chunks_written.append(len(chunk))
        self.written_at.append(self.clock.now())

    async def clear_audio(self) -> None:
        self.clear_calls += 1
