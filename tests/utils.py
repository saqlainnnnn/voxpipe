"""Test helpers: capturing endpoints and a harness that wires a processor between them."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from voxpipe.frames import Frame, StartFrame
from voxpipe.processors import FrameDirection, FrameProcessor, PassThroughProcessor

WAIT_TIMEOUT = 1.0


class Capture(PassThroughProcessor):
    """Records every frame that reaches it, in arrival order, and never forwards."""

    def __init__(self, *, name: str | None = None) -> None:
        super().__init__(name=name)
        self.frames: list[Frame] = []
        self._arrived = asyncio.Event()

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        self.frames.append(frame)
        self._arrived.set()

    @property
    def types(self) -> list[type[Frame]]:
        return [type(f) for f in self.frames]

    async def wait_for[F: Frame](self, frame_type: type[F]) -> F:
        """Return the first frame of ``frame_type``, waiting up to ``WAIT_TIMEOUT`` for it."""
        async with asyncio.timeout(WAIT_TIMEOUT):
            while True:
                for frame in self.frames:
                    if isinstance(frame, frame_type):
                        return frame
                self._arrived.clear()
                await self._arrived.wait()


@dataclass
class Harness:
    """``up`` captures frames pushed upstream, ``down`` captures frames pushed downstream."""

    processor: FrameProcessor
    up: Capture
    down: Capture

    async def send(
        self, *frames: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
    ) -> None:
        for frame in frames:
            await self.processor.queue_frame(frame, direction)


@asynccontextmanager
async def harness(processor: FrameProcessor, *, start: bool = True) -> AsyncIterator[Harness]:
    """Wire ``up -> processor -> down``, set it up, optionally start it, and clean up after."""
    up, down = Capture(name="up"), Capture(name="down")
    up.link(processor).link(down)
    await processor.setup()
    h = Harness(processor, up, down)
    try:
        if start:
            await h.send(StartFrame())
            await down.wait_for(StartFrame)
        yield h
    finally:
        await processor.cleanup()
