"""Test helpers.

- ``Capture``: a lane-less processor that records frames (and optionally forwards them).
- ``harness``: wires one processor between two captures, without a PipelineTask.
- ``run_test``: runs one processor inside a real PipelineTask and asserts frame types.
"""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass

from voxpipe.frames import EndFrame, Frame, StartFrame
from voxpipe.pipeline import Pipeline, PipelineTask
from voxpipe.processors import FrameDirection, FrameProcessor, PassThroughProcessor

WAIT_TIMEOUT = 1.0


class Capture(PassThroughProcessor):
    """Records frames that reach it, in arrival order.

    By default it is an endpoint: records everything, forwards nothing. With
    ``forward=True`` it can sit inside a pipeline; ``direction`` then limits recording
    to frames travelling that way, while every frame is still forwarded.
    """

    def __init__(
        self,
        *,
        name: str | None = None,
        forward: bool = False,
        direction: FrameDirection | None = None,
    ) -> None:
        super().__init__(name=name)
        self.frames: list[Frame] = []
        self._forward = forward
        self._direction = direction
        self._arrived = asyncio.Event()

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        if self._direction in (None, direction):
            self.frames.append(frame)
            self._arrived.set()
        if self._forward:
            await self.push_frame(frame, direction)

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


_LIFECYCLE = (StartFrame, EndFrame)

type FrameToSend = Frame | tuple[Frame, FrameDirection]


async def run_test(
    processor: FrameProcessor,
    *,
    frames_to_send: Sequence[FrameToSend],
    expected_down: Sequence[type[Frame]],
    expected_up: Sequence[type[Frame]] = (),
    ignore_lifecycle: bool = True,
) -> tuple[list[Frame], list[Frame]]:
    """Run ``processor`` in a real PipelineTask and assert the frame types it emits.

    Frames are sent in order after the pipeline has started; a bare frame goes
    downstream, ``(frame, FrameDirection.UPSTREAM)`` is injected from the sink side.
    An ``EndFrame`` is then queued and the task runs to completion. ``StartFrame`` and
    ``EndFrame`` are left out of the comparison unless ``ignore_lifecycle`` is false.

    Returns ``(frames_out_downstream, frames_out_upstream)`` for content assertions.
    """
    before = Capture(name="before", forward=True, direction=FrameDirection.UPSTREAM)
    after = Capture(name="after", forward=True, direction=FrameDirection.DOWNSTREAM)
    task = PipelineTask(Pipeline([before, processor, after]))

    async with asyncio.timeout(WAIT_TIMEOUT * 2):
        running = asyncio.create_task(task.run())
        try:
            await after.wait_for(StartFrame)
            for item in frames_to_send:
                frame, direction = (
                    item if isinstance(item, tuple) else (item, FrameDirection.DOWNSTREAM)
                )
                entry = before if direction is FrameDirection.DOWNSTREAM else after
                await entry.push_frame(frame, direction)
            await task.stop_when_done()
            await running
        finally:
            running.cancel()

    def keep(frames: list[Frame]) -> list[Frame]:
        return [f for f in frames if not (ignore_lifecycle and isinstance(f, _LIFECYCLE))]

    down, up = keep(after.frames), keep(before.frames)
    assert [type(f) for f in down] == list(expected_down), "downstream frames differ"
    assert [type(f) for f in up] == list(expected_up), "upstream frames differ"
    return down, up


class FakeClock:
    """Virtual time for pacing tests: ``sleep_until`` jumps time forward instantly.

    With ``gated=True``, any sleep into the future blocks until ``release`` is set,
    which freezes a paced producer mid-stream; ``blocked`` is set while it waits.
    """

    def __init__(self, *, start: float = 100.0, gated: bool = False) -> None:
        self.t = start
        self.gated = gated
        self.blocked = asyncio.Event()
        self.release = asyncio.Event()

    def now(self) -> float:
        return self.t

    async def sleep_until(self, deadline: float) -> None:
        if deadline > self.t:
            if self.gated:
                self.blocked.set()
                await self.release.wait()
            self.t = deadline
        await asyncio.sleep(0)
