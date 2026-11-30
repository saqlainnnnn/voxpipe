"""Interruption semantics across processors: what is flushed, what survives, hook ordering."""

import asyncio

from tests.utils import Capture, harness
from voxpipe.frames import Frame, InterruptionFrame, TextFrame
from voxpipe.pipeline import Pipeline
from voxpipe.processors import FrameDirection, FrameProcessor


class Recorder(FrameProcessor):
    """Forwards everything; logs the text of each TextFrame it processes and hook calls.

    Blocks inside process_frame on TextFrame("block") until ``release`` is set.
    """

    def __init__(self, name: str, log: list[str] | None = None) -> None:
        super().__init__(name=name)
        self.log = log if log is not None else []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            if frame.text == "block":
                self.entered.set()
                await self.release.wait()
            self.log.append(f"{self.name}:{frame.text}")
        await self.push_frame(frame, direction)


def texts(capture: Capture) -> list[str]:
    return [f.text for f in capture.frames if isinstance(f, TextFrame)]


async def test_frame_sent_right_after_interruption_survives_a_chain() -> None:
    # Regression: B used to flush its queue in its own system task, *after* A had
    # already restarted and pushed post-interruption frames into it.
    a, b = Recorder("a"), Recorder("b")
    async with harness(Pipeline([a, b])) as h:
        await h.send(InterruptionFrame(), TextFrame("fresh"))
        await h.down.wait_for(TextFrame)
        assert texts(h.down) == ["fresh"]
        assert h.down.types.index(InterruptionFrame) < h.down.types.index(TextFrame)


async def test_frames_queued_before_interruption_are_dropped_and_after_are_kept() -> None:
    a, b = Recorder("a"), Recorder("b")
    async with harness(Pipeline([a, b])) as h:
        await h.send(TextFrame("block"), TextFrame("stale"))
        await a.entered.wait()

        await h.send(InterruptionFrame(), TextFrame("fresh"))
        await h.down.wait_for(TextFrame)
        assert texts(h.down) == ["fresh"]
        assert a.log == ["a:fresh"]  # the in-flight "block" never completed


async def test_back_to_back_interruptions_keep_frames_after_the_last_one() -> None:
    a, b = Recorder("a"), Recorder("b")
    async with harness(Pipeline([a, b])) as h:
        await h.send(
            InterruptionFrame(), TextFrame("between"), InterruptionFrame(), TextFrame("last")
        )
        await h.down.wait_for(TextFrame)
        assert texts(h.down) == ["last"]
        assert h.down.types.count(InterruptionFrame) == 2


async def test_on_interruption_finishes_before_new_data_is_processed() -> None:
    log: list[str] = []

    class SlowHook(Recorder):
        def __init__(self) -> None:
            super().__init__("p", log)
            self.hook_entered = asyncio.Event()
            self.hook_release = asyncio.Event()

        async def on_interruption(self, frame: InterruptionFrame) -> None:
            self.hook_entered.set()
            await self.hook_release.wait()
            log.append("hook-done")

    proc = SlowHook()
    async with harness(proc) as h:
        await h.send(InterruptionFrame())
        await proc.hook_entered.wait()

        await h.send(TextFrame("after"))
        await asyncio.sleep(0)  # give a (wrongly) running data task its chance
        proc.hook_release.set()

        await h.down.wait_for(TextFrame)
        assert log == ["hook-done", "p:after"]


async def test_in_flight_frame_finishing_after_interruption_is_not_pushed() -> None:
    # The in-flight frame's await completes after the interruption was queued but before
    # the system lane runs. The old data task must neither push that stale frame nor
    # start (and then lose) the fresh one.
    class Yielding(Recorder):
        async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
            await asyncio.sleep(0)  # real work is async
            await super().process_frame(frame, direction)

    proc = Yielding("p")
    async with harness(proc) as h:
        await h.send(TextFrame("block"))
        await proc.entered.wait()

        proc.release.set()  # the in-flight await is now done ...
        await h.send(InterruptionFrame(), TextFrame("fresh"))  # ... and we interrupt anyway

        await h.down.wait_for(TextFrame)
        assert texts(h.down) == ["fresh"]


async def test_only_the_last_pending_interruption_restarts_the_data_lane() -> None:
    # If handling interruption #1 suspends while forwarding, a data lane restarted by
    # #1 could start a frame that arrived after #2, and #2 would then cancel it.
    class SlowToForward(FrameProcessor):
        """Lane-less stage that blocks while forwarding the first InterruptionFrame."""

        def __init__(self) -> None:
            super().__init__(name="slow")
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def queue_frame(
            self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
        ) -> None:
            if isinstance(frame, InterruptionFrame) and not self.entered.is_set():
                self.entered.set()
                await self.release.wait()
            await self.push_frame(frame, direction)

    a, slow = Recorder("a"), SlowToForward()
    async with harness(Pipeline([a, slow])) as h:
        await h.send(InterruptionFrame(), InterruptionFrame(), TextFrame("block"))
        await slow.entered.wait()
        for _ in range(3):
            await asyncio.sleep(0)  # a wrongly restarted lane would now start "block"

        slow.release.set()
        a.release.set()
        await h.down.wait_for(TextFrame)
        assert texts(h.down) == ["block"]
