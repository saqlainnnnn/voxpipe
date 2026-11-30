import asyncio

import pytest

from tests.utils import Capture, harness
from voxpipe.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InterruptionFrame,
    StartFrame,
    TextFrame,
    UserStartedSpeakingFrame,
)
from voxpipe.processors import FrameDirection, FrameProcessor, ProcessorState

DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


class Gate(FrameProcessor):
    """Forwards frames, but blocks inside process_frame on TextFrame("block") until released.

    Records every frame passed to process_frame and every hook call, in order.
    """

    def __init__(self) -> None:
        super().__init__(name="gate")
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.log: list[str] = []

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        self.log.append(_label(frame))
        if isinstance(frame, TextFrame) and frame.text == "block":
            self.entered.set()
            await self.release.wait()
        await super().process_frame(frame, direction)

    async def on_start(self, frame: StartFrame) -> None:
        self.log.append("on_start")

    async def on_stop(self, frame: EndFrame) -> None:
        self.log.append("on_stop")

    async def on_cancel(self, frame: CancelFrame) -> None:
        self.log.append("on_cancel")

    async def on_interruption(self, frame: InterruptionFrame) -> None:
        self.log.append("on_interruption")


def _label(frame: Frame) -> str:
    return frame.text if isinstance(frame, TextFrame) else type(frame).__name__


def texts(capture: Capture) -> list[str]:
    return [f.text for f in capture.frames if isinstance(f, TextFrame)]


# ── linking ────────────────────────────────────────────────────────────────


def test_link_builds_doubly_linked_chain_and_is_chainable() -> None:
    a, b, c = FrameProcessor(), FrameProcessor(), FrameProcessor()
    assert a.link(b).link(c) is c
    assert (a.prev, a.next, b.prev, b.next, c.prev, c.next) == (None, b, a, c, b, None)


def test_link_rejects_relinking() -> None:
    a, b, c = FrameProcessor(), FrameProcessor(), FrameProcessor()
    a.link(b)
    with pytest.raises(ValueError):
        a.link(c)
    with pytest.raises(ValueError):
        c.link(b)


# ── ordering & lanes ──────────────────────────────────────────────────────


async def test_data_frames_keep_their_order() -> None:
    async with harness(FrameProcessor()) as h:
        await h.send(*(TextFrame(str(i)) for i in range(5)), EndFrame())
        await h.down.wait_for(EndFrame)
        assert texts(h.down) == ["0", "1", "2", "3", "4"]


async def test_data_sent_before_start_waits_for_start() -> None:
    async with harness(FrameProcessor(), start=False) as h:
        await h.send(TextFrame("early"), StartFrame())
        await h.down.wait_for(TextFrame)
        assert h.down.types == [StartFrame, TextFrame]


async def test_system_frame_overtakes_queued_data() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"), TextFrame("queued"))
        await gate.entered.wait()
        await h.send(UserStartedSpeakingFrame())
        await h.down.wait_for(UserStartedSpeakingFrame)
        assert h.down.types == [StartFrame, UserStartedSpeakingFrame]

        gate.release.set()
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
        assert texts(h.down) == ["block", "queued"]


async def test_frames_received_upstream_are_forwarded_upstream() -> None:
    async with harness(FrameProcessor()) as h:
        await h.send(TextFrame("feedback"), UserStartedSpeakingFrame(), direction=UP)
        await h.up.wait_for(UserStartedSpeakingFrame)
        await h.up.wait_for(TextFrame)
        assert texts(h.up) == ["feedback"]
        assert h.down.types == [StartFrame]


async def test_processor_can_push_upstream() -> None:
    class Bouncer(FrameProcessor):
        async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
            await self.push_frame(frame, UP)

    async with harness(Bouncer()) as h:
        await h.send(TextFrame("bounce"))
        assert (await h.up.wait_for(TextFrame)).text == "bounce"


async def test_lifecycle_frames_go_to_hooks_not_process_frame() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("a"), InterruptionFrame())
        await h.down.wait_for(InterruptionFrame)
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
    assert "StartFrame" not in gate.log
    assert "InterruptionFrame" not in gate.log
    assert "EndFrame" not in gate.log
    assert gate.log[0] == "on_start"
    assert gate.log[-1] == "on_stop"


async def test_duplicate_start_is_ignored() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(StartFrame(), TextFrame("x"))
        await h.down.wait_for(TextFrame)
        assert h.down.types == [StartFrame, TextFrame]
        assert gate.log.count("on_start") == 1


# ── graceful stop ─────────────────────────────────────────────────────────


async def test_end_frame_drains_queue_then_stops() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"), TextFrame("b"), EndFrame())
        await gate.entered.wait()
        assert gate.state is ProcessorState.RUNNING

        gate.release.set()
        await h.down.wait_for(EndFrame)
        assert h.down.types == [StartFrame, TextFrame, TextFrame, EndFrame]
        assert gate.log[-3:] == ["block", "b", "on_stop"]
        assert gate.state is ProcessorState.STOPPED


async def test_on_stop_can_push_final_frames_before_end() -> None:
    class Flusher(FrameProcessor):
        async def on_stop(self, frame: EndFrame) -> None:
            await self.push_frame(TextFrame("flushed"))

    async with harness(Flusher()) as h:
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
        assert h.down.types == [StartFrame, TextFrame, EndFrame]


async def test_data_after_stop_is_dropped_but_system_frames_still_pass() -> None:
    async with harness(FrameProcessor()) as h:
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)

        await h.send(TextFrame("late"))
        # An error from a processor further downstream must still reach the task.
        await h.send(ErrorFrame("from below"), direction=UP)
        await h.up.wait_for(ErrorFrame)
        assert texts(h.down) == []


# ── cancel ────────────────────────────────────────────────────────────────


async def test_cancel_stops_immediately_discarding_in_flight_and_queued() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"), TextFrame("queued"))
        await gate.entered.wait()

        await h.send(CancelFrame())
        await h.down.wait_for(CancelFrame)
        assert h.down.types == [StartFrame, CancelFrame]
        assert gate.state is ProcessorState.CANCELLED
        assert gate.log[-1] == "on_cancel"

        gate.release.set()  # the cancelled in-flight frame must not resume
        await h.send(TextFrame("after"))
    assert h.down.types == [StartFrame, CancelFrame]


# ── interruption ──────────────────────────────────────────────────────────


async def test_interruption_discards_in_flight_and_queued_data() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"), TextFrame("q1"), TextFrame("q2"))
        await gate.entered.wait()

        await h.send(InterruptionFrame())
        await h.down.wait_for(InterruptionFrame)
        assert gate.log[-1] == "on_interruption"
        assert gate.state is ProcessorState.RUNNING

        # The processor keeps working after the flush.
        await h.send(TextFrame("fresh"), EndFrame())
        await h.down.wait_for(EndFrame)
        assert texts(h.down) == ["fresh"]
        assert "q1" not in gate.log


async def test_interruption_keeps_a_queued_end_frame() -> None:
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"), TextFrame("q1"), EndFrame())
        await gate.entered.wait()

        await h.send(InterruptionFrame())
        await h.down.wait_for(EndFrame)
        assert h.down.types == [StartFrame, InterruptionFrame, EndFrame]
        assert gate.state is ProcessorState.STOPPED


# ── errors ────────────────────────────────────────────────────────────────


class Faulty(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame) and frame.text == "bad":
            raise RuntimeError("boom")
        await super().process_frame(frame, direction)


async def test_exception_becomes_upstream_error_frame_and_lane_survives() -> None:
    async with harness(Faulty(name="faulty")) as h:
        await h.send(TextFrame("bad"), TextFrame("good"))
        error = await h.up.wait_for(ErrorFrame)
        await h.down.wait_for(TextFrame)

        assert error.processor == "faulty"
        assert isinstance(error.exception, RuntimeError)
        assert "boom" in error.error
        assert error.fatal is False
        assert texts(h.down) == ["good"]


async def test_error_in_on_stop_is_reported_and_end_still_forwarded() -> None:
    class BadStop(FrameProcessor):
        async def on_stop(self, frame: EndFrame) -> None:
            raise RuntimeError("stop failed")

    async with harness(BadStop()) as h:
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
        assert (await h.up.wait_for(ErrorFrame)).fatal is False


async def test_error_in_on_start_is_fatal_and_start_not_forwarded() -> None:
    class BadStart(FrameProcessor):
        async def on_start(self, frame: StartFrame) -> None:
            raise RuntimeError("cannot connect")

    proc = BadStart()
    async with harness(proc, start=False) as h:
        await h.send(StartFrame())
        error = await h.up.wait_for(ErrorFrame)
        assert error.fatal is True
        assert h.down.frames == []
        assert proc.state is ProcessorState.READY


# ── setup / cleanup ───────────────────────────────────────────────────────


async def test_cleanup_leaves_no_running_tasks_and_closes() -> None:
    before = asyncio.all_tasks()
    gate = Gate()
    async with harness(gate) as h:
        await h.send(TextFrame("block"))
        await gate.entered.wait()
    assert asyncio.all_tasks() == before
    assert gate.state is ProcessorState.CLOSED


async def test_pass_through_forwards_inline_without_setup() -> None:
    from voxpipe.processors import PassThroughProcessor

    up, mid, down = Capture(), PassThroughProcessor(), Capture()
    up.link(mid).link(down)
    await mid.queue_frame(TextFrame("down"))
    await mid.queue_frame(TextFrame("up"), UP)
    assert texts(down) == ["down"]
    assert texts(up) == ["up"]
