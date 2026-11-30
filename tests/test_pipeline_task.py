import asyncio

import pytest

from tests.utils import WAIT_TIMEOUT, Capture
from voxpipe.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    StartFrame,
    TextFrame,
    UserStartedSpeakingFrame,
)
from voxpipe.pipeline import Pipeline, PipelineParams, PipelineTask
from voxpipe.processors import FrameDirection, FrameProcessor, ProcessorState


class Gate(FrameProcessor):
    """Blocks inside process_frame on TextFrame("block") until released."""

    def __init__(self) -> None:
        super().__init__(name="gate")
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame) and frame.text == "block":
            self.entered.set()
            await self.release.wait()
        await super().process_frame(frame, direction)


class Faulty(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame) and frame.text == "bad":
            raise RuntimeError("boom")
        await super().process_frame(frame, direction)


class BadStart(FrameProcessor):
    async def on_start(self, frame: StartFrame) -> None:
        raise RuntimeError("cannot connect")


def make_task(
    *processors: FrameProcessor, cancel_timeout: float = 5.0
) -> tuple[PipelineTask, Capture]:
    out = Capture(name="out", forward=True)
    task = PipelineTask(Pipeline([*processors, out]), cancel_timeout=cancel_timeout)
    return task, out


async def run_bounded(task: PipelineTask) -> None:
    async with asyncio.timeout(WAIT_TIMEOUT):
        await task.run()


# ── start & graceful stop ─────────────────────────────────────────────────


async def test_start_frame_goes_first_even_if_frames_were_queued_before_run() -> None:
    task, out = make_task(FrameProcessor())
    await task.queue_frames([TextFrame("a"), TextFrame("b")])
    await task.stop_when_done()

    await run_bounded(task)

    assert out.types == [StartFrame, TextFrame, TextFrame, EndFrame]
    assert task.finished


async def test_start_frame_carries_params() -> None:
    params = PipelineParams(
        allow_interruptions=False, audio_in_sample_rate=8000, audio_out_sample_rate=44100
    )
    out = Capture(name="out", forward=True)
    task = PipelineTask(Pipeline([out]), params=params)
    await task.stop_when_done()
    await run_bounded(task)

    start = await out.wait_for(StartFrame)
    assert (start.allow_interruptions, start.audio_in_sample_rate, start.audio_out_sample_rate) == (
        False,
        8000,
        44100,
    )


async def test_graceful_stop_drains_then_cleans_up_every_processor() -> None:
    before = asyncio.all_tasks()
    gate, other = Gate(), FrameProcessor()
    task, out = make_task(gate, Pipeline([other]))
    running = asyncio.create_task(task.run())

    await task.queue_frames([TextFrame("block"), TextFrame("after")])
    await task.stop_when_done()
    await gate.entered.wait()
    assert not running.done()

    gate.release.set()
    async with asyncio.timeout(WAIT_TIMEOUT):
        await running

    assert [f.text for f in out.frames if isinstance(f, TextFrame)] == ["block", "after"]
    assert gate.state is other.state is ProcessorState.CLOSED
    assert asyncio.all_tasks() == before


async def test_run_can_only_be_called_once() -> None:
    task, _ = make_task()
    await task.stop_when_done()
    await run_bounded(task)
    with pytest.raises(RuntimeError):
        await task.run()


# ── cancel ────────────────────────────────────────────────────────────────


async def test_cancel_stops_a_busy_pipeline_immediately() -> None:
    gate = Gate()
    task, out = make_task(gate)
    running = asyncio.create_task(task.run())
    await task.queue_frames([TextFrame("block"), TextFrame("queued")])
    await gate.entered.wait()

    await task.cancel()
    async with asyncio.timeout(WAIT_TIMEOUT):
        await running

    assert out.types == [StartFrame, CancelFrame]
    assert gate.state is ProcessorState.CLOSED


async def test_cancel_is_idempotent_and_a_no_op_after_finish() -> None:
    task, out = make_task()
    running = asyncio.create_task(task.run())
    await out.wait_for(StartFrame)
    await task.cancel()
    await task.cancel()
    await running
    await task.cancel()
    assert out.types == [StartFrame, CancelFrame]


async def test_cancel_before_run_means_run_returns_without_starting() -> None:
    task, out = make_task(FrameProcessor())
    await task.cancel()
    await run_bounded(task)
    assert StartFrame not in out.types
    assert task.finished


async def test_cancel_times_out_when_a_processor_hangs() -> None:
    class Stuck(FrameProcessor):
        async def on_cancel(self, frame: CancelFrame) -> None:
            await asyncio.Event().wait()  # never completes

    stuck = Stuck()
    task, out = make_task(stuck, cancel_timeout=0.05)
    running = asyncio.create_task(task.run())
    await out.wait_for(StartFrame)

    await task.cancel()
    async with asyncio.timeout(WAIT_TIMEOUT):
        await running

    assert CancelFrame not in out.types  # it never got past the stuck processor
    assert stuck.state is ProcessorState.CLOSED


async def test_cancelling_run_from_outside_cancels_the_pipeline() -> None:
    gate = Gate()
    task, out = make_task(gate)
    running = asyncio.create_task(task.run())
    await task.queue_frame(TextFrame("block"))
    await gate.entered.wait()

    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    assert CancelFrame in out.types
    assert gate.state is ProcessorState.CLOSED
    assert task.finished


# ── errors ────────────────────────────────────────────────────────────────


async def test_non_fatal_error_is_recorded_reported_and_pipeline_continues() -> None:
    seen: list[ErrorFrame] = []

    async def handler(frame: ErrorFrame) -> None:
        seen.append(frame)

    task, out = make_task(Faulty(name="faulty"))
    task.add_error_handler(handler)
    await task.queue_frames([TextFrame("bad"), TextFrame("good")])
    await task.stop_when_done()
    await run_bounded(task)

    assert [e.processor for e in task.errors] == ["faulty"]
    assert seen == task.errors
    assert [f.text for f in out.frames if isinstance(f, TextFrame)] == ["good"]
    assert out.types[-1] is EndFrame


async def test_fatal_error_cancels_the_pipeline() -> None:
    task, out = make_task(BadStart())
    await run_bounded(task)  # finishes on its own; nobody called cancel()

    assert len(task.errors) == 1
    assert task.errors[0].fatal
    assert out.types == [CancelFrame]


async def test_failing_error_handler_does_not_break_the_task() -> None:
    async def broken(frame: ErrorFrame) -> None:
        raise ValueError("handler bug")

    task, out = make_task(Faulty())
    task.add_error_handler(broken)
    await task.queue_frame(TextFrame("bad"))
    await task.stop_when_done()
    await run_bounded(task)

    assert len(task.errors) == 1
    assert out.types[-1] is EndFrame


async def test_slow_error_handler_does_not_block_later_system_frames() -> None:
    # The ErrorFrame reaches the task through `relay`'s system lane. A handler run
    # inline there would hold that lane, delaying every later system frame.
    started, release = asyncio.Event(), asyncio.Event()
    handled: list[ErrorFrame] = []

    async def slow_handler(frame: ErrorFrame) -> None:
        started.set()
        await release.wait()
        handled.append(frame)

    task, out = make_task(FrameProcessor(name="relay"), Faulty())
    task.add_error_handler(slow_handler)
    running = asyncio.create_task(task.run())
    await task.queue_frame(TextFrame("bad"))
    async with asyncio.timeout(WAIT_TIMEOUT):
        await started.wait()

    await task.queue_frame(UserStartedSpeakingFrame())
    await out.wait_for(UserStartedSpeakingFrame)  # not stuck behind the handler
    assert handled == []

    release.set()
    await task.stop_when_done()
    async with asyncio.timeout(WAIT_TIMEOUT):
        await running
    assert handled == task.errors


async def test_pending_error_handlers_finish_before_run_returns() -> None:
    handled: list[ErrorFrame] = []

    async def handler(frame: ErrorFrame) -> None:
        await asyncio.sleep(0)
        handled.append(frame)

    task, _ = make_task(Faulty())
    task.add_error_handler(handler)
    await task.queue_frames([TextFrame("bad"), TextFrame("bad")])
    await task.stop_when_done()
    await run_bounded(task)
    assert len(handled) == 2
