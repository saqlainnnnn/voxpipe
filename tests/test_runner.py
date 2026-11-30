import asyncio
import os
import signal
import sys

import pytest

from tests.utils import WAIT_TIMEOUT, Capture
from voxpipe.frames import CancelFrame, StartFrame
from voxpipe.pipeline import Pipeline, PipelineRunner, PipelineTask

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals only")


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
async def test_signal_cancels_the_running_task(sig: signal.Signals) -> None:
    out = Capture(name="out", forward=True)
    task = PipelineTask(Pipeline([out]))
    running = asyncio.create_task(PipelineRunner().run(task))
    await out.wait_for(StartFrame)

    os.kill(os.getpid(), sig)

    async with asyncio.timeout(WAIT_TIMEOUT):
        await running
    assert out.types == [StartFrame, CancelFrame]


async def test_signal_handlers_are_removed_after_run() -> None:
    original = signal.getsignal(signal.SIGINT)
    task = PipelineTask(Pipeline([]))
    await task.stop_when_done()
    await PipelineRunner().run(task)
    assert signal.getsignal(signal.SIGINT) is original


async def test_handle_signals_false_installs_nothing() -> None:
    loop = asyncio.get_running_loop()
    out = Capture(name="out", forward=True)
    task = PipelineTask(Pipeline([out]))
    running = asyncio.create_task(PipelineRunner(handle_signals=False).run(task))
    await out.wait_for(StartFrame)
    assert loop.remove_signal_handler(signal.SIGINT) is False  # nothing was installed
    await task.cancel()
    await running


async def test_second_signal_forces_exit() -> None:
    runner = PipelineRunner()
    task = PipelineTask(Pipeline([]))
    running = asyncio.create_task(runner.run(task))
    await asyncio.sleep(0)

    runner._on_signal(task, signal.SIGINT)  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(KeyboardInterrupt):
        runner._on_signal(task, signal.SIGINT)  # pyright: ignore[reportPrivateUsage]
    await running
