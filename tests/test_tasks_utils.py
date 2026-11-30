import asyncio
import contextlib

import pytest

from voxpipe.utils.tasks import cancel_and_wait


async def _forever() -> None:
    await asyncio.Event().wait()


async def test_cancels_and_awaits_the_task() -> None:
    task = asyncio.create_task(_forever())
    await asyncio.sleep(0)  # let it start
    await cancel_and_wait(task)
    assert task.cancelled()


async def test_none_and_finished_tasks_are_ignored() -> None:
    done = asyncio.create_task(asyncio.sleep(0))
    await done
    await cancel_and_wait(None)
    await cancel_and_wait(done)


async def test_does_not_raise_when_caller_was_cancelled_earlier() -> None:
    # Regression: run() catches its own cancellation, then cleans up its children.
    # The earlier cancellation must not make cleanup re-raise the child's CancelledError.
    async def caller() -> bool:
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(1)
        # cancelling() is still 1 here
        child = asyncio.create_task(_forever())
        await asyncio.sleep(0)
        await cancel_and_wait(child)
        return child.cancelled()

    assert await asyncio.create_task(caller()) is True


async def test_raises_when_caller_is_cancelled_while_waiting() -> None:
    release = asyncio.Event()
    child_cancelled = asyncio.Event()

    async def slow_to_cancel() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            child_cancelled.set()
            await release.wait()  # cleanup that takes a while
            raise

    child = asyncio.create_task(slow_to_cancel())
    await asyncio.sleep(0)
    waiter = asyncio.create_task(cancel_and_wait(child))
    await child_cancelled.wait()

    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
