"""asyncio task helpers."""

import asyncio
from typing import Any


async def cancel_and_wait(task: "asyncio.Task[Any] | None") -> None:
    """Cancel ``task`` and wait for it to finish, without swallowing our own cancellation.

    The child's ``CancelledError`` is suppressed. It is re-raised only if the *caller* was
    cancelled while waiting; a cancellation the caller already handled earlier is ignored.
    """
    if task is None or task.done():
        return
    current = asyncio.current_task()
    pending_before = current.cancelling() if current is not None else 0
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        if current is not None and current.cancelling() > pending_before:
            raise
