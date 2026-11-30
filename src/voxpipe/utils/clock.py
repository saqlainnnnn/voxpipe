"""Clocks for real-time pacing. Tests substitute a virtual clock."""

import asyncio
from typing import Protocol


class Clock(Protocol):
    def now(self) -> float:
        """Current time in seconds (monotonic)."""
        ...

    async def sleep_until(self, deadline: float) -> None:
        """Return once ``now() >= deadline`` (immediately if already past)."""
        ...


class LoopClock:
    """The running event loop's monotonic clock."""

    def now(self) -> float:
        return asyncio.get_running_loop().time()

    async def sleep_until(self, deadline: float) -> None:
        delay = deadline - self.now()
        if delay > 0:
            await asyncio.sleep(delay)
