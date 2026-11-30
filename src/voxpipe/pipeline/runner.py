"""PipelineRunner: runs a PipelineTask as the program's main job, handling OS signals."""

import asyncio
import signal
from collections.abc import Callable
from typing import Any

from loguru import logger

from voxpipe.pipeline.task import PipelineTask

_SIGNALS = (signal.SIGINT, signal.SIGTERM)


class PipelineRunner:
    """Run a task; the first SIGINT/SIGTERM cancels it, a second one forces exit."""

    def __init__(self, *, handle_signals: bool = True) -> None:
        self._handle_signals = handle_signals
        self._signal_count = 0
        self._cancel_tasks: set[asyncio.Task[None]] = set()

    async def run(self, task: PipelineTask) -> None:
        loop = asyncio.get_running_loop()
        previous: dict[signal.Signals, signal.Handlers | Callable[..., Any] | int | None] = {}
        if self._handle_signals:
            for sig in _SIGNALS:
                handler = signal.getsignal(sig)
                try:
                    loop.add_signal_handler(sig, self._on_signal, task, sig)
                    previous[sig] = handler
                except (NotImplementedError, RuntimeError):  # e.g. Windows, non-main thread
                    logger.warning("cannot install a handler for {}; running without it", sig.name)
        try:
            await task.run()
        finally:
            for sig, handler in previous.items():
                loop.remove_signal_handler(sig)
                # remove_signal_handler resets to the default; put back whatever was
                # there before (e.g. asyncio.run's own SIGINT handler).
                if handler is not None:
                    signal.signal(sig, handler)
        if task.errors:
            logger.warning("{} finished with {} error(s)", task.name, len(task.errors))

    def _on_signal(self, task: PipelineTask, sig: signal.Signals) -> None:
        self._signal_count += 1
        if self._signal_count > 1:
            logger.warning("received {} again; forcing exit", sig.name)
            raise KeyboardInterrupt
        logger.info("received {}; cancelling {}", sig.name, task.name)
        cancel = asyncio.get_running_loop().create_task(task.cancel())
        self._cancel_tasks.add(cancel)
        cancel.add_done_callback(self._cancel_tasks.discard)
