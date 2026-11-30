"""PipelineTask: runs one pipeline from StartFrame to EndFrame or CancelFrame.

The task wraps the pipeline between two lane-less endpoints::

    _TaskSource -> pipeline -> _TaskSink

- ``_TaskSource`` receives everything travelling upstream out of the pipeline and
  turns ``ErrorFrame``s into task errors (fatal ones cancel the pipeline).
- ``_TaskSink`` receives everything travelling downstream out of the pipeline; an
  ``EndFrame`` or ``CancelFrame`` arriving there means the pipeline is finished.

See docs/design/lld.md §5.
"""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from loguru import logger

from voxpipe.frames import CancelFrame, EndFrame, ErrorFrame, Frame, StartFrame
from voxpipe.processors import FrameDirection, FrameProcessor, PassThroughProcessor
from voxpipe.utils.ids import next_id
from voxpipe.utils.tasks import cancel_and_wait

type ErrorHandler = Callable[[ErrorFrame], Awaitable[None]]


@dataclass(frozen=True, kw_only=True)
class PipelineParams:
    """Pipeline-wide settings, delivered to every processor in the ``StartFrame``."""

    allow_interruptions: bool = True
    audio_in_sample_rate: int = 16000
    audio_out_sample_rate: int = 24000


class _TaskSource(PassThroughProcessor):
    def __init__(self, task: "PipelineTask") -> None:
        super().__init__(name=f"{task.name}:source")
        self._task = task

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        if direction is FrameDirection.DOWNSTREAM:
            await self.push_frame(frame, direction)
        elif isinstance(frame, ErrorFrame):
            await self._task._on_error(frame)  # pyright: ignore[reportPrivateUsage]
        else:
            self._log.trace("upstream {} reached the task; dropping", frame.name)


class _TaskSink(PassThroughProcessor):
    def __init__(self, task: "PipelineTask") -> None:
        super().__init__(name=f"{task.name}:sink")
        self._task = task

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        if direction is FrameDirection.UPSTREAM:
            await self.push_frame(frame, direction)
        elif isinstance(frame, EndFrame | CancelFrame):
            self._task._on_finished(frame)  # pyright: ignore[reportPrivateUsage]
        else:
            self._log.trace("downstream {} reached the task; dropping", frame.name)


class PipelineTask:
    """Runs a pipeline once: start, feed frames, stop or cancel, collect errors."""

    def __init__(
        self,
        pipeline: FrameProcessor,
        *,
        params: PipelineParams | None = None,
        cancel_timeout: float = 5.0,
    ) -> None:
        self._name = f"PipelineTask#{next_id()}"
        self._pipeline = pipeline
        self._params = params or PipelineParams()
        self._cancel_timeout = cancel_timeout
        self._source = _TaskSource(self)
        self._sink = _TaskSink(self)
        self._source.link(pipeline).link(self._sink)

        self._input: asyncio.Queue[Frame] = asyncio.Queue()
        self._done = asyncio.Event()
        self._errors: list[ErrorFrame] = []
        self._error_handlers: list[ErrorHandler] = []
        self._background: set[asyncio.Task[None]] = set()
        self._ran = self._cancelling = self._finished = False
        self._log = logger.bind(task=self._name)

    # ── properties ─────────────────────────────────────────────────────────

    @property
    def name(self) -> str:
        return self._name

    @property
    def params(self) -> PipelineParams:
        return self._params

    @property
    def errors(self) -> list[ErrorFrame]:
        """Every ``ErrorFrame`` that reached the task, in arrival order."""
        return list(self._errors)

    @property
    def finished(self) -> bool:
        """True once ``run()`` has cleaned up."""
        return self._finished

    # ── public API ─────────────────────────────────────────────────────────

    def add_error_handler(self, handler: ErrorHandler) -> None:
        """Call ``handler`` for every ``ErrorFrame`` that reaches the task.

        Each call runs as its own background task, so a slow handler never holds up the
        pipeline. ``run()`` waits up to ``cancel_timeout`` for pending handlers before it
        returns, then cancels any still running.
        """
        self._error_handlers.append(handler)

    async def queue_frame(self, frame: Frame) -> None:
        """Queue ``frame`` to be sent downstream (after ``StartFrame``, in order)."""
        self._input.put_nowait(frame)

    async def queue_frames(self, frames: Iterable[Frame]) -> None:
        for frame in frames:
            await self.queue_frame(frame)

    async def stop_when_done(self) -> None:
        """Stop gracefully once every frame queued so far has been processed."""
        await self.queue_frame(EndFrame())

    async def cancel(self) -> None:
        """Stop now, discarding queued work. Idempotent; waits up to ``cancel_timeout``."""
        if self._finished or self._cancelling:
            return
        self._cancelling = True
        if not self._ran:
            self._done.set()  # run() will return without starting the pipeline
            return
        self._log.debug("cancelling")
        await self._source.queue_frame(CancelFrame())
        try:
            async with asyncio.timeout(self._cancel_timeout):
                await self._done.wait()
        except TimeoutError:
            self._log.warning(
                "CancelFrame did not reach the end within {}s; forcing cleanup",
                self._cancel_timeout,
            )
            self._done.set()

    async def run(self) -> None:
        """Run the pipeline until it stops or is cancelled. Can only be called once.

        Does not raise on pipeline errors (see ``errors``). If the task running
        ``run()`` is itself cancelled, the pipeline is cancelled and the
        ``CancelledError`` propagates.
        """
        if self._ran:
            raise RuntimeError(f"{self._name}.run() can only be called once")
        self._ran = True
        feeder: asyncio.Task[None] | None = None
        await self._pipeline.setup()
        try:
            if not self._cancelling:
                p = self._params
                start = StartFrame(
                    allow_interruptions=p.allow_interruptions,
                    audio_in_sample_rate=p.audio_in_sample_rate,
                    audio_out_sample_rate=p.audio_out_sample_rate,
                )
                await self._source.queue_frame(start)  # before the feeder: always first
                feeder = asyncio.create_task(self._feed(), name=f"{self._name}:feeder")
                self._log.debug("running")
            await self._done.wait()
        except asyncio.CancelledError:
            self._log.debug("run() cancelled; cancelling pipeline")
            await self.cancel()
            raise
        finally:
            await cancel_and_wait(feeder)
            await self._drain_background()
            await self._pipeline.cleanup()
            self._finished = True
            self._log.debug("finished with {} error(s)", len(self._errors))

    # ── internals ──────────────────────────────────────────────────────────

    async def _feed(self) -> None:
        while True:
            frame = await self._input.get()
            await self._source.queue_frame(frame)

    def _on_finished(self, frame: EndFrame | CancelFrame) -> None:
        self._log.debug("{} reached the end of the pipeline", frame.name)
        self._done.set()

    async def _on_error(self, frame: ErrorFrame) -> None:
        self._errors.append(frame)
        self._log.warning(
            "{} error from {}: {}",
            "fatal" if frame.fatal else "non-fatal",
            frame.processor,
            frame.error,
        )
        # Nothing here is awaited: we are running inside a processor's system lane.
        # A slow handler would hold up every later system frame, and cancel() waits
        # for a CancelFrame that has to pass through this very lane.
        for handler in self._error_handlers:
            self._spawn(self._run_handler(handler, frame))
        if frame.fatal:
            self._spawn(self.cancel())

    async def _run_handler(self, handler: ErrorHandler, frame: ErrorFrame) -> None:
        try:
            await handler(frame)
        except Exception:
            self._log.exception("error handler failed")

    async def _drain_background(self) -> None:
        """Let pending handlers finish (bounded by ``cancel_timeout``), then cancel the rest."""
        pending = set(self._background)
        if pending:
            _, still_running = await asyncio.wait(pending, timeout=self._cancel_timeout)
            if still_running:
                self._log.warning("cancelling {} background task(s)", len(still_running))
            for task in still_running:
                await cancel_and_wait(task)

    def _spawn(self, coro: Awaitable[None]) -> None:
        async def wrapper() -> None:
            await coro

        task = asyncio.create_task(wrapper(), name=f"{self._name}:background")
        self._background.add(task)
        task.add_done_callback(self._background.discard)
