"""FrameProcessor: the unit of work in a pipeline.

Each processor owns two *lanes* (see docs/design/hld.md §3 and lld.md §3):

- the **system lane** (queue + task) handles ``SystemFrame``s as soon as they arrive,
  including lifecycle frames, and is the only code that cancels the data task;
- the **data lane** (queue + task) runs ``process_frame`` on data and control frames
  strictly in arrival order.

Lifecycle frames (Start, End, Cancel, Interruption) are handled and forwarded by the
framework. Subclasses customise behaviour through ``process_frame`` and the ``on_*`` hooks.
"""

import asyncio
import enum
from collections.abc import Awaitable, Callable

from loguru import logger

from voxpipe.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InterruptionFrame,
    StartFrame,
    SystemFrame,
)
from voxpipe.utils.ids import next_id
from voxpipe.utils.tasks import cancel_and_wait


class FrameDirection(enum.Enum):
    """Direction a frame travels: DOWNSTREAM is source → sink, UPSTREAM is sink → source."""

    DOWNSTREAM = enum.auto()
    UPSTREAM = enum.auto()


class ProcessorState(enum.Enum):
    """Lifecycle state of a processor."""

    CREATED = enum.auto()
    """Constructed; ``setup()`` not yet called."""
    READY = enum.auto()
    """System lane running, waiting for a ``StartFrame``."""
    RUNNING = enum.auto()
    """Started; both lanes running."""
    STOPPING = enum.auto()
    """``EndFrame`` reached the data lane; ``on_stop`` is running."""
    STOPPED = enum.auto()
    """Stopped gracefully. Data is dropped; system frames are only forwarded."""
    CANCELLED = enum.auto()
    """Cancelled. Data is dropped; system frames are only forwarded."""
    CLOSED = enum.auto()
    """``cleanup()`` ran; every frame is dropped."""


type _QueueItem = tuple[Frame, FrameDirection]

_FINISHED = (ProcessorState.STOPPED, ProcessorState.CANCELLED)


class FrameProcessor:
    """Base class for every pipeline stage.

    The default ``process_frame`` forwards each frame unchanged in the direction it was
    travelling, so ``FrameProcessor()`` on its own is an identity stage.
    """

    def __init__(self, *, name: str | None = None) -> None:
        self._name = name or f"{type(self).__name__}#{next_id()}"
        self._prev: FrameProcessor | None = None
        self._next: FrameProcessor | None = None
        self._state = ProcessorState.CREATED
        self._system_queue: asyncio.Queue[_QueueItem] = asyncio.Queue()
        self._data_queue: asyncio.Queue[_QueueItem] = asyncio.Queue()
        self._system_task: asyncio.Task[None] | None = None
        self._data_task: asyncio.Task[None] | None = None
        self._pending_interruptions = 0
        self._log = logger.bind(processor=self._name)

    def __repr__(self) -> str:
        return f"<{self._name} {self._state.name}>"

    # ── properties ─────────────────────────────────────────────────────────

    @property
    def name(self) -> str:
        return self._name

    @property
    def state(self) -> ProcessorState:
        return self._state

    @property
    def prev(self) -> "FrameProcessor | None":
        return self._prev

    @property
    def next(self) -> "FrameProcessor | None":
        return self._next

    # ── wiring ─────────────────────────────────────────────────────────────

    def link(self, nxt: "FrameProcessor") -> "FrameProcessor":
        """Link ``self -> nxt`` (both directions) and return ``nxt`` so calls chain."""
        if self._next is not None:
            raise ValueError(f"{self._name} is already linked to {self._next.name}")
        if nxt._prev is not None:
            raise ValueError(f"{nxt.name} is already linked from {nxt._prev.name}")
        self._next = nxt
        nxt._prev = self
        return nxt

    # ── framework API ──────────────────────────────────────────────────────

    async def setup(self) -> None:
        """Start the system lane. Idempotent."""
        if self._state is not ProcessorState.CREATED:
            return
        self._system_task = asyncio.create_task(self._system_loop(), name=f"{self._name}:system")
        self._state = ProcessorState.READY
        self._log.debug("setup")

    async def cleanup(self) -> None:
        """Cancel both lanes and wait for them to finish. Idempotent."""
        if self._state is ProcessorState.CLOSED:
            return
        await cancel_and_wait(self._data_task)
        await cancel_and_wait(self._system_task)
        self._data_task = self._system_task = None
        self._state = ProcessorState.CLOSED
        self._log.debug("cleanup")

    async def queue_frame(
        self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
    ) -> None:
        """Hand ``frame`` to this processor. Never waits for it to be processed.

        An ``InterruptionFrame`` flushes the data queue *here*, synchronously, so only
        frames queued before it are dropped. Anything queued after it, even before the
        system lane gets to run, is kept.
        """
        is_system = isinstance(frame, SystemFrame)
        if self._state is ProcessorState.CLOSED or (self._state in _FINISHED and not is_system):
            self._log.debug("dropping {} in state {}", frame.name, self._state.name)
            return
        if isinstance(frame, InterruptionFrame) and self._state is ProcessorState.RUNNING:
            self._begin_interruption()
        queue = self._system_queue if is_system else self._data_queue
        queue.put_nowait((frame, direction))

    # ── subclass API ───────────────────────────────────────────────────────

    async def push_frame(
        self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
    ) -> None:
        """Send ``frame`` to the next (downstream) or previous (upstream) processor."""
        target = self._next if direction is FrameDirection.DOWNSTREAM else self._prev
        if target is None:
            self._log.trace("no {} neighbour; dropping {}", direction.name, frame.name)
            return
        self._log.trace("{} {} -> {}", direction.name, frame.name, target.name)
        await target.queue_frame(frame, direction)

    async def push_error(
        self, error: str, *, exception: BaseException | None = None, fatal: bool = False
    ) -> None:
        """Report an error upstream, towards the pipeline task."""
        frame = ErrorFrame(error, exception=exception, fatal=fatal, processor=self._name)
        await self.push_frame(frame, FrameDirection.UPSTREAM)

    # ── override points ────────────────────────────────────────────────────

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        """Handle a non-lifecycle frame. The default forwards it unchanged."""
        await self.push_frame(frame, direction)

    async def on_start(self, frame: StartFrame) -> None:
        """Called once when the processor starts. Raising here is a fatal error."""

    async def on_stop(self, frame: EndFrame) -> None:
        """Called after all earlier data is processed; may push final frames."""

    async def on_cancel(self, frame: CancelFrame) -> None:
        """Called after in-flight and queued work has been discarded."""

    async def on_interruption(self, frame: InterruptionFrame) -> None:
        """Called after in-flight and queued work has been discarded; the processor keeps running.

        Runs *before* the data lane restarts, so no new frame is processed until it returns.
        Extend this to abort work held outside the data lane (streams, buffers, playback).
        """

    # ── system lane ────────────────────────────────────────────────────────

    async def _system_loop(self) -> None:
        while True:
            frame, direction = await self._system_queue.get()
            if self._state in _FINISHED:
                await self.push_frame(frame, direction)
                continue
            match frame:
                case StartFrame():
                    await self._handle_start(frame, direction)
                case CancelFrame():
                    await self._handle_cancel(frame, direction)
                case InterruptionFrame():
                    await self._handle_interruption(frame, direction)
                case _:
                    await self._call_safely(self.process_frame, frame, direction)

    async def _handle_start(self, frame: StartFrame, direction: FrameDirection) -> None:
        if self._state is not ProcessorState.READY:
            self._log.warning("ignoring duplicate {}", frame.name)
            return
        try:
            await self.on_start(frame)
        except Exception as e:
            self._log.opt(exception=e).error("on_start failed")
            await self.push_error(f"{self._name} failed to start: {e!r}", exception=e, fatal=True)
            return
        self._state = ProcessorState.RUNNING
        self._start_data_task()
        self._log.debug("started")
        await self.push_frame(frame, direction)

    async def _handle_cancel(self, frame: CancelFrame, direction: FrameDirection) -> None:
        await cancel_and_wait(self._data_task)
        self._data_task = None
        self._data_queue = asyncio.Queue()
        self._state = ProcessorState.CANCELLED
        self._log.debug("cancelled")
        await self._call_safely(self.on_cancel, frame)
        await self.push_frame(frame, direction)

    async def _handle_interruption(
        self, frame: InterruptionFrame, direction: FrameDirection
    ) -> None:
        # The queue was already flushed in queue_frame (see _begin_interruption).
        if self._pending_interruptions:
            self._pending_interruptions -= 1
            await cancel_and_wait(self._data_task)  # the frame that was in flight
            self._log.debug("interrupted")
            await self._call_safely(self.on_interruption, frame)
            # With another interruption still pending, its handler restarts the lane;
            # restarting now would let us start frames that interruption must cancel.
            if not self._pending_interruptions and self._state is ProcessorState.RUNNING:
                self._start_data_task()
        await self.push_frame(frame, direction)

    def _begin_interruption(self) -> None:
        """Synchronous part of an interruption, run inside ``queue_frame``."""
        self._pending_interruptions += 1
        # Stop the data task from picking up anything new. This only *requests*
        # cancellation; _handle_interruption waits for it to finish.
        task = self._data_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()
        kept = [item for item in _drain(self._data_queue) if isinstance(item[0], EndFrame)]
        for item in kept:  # losing EndFrame would make graceful stop hang
            self._data_queue.put_nowait(item)

    # ── data lane ──────────────────────────────────────────────────────────

    def _start_data_task(self) -> None:
        self._data_task = asyncio.create_task(self._data_loop(), name=f"{self._name}:data")

    async def _data_loop(self) -> None:
        while True:
            frame, direction = await self._data_queue.get()
            if isinstance(frame, EndFrame):
                # Set synchronously after get(): an interruption can no longer flush the EndFrame.
                self._state = ProcessorState.STOPPING
                await self._call_safely(self.on_stop, frame)
                await self.push_frame(frame, direction)
                self._state = ProcessorState.STOPPED
                self._log.debug("stopped")
                return
            await self._call_safely(self.process_frame, frame, direction)

    # ── helpers ────────────────────────────────────────────────────────────

    async def _call_safely[*Ts](self, fn: Callable[[*Ts], Awaitable[None]], *args: *Ts) -> None:
        """Run ``fn``; turn any ``Exception`` into an upstream ``ErrorFrame``."""
        try:
            await fn(*args)
        except Exception as e:
            self._log.opt(exception=e).error("error in {}", fn.__name__)
            await self.push_error(f"{self._name}.{fn.__name__}: {e!r}", exception=e)


class PassThroughProcessor(FrameProcessor):
    """A processor with no lanes: ``queue_frame`` calls ``route`` inline in the caller's task.

    Used for routing glue (pipeline and task endpoints) that must add no latency and no
    place for frames to wait. ``route`` must not block.
    """

    async def setup(self) -> None:
        self._state = ProcessorState.READY

    async def cleanup(self) -> None:
        self._state = ProcessorState.CLOSED

    async def queue_frame(
        self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
    ) -> None:
        await self.route(frame, direction)

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        """Decide where ``frame`` goes. The default forwards it in its direction."""
        await self.push_frame(frame, direction)


def _drain(queue: asyncio.Queue[_QueueItem]) -> list[_QueueItem]:
    items: list[_QueueItem] = []
    while not queue.empty():
        items.append(queue.get_nowait())
    return items
