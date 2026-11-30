"""Pipeline: an ordered chain of processors that is itself a processor.

Internally a pipeline links ``source -> p1 -> ... -> pn -> sink``. The pipeline, its
source and its sink are pass-through routers (no queues, no tasks), so nesting a
pipeline inside another adds no latency and no place for frames to wait.

Routing (see docs/design/lld.md §4):

- a frame entering the pipeline DOWNSTREAM goes to ``source`` and on to ``p1``;
- a frame entering UPSTREAM goes to ``sink`` and back to ``pn``;
- a frame leaving ``source`` UPSTREAM or ``sink`` DOWNSTREAM exits through the
  pipeline's own neighbours.
"""

from collections.abc import Sequence

from voxpipe.frames import Frame
from voxpipe.processors import FrameDirection, FrameProcessor, PassThroughProcessor


class _PipelineSource(PassThroughProcessor):
    def __init__(self, pipeline: "Pipeline") -> None:
        super().__init__(name=f"{pipeline.name}:source")
        self._pipeline = pipeline

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        if direction is FrameDirection.DOWNSTREAM:
            await self.push_frame(frame, direction)
        else:
            await self._pipeline.push_frame(frame, direction)


class _PipelineSink(PassThroughProcessor):
    def __init__(self, pipeline: "Pipeline") -> None:
        super().__init__(name=f"{pipeline.name}:sink")
        self._pipeline = pipeline

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        if direction is FrameDirection.UPSTREAM:
            await self.push_frame(frame, direction)
        else:
            await self._pipeline.push_frame(frame, direction)


class Pipeline(PassThroughProcessor):
    """An ordered chain of processors usable anywhere a single processor is."""

    def __init__(self, processors: Sequence[FrameProcessor], *, name: str | None = None) -> None:
        super().__init__(name=name)
        self._processors = list(processors)
        self._source = _PipelineSource(self)
        self._sink = _PipelineSink(self)
        tail: FrameProcessor = self._source
        for processor in self._processors:
            tail = tail.link(processor)
        tail.link(self._sink)

    @property
    def processors(self) -> list[FrameProcessor]:
        """Direct children, in order (nested pipelines are not expanded)."""
        return list(self._processors)

    async def setup(self) -> None:
        for processor in self._processors:
            await processor.setup()
        await super().setup()

    async def cleanup(self) -> None:
        for processor in self._processors:
            await processor.cleanup()
        await super().cleanup()

    async def route(self, frame: Frame, direction: FrameDirection) -> None:
        entry = self._source if direction is FrameDirection.DOWNSTREAM else self._sink
        await entry.queue_frame(frame, direction)
