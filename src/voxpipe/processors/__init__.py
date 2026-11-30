"""Frame processors: the stages a pipeline is made of."""

from voxpipe.processors.frame_processor import (
    FrameDirection,
    FrameProcessor,
    PassThroughProcessor,
    ProcessorState,
)

__all__ = ["FrameDirection", "FrameProcessor", "PassThroughProcessor", "ProcessorState"]
