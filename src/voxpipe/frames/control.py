"""Control frames: ordered with data frames on the data lane."""

from dataclasses import dataclass

from voxpipe.frames.base import ControlFrame


@dataclass
class EndFrame(ControlFrame):
    """Graceful stop: processed only after every frame queued before it."""


@dataclass
class LLMFullResponseStartFrame(ControlFrame):
    """Marks the start of a complete LLM response."""


@dataclass
class LLMFullResponseEndFrame(ControlFrame):
    """Marks the end of a complete LLM response."""


@dataclass
class TTSStartedFrame(ControlFrame):
    """TTS started producing audio for an utterance."""


@dataclass
class TTSStoppedFrame(ControlFrame):
    """TTS finished producing audio for an utterance."""
