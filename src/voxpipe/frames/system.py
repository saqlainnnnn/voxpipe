"""System frames: high priority, processed ahead of queued data/control frames."""

from dataclasses import dataclass

from voxpipe.frames.base import SystemFrame


@dataclass
class StartFrame(SystemFrame):
    """First frame through a pipeline; carries pipeline-wide parameters."""

    allow_interruptions: bool = True
    audio_in_sample_rate: int = 16000
    audio_out_sample_rate: int = 24000


@dataclass
class CancelFrame(SystemFrame):
    """Stop immediately, discarding any queued work."""


@dataclass
class ErrorFrame(SystemFrame):
    """An error raised by a processor. Travels upstream to the pipeline task."""

    error: str
    exception: BaseException | None = None
    fatal: bool = False
    """If true, the pipeline task cancels the pipeline."""
    processor: str | None = None
    """Name of the processor that reported the error."""


@dataclass
class InterruptionFrame(SystemFrame):
    """Abort in-flight work and flush queued data/control frames (barge-in)."""


@dataclass
class UserStartedSpeakingFrame(SystemFrame):
    """The user started speaking (typically emitted by a VAD)."""


@dataclass
class UserStoppedSpeakingFrame(SystemFrame):
    """The user stopped speaking."""


@dataclass
class BotStartedSpeakingFrame(SystemFrame):
    """The output transport started playing bot audio. Pushed both up- and downstream."""


@dataclass
class BotStoppedSpeakingFrame(SystemFrame):
    """The output transport stopped playing bot audio. Pushed both up- and downstream."""
