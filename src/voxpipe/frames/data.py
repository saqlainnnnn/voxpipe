"""Data frames: ordered content."""

from dataclasses import dataclass
from typing import Any

from voxpipe.frames.base import DataFrame

_BYTES_PER_SAMPLE = 2  # signed 16-bit little-endian PCM


@dataclass
class TextFrame(DataFrame):
    """A chunk of text, e.g. an LLM token stream destined for TTS."""

    text: str


@dataclass
class TTSTextFrame(DataFrame):
    """Text whose synthesized audio precedes this frame in the stream.

    The output transport forwards it only once that audio has played, so whoever
    receives it downstream knows the text was actually spoken. Deliberately *not*
    a ``TextFrame`` subclass: spoken text must never be treated as new text to speak.
    """

    text: str


@dataclass
class TranscriptionFrame(DataFrame):
    """Text transcribed from user speech.

    Deliberately *not* a ``TextFrame`` subclass, so stages that handle ``TextFrame``
    (like TTS) never mistake user speech for bot output.
    """

    text: str
    user_id: str = ""
    timestamp: str = ""
    final: bool = True


@dataclass
class AudioRawFrame(DataFrame):
    """Raw PCM audio (s16le, interleaved channels)."""

    audio: bytes
    sample_rate: int
    num_channels: int = 1

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.sample_rate <= 0:
            raise ValueError(f"sample_rate must be positive, got {self.sample_rate}")
        if self.num_channels <= 0:
            raise ValueError(f"num_channels must be positive, got {self.num_channels}")
        if len(self.audio) % (_BYTES_PER_SAMPLE * self.num_channels) != 0:
            raise ValueError(
                f"audio length {len(self.audio)} is not a whole number of samples "
                f"for {self.num_channels} channel(s) of 16-bit PCM"
            )

    @property
    def num_frames(self) -> int:
        """Number of audio frames (samples per channel)."""
        return len(self.audio) // (_BYTES_PER_SAMPLE * self.num_channels)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(name={self.name!r}, pts={self.pts}, "
            f"sample_rate={self.sample_rate}, num_channels={self.num_channels}, "
            f"num_frames={self.num_frames})"
        )


@dataclass(repr=False)
class InputAudioRawFrame(AudioRawFrame):
    """Audio captured from the user (microphone side)."""


@dataclass(repr=False)
class OutputAudioRawFrame(AudioRawFrame):
    """Audio to be played to the user (speaker side)."""


@dataclass
class LLMMessagesFrame(DataFrame):
    """A full list of chat messages to send to an LLM."""

    messages: list[dict[str, Any]]
