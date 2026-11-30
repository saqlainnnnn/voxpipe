"""Streaming resampling of PCM16 audio."""

from typing import Literal

import numpy as np
import soxr  # pyright: ignore[reportMissingTypeStubs]  (soxr ships no py.typed)

from voxpipe.audio.pcm import _check_pcm16  # pyright: ignore[reportPrivateUsage]

type Quality = Literal["QQ", "LQ", "MQ", "HQ", "VHQ"]


class StreamResampler:
    """Resamples a continuous PCM16 mono stream delivered in arbitrary-sized chunks.

    The filter state carries over between chunks, so chunk boundaries don't click
    (stateless per-chunk resampling would). Use one instance per stream.
    """

    def __init__(self, in_rate: int, out_rate: int, *, quality: Quality = "HQ") -> None:
        self.in_rate = in_rate
        self.out_rate = out_rate
        self._quality: Quality = quality
        self._stream = self._new_stream() if in_rate != out_rate else None

    def _new_stream(self) -> soxr.ResampleStream:
        return soxr.ResampleStream(
            self.in_rate, self.out_rate, 1, dtype="int16", quality=self._quality
        )

    def process(self, audio: bytes) -> bytes:
        """Resample the next chunk. Output may be shorter or longer than proportional."""
        _check_pcm16(audio)
        if self._stream is None:
            return audio
        samples = np.frombuffer(audio, dtype="<i2")
        return self._stream.resample_chunk(samples).astype("<i2").tobytes()

    def flush(self) -> bytes:
        """End of stream: return the samples still held in the filter."""
        if self._stream is None:
            return b""
        tail = self._stream.resample_chunk(np.zeros(0, dtype="<i2"), last=True)
        self._stream = self._new_stream()
        return tail.astype("<i2").tobytes()

    def reset(self) -> None:
        """Drop all state, e.g. after an interruption discarded the rest of the stream."""
        if self._stream is not None:
            self._stream = self._new_stream()
