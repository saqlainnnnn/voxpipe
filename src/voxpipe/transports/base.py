"""Transports: the boundary between a pipeline and the outside world.

A transport owns one connection (a device, a socket, memory) and exposes two
processors that share it: ``input()`` at the head of the pipeline and ``output()``
at the tail. Concrete transports subclass ``BaseTransport`` and implement the four
connection methods; the input/output processors work for any transport.

See docs/design/hld.md §14 and lld.md §16.
"""

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass

from voxpipe.audio import AudioChunker, StreamResampler, chunk_bytes
from voxpipe.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    CancelFrame,
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    OutputAudioRawFrame,
    StartFrame,
    TTSStoppedFrame,
)
from voxpipe.processors import FrameDirection, FrameProcessor
from voxpipe.utils.clock import Clock, LoopClock
from voxpipe.utils.ids import next_id
from voxpipe.utils.tasks import cancel_and_wait

CHUNK_MS = 20
_CHUNK_SECS = CHUNK_MS / 1000


@dataclass(frozen=True, kw_only=True)
class TransportParams:
    audio_in_enabled: bool = True
    audio_out_enabled: bool = True
    output_prebuffer_ms: int = 60
    """How far ahead of real time playback may run (absorbs device-clock jitter)."""


class BaseTransport(ABC):
    """One connection, shared by an input and an output processor."""

    def __init__(
        self,
        params: TransportParams | None = None,
        *,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        self.params = params or TransportParams()
        self.name = name or f"{type(self).__name__}#{next_id()}"
        self.clock: Clock = clock or LoopClock()
        self._input: BaseInputTransport | None = None
        self._output: BaseOutputTransport | None = None
        self._holders: set[FrameProcessor] = set()
        self._lock = asyncio.Lock()

    def input(self) -> "BaseInputTransport":
        """The processor that brings outside audio into the pipeline (created once)."""
        if self._input is None:
            self._input = BaseInputTransport(self, name=f"{self.name}:input")
        return self._input

    def output(self) -> "BaseOutputTransport":
        """The processor that plays pipeline audio to the outside (created once)."""
        if self._output is None:
            self._output = BaseOutputTransport(self, name=f"{self.name}:output")
        return self._output

    # ── shared connection (called by the input/output processors) ─────────

    async def attach(self, holder: FrameProcessor, start: StartFrame) -> None:
        """Register a user of the connection; the first one opens it."""
        async with self._lock:
            if holder in self._holders:
                return
            if not self._holders:
                await self.connect(start)
            self._holders.add(holder)

    async def detach(self, holder: FrameProcessor) -> None:
        """Unregister a user; the last one closes the connection. Idempotent."""
        async with self._lock:
            if holder not in self._holders:
                return
            self._holders.discard(holder)
            if not self._holders:
                await self.disconnect()

    # ── implemented by concrete transports ────────────────────────────────

    @abstractmethod
    async def connect(self, start: StartFrame) -> None:
        """Open the connection. Feed captured audio to ``self.input().feed_audio``."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Close the connection."""

    @abstractmethod
    async def write_audio(self, chunk: bytes) -> None:
        """Play one 20 ms PCM16 chunk at the output rate. Must not block for long."""

    @abstractmethod
    async def clear_audio(self) -> None:
        """Discard audio written but not yet played (interruption)."""


class BaseInputTransport(FrameProcessor):
    """Resamples incoming audio to the pipeline input rate and pushes 20 ms frames."""

    def __init__(self, transport: BaseTransport, *, name: str | None = None) -> None:
        super().__init__(name=name)
        self._transport = transport
        self._raw: asyncio.Queue[tuple[bytes, int] | None] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._accepting = False
        self._rate = 16000
        self._chunker = AudioChunker(chunk_bytes(self._rate, CHUNK_MS))
        self._resamplers: dict[int, StreamResampler] = {}

    @property
    def sample_rate(self) -> int:
        """The pipeline's input sample rate (from the StartFrame)."""
        return self._rate

    def feed_audio(self, audio: bytes, sample_rate: int) -> None:
        """Hand captured audio to the pipeline. Call from the event loop thread only.

        Audio fed before the processor started, or after it stopped, is dropped.
        """
        if self._accepting and self._transport.params.audio_in_enabled:
            self._raw.put_nowait((audio, sample_rate))

    async def on_start(self, frame: StartFrame) -> None:
        self._rate = frame.audio_in_sample_rate
        self._chunker = AudioChunker(chunk_bytes(self._rate, CHUNK_MS))
        await self._transport.attach(self, frame)
        self._accepting = True
        self._task = asyncio.create_task(self._run(), name=f"{self.name}:capture")

    async def on_stop(self, frame: EndFrame) -> None:
        # Graceful: process everything already fed, then stop.
        self._accepting = False
        if self._task is not None:
            self._raw.put_nowait(None)
            await self._task
            self._task = None
        await self._transport.detach(self)

    async def on_cancel(self, frame: CancelFrame) -> None:
        await self._shutdown()

    async def cleanup(self) -> None:
        await super().cleanup()
        await self._shutdown()

    async def handle_audio_chunk(self, chunk: bytes) -> None:
        """Called for every 20 ms chunk at the pipeline rate. Extended by VAD (Phase 2)."""
        await self.push_frame(InputAudioRawFrame(chunk, sample_rate=self._rate))

    async def _run(self) -> None:
        while (item := await self._raw.get()) is not None:
            audio, rate = item
            for chunk in self._chunker.push(self._resampler(rate).process(audio)):
                await self.handle_audio_chunk(chunk)

    def _resampler(self, rate: int) -> StreamResampler:
        if rate not in self._resamplers:
            self._resamplers[rate] = StreamResampler(rate, self._rate)
        return self._resamplers[rate]

    async def _shutdown(self) -> None:
        self._accepting = False
        await cancel_and_wait(self._task)
        self._task = None
        await self._transport.detach(self)


class _Drained:
    """Playback-queue marker: set once everything queued before it has played."""

    def __init__(self) -> None:
        self.event = asyncio.Event()


type _PlaybackItem = bytes | tuple[Frame, FrameDirection] | _Drained


class BaseOutputTransport(FrameProcessor):
    """Plays audio at real-time pace and keeps other frames in order behind it.

    Audio is re-chunked to 20 ms and queued for a *player* task, together with every
    other downstream frame in arrival order. The player writes each chunk at its
    real-time slot (this pacing is the pipeline's backpressure, HLD D6) and forwards
    other frames only once the audio queued before them has been written. So a
    ``TTSTextFrame`` reaches the next processor only after its audio was played (D12).
    """

    def __init__(self, transport: BaseTransport, *, name: str | None = None) -> None:
        super().__init__(name=name)
        self._transport = transport
        self._playback: asyncio.Queue[_PlaybackItem] = asyncio.Queue()
        self._player: asyncio.Task[None] | None = None
        self._speaking = False
        self._next_due = 0.0
        self._rate = 24000
        self._chunker = AudioChunker(chunk_bytes(self._rate, CHUNK_MS))
        self._resamplers: dict[int, StreamResampler] = {}

    @property
    def sample_rate(self) -> int:
        """The pipeline's output sample rate (from the StartFrame)."""
        return self._rate

    async def on_start(self, frame: StartFrame) -> None:
        self._rate = frame.audio_out_sample_rate
        self._chunker = AudioChunker(chunk_bytes(self._rate, CHUNK_MS))
        await self._transport.attach(self, frame)
        self._start_player()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if direction is FrameDirection.UPSTREAM:
            await self.push_frame(frame, direction)  # feedback is never held behind audio
        elif isinstance(frame, OutputAudioRawFrame):
            if self._transport.params.audio_out_enabled:
                audio = self._resampler(frame.sample_rate).process(frame.audio)
                for chunk in self._chunker.push(audio):
                    self._playback.put_nowait(chunk)
        else:
            self._flush_tail()
            self._playback.put_nowait((frame, direction))

    async def on_interruption(self, frame: InterruptionFrame) -> None:
        await cancel_and_wait(self._player)
        self._playback = asyncio.Queue()  # queued audio *and* the frames behind it
        self._chunker.reset()
        for resampler in self._resamplers.values():
            resampler.reset()
        await self._transport.clear_audio()
        await self._set_speaking(False)
        self._start_player()

    async def on_stop(self, frame: EndFrame) -> None:
        self._flush_tail()
        drained = _Drained()
        self._playback.put_nowait(drained)
        await drained.event.wait()
        await self._set_speaking(False)
        await self._shutdown()

    async def on_cancel(self, frame: CancelFrame) -> None:
        await self._shutdown()
        await self._transport.clear_audio()

    async def cleanup(self) -> None:
        await super().cleanup()
        await self._shutdown()

    # ── player ─────────────────────────────────────────────────────────────

    def _start_player(self) -> None:
        self._player = asyncio.create_task(self._play_loop(), name=f"{self.name}:player")

    async def _play_loop(self) -> None:
        while True:
            item = await self._playback.get()
            if isinstance(item, bytes):
                await self._play(item)
            elif isinstance(item, _Drained):
                item.event.set()
            else:
                frame, direction = item
                await self.push_frame(frame, direction)
                if isinstance(frame, TTSStoppedFrame):
                    await self._set_speaking(False)

    async def _play(self, chunk: bytes) -> None:
        clock = self._transport.clock
        if not self._speaking:
            await self._set_speaking(True)
            self._next_due = clock.now()
        now = clock.now()
        if now > self._next_due + _CHUNK_SECS:
            self._next_due = now  # underrun: re-anchor instead of bursting to catch up
        prebuffer = self._transport.params.output_prebuffer_ms / 1000
        await clock.sleep_until(self._next_due - prebuffer)
        await self._transport.write_audio(chunk)
        self._next_due += _CHUNK_SECS

    async def _set_speaking(self, speaking: bool) -> None:
        if speaking == self._speaking:
            return
        self._speaking = speaking
        frame_type = BotStartedSpeakingFrame if speaking else BotStoppedSpeakingFrame
        await self.push_frame(frame_type(), FrameDirection.DOWNSTREAM)
        await self.push_frame(frame_type(), FrameDirection.UPSTREAM)

    # ── helpers ────────────────────────────────────────────────────────────

    def _flush_tail(self) -> None:
        """Queue all audio received so far, before a non-audio frame is queued behind it.

        Resampler filters hold back a few ms of audio until more input arrives; at the
        end of an utterance that tail must be flushed or it would never play.
        """
        for resampler in self._resamplers.values():
            for chunk in self._chunker.push(resampler.flush()):
                self._playback.put_nowait(chunk)
        if (tail := self._chunker.flush(pad=True)) is not None:
            self._playback.put_nowait(tail)

    def _resampler(self, rate: int) -> StreamResampler:
        if rate not in self._resamplers:
            self._resamplers[rate] = StreamResampler(rate, self._rate)
        return self._resamplers[rate]

    async def _shutdown(self) -> None:
        await cancel_and_wait(self._player)
        self._player = None
        await self._transport.detach(self)
