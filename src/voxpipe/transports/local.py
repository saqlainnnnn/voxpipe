"""LocalAudioTransport: the computer's microphone and speakers, via sounddevice/PortAudio.

This is the one place voxpipe runs code off the event loop (HLD §14): PortAudio calls
``_callback`` on its own audio thread. The callback only copies bytes. Captured audio is
handed to the loop with ``loop.call_soon_threadsafe``; audio to play is taken from a
lock-guarded byte buffer that ``write_audio`` fills from the loop.

``sounddevice`` is imported when the transport connects, never at module import, so
nothing else in voxpipe needs PortAudio. Install with ``uv sync --extra local`` plus the
system PortAudio library (``sudo apt install libportaudio2`` on Debian/Ubuntu).
"""

import asyncio
import contextlib
import importlib
import threading
from typing import Any

from loguru import logger

from voxpipe.audio import StreamResampler, chunk_bytes
from voxpipe.frames import StartFrame
from voxpipe.transports.base import CHUNK_MS, BaseTransport, TransportParams
from voxpipe.utils.clock import Clock

type Device = int | str | None


class LocalAudioTransport(BaseTransport):
    """One duplex PortAudio stream (16-bit mono) shared by input and output."""

    def __init__(
        self,
        params: TransportParams | None = None,
        *,
        input_device: Device = None,
        output_device: Device = None,
        device_rate: int | None = None,
        clock: Clock | None = None,
        name: str | None = None,
        sounddevice_module: Any = None,
    ) -> None:
        """
        Args:
            input_device / output_device: sounddevice device index or name (None: default).
            device_rate: stream sample rate. Default: the pipeline's output rate, so
                playback needs no resampling (PortAudio/PulseAudio convert for the
                device). Input is resampled to the pipeline input rate either way.
            sounddevice_module: injected stand-in for ``sounddevice`` (tests).
        """
        super().__init__(params, clock=clock, name=name)
        self._input_device = input_device
        self._output_device = output_device
        self._requested_rate = device_rate
        self._sd = sounddevice_module
        self._stream: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._rate = 0
        self._out_resampler: StreamResampler | None = None
        self._out_buffer = bytearray()  # guarded by _lock; drained by the audio thread
        self._buffer_lock = threading.Lock()  # base class owns self._lock (asyncio)
        self.underruns = 0
        self._log = logger.bind(processor=self.name)

    @property
    def buffered_bytes(self) -> int:
        """Audio written but not yet played, in bytes at the device rate."""
        with self._buffer_lock:
            return len(self._out_buffer)

    async def connect(self, start: StartFrame) -> None:
        sd = self._sd or importlib.import_module("sounddevice")
        self._loop = asyncio.get_running_loop()
        self._rate = self._requested_rate or start.audio_out_sample_rate
        # "QQ" holds back ~0.1 ms (HQ: ~25 ms, which would never play at the end of a
        # reply, since write_audio has no end-of-stream signal). Unused at the default rate.
        self._out_resampler = StreamResampler(start.audio_out_sample_rate, self._rate, quality="QQ")
        self._stream = sd.RawStream(
            samplerate=self._rate,
            blocksize=chunk_bytes(self._rate, CHUNK_MS) // 2,
            channels=1,
            dtype="int16",
            device=(self._input_device, self._output_device),
            callback=self._callback,
        )
        self._stream.start()
        self._log.info("audio stream open at {} Hz", self._rate)

    async def disconnect(self) -> None:
        if self._stream is not None:
            self._stream.stop()
            self._stream.close()
            self._stream = None
            self._log.info("audio stream closed ({} underruns)", self.underruns)

    async def write_audio(self, chunk: bytes) -> None:
        assert self._out_resampler is not None, "write_audio before connect"
        audio = self._out_resampler.process(chunk)
        with self._buffer_lock:
            self._out_buffer += audio

    async def clear_audio(self) -> None:
        with self._buffer_lock:
            self._out_buffer.clear()
        if self._out_resampler is not None:
            self._out_resampler.reset()

    # ── PortAudio thread ───────────────────────────────────────────────────

    def _callback(self, indata: Any, outdata: Any, frames: int, time: Any, status: Any) -> None:
        loop = self._loop
        if loop is not None and self.params.audio_in_enabled:
            with contextlib.suppress(RuntimeError):  # loop already closed during shutdown
                loop.call_soon_threadsafe(self.input().feed_audio, bytes(indata), self._rate)
        wanted = len(outdata)
        with self._buffer_lock:
            take = min(wanted, len(self._out_buffer))
            outdata[:take] = self._out_buffer[:take]
            del self._out_buffer[:take]
        if take < wanted:
            outdata[take:] = bytes(wanted - take)
            if take:
                self.underruns += 1  # ran dry mid-playback (not just idle silence)
