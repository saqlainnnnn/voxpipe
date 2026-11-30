"""LocalAudioTransport with a fake ``sounddevice`` module: no PortAudio, no devices."""

import asyncio
import subprocess
import sys
import threading
from typing import Any

import pytest

from tests.audio_helpers import sine
from tests.utils import harness
from voxpipe.frames import EndFrame, InputAudioRawFrame
from voxpipe.pipeline import Pipeline
from voxpipe.transports.local import LocalAudioTransport


class FakeRawStream:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.callback = kwargs["callback"]
        self.started = self.stopped = self.closed = False

    def start(self) -> None:
        self.started = True

    def stop(self) -> None:
        self.stopped = True

    def close(self) -> None:
        self.closed = True

    def tick(self, indata: bytes) -> bytearray:
        """Simulate one PortAudio callback; returns what we'd play."""
        outdata = bytearray(len(indata))
        self.callback(indata, outdata, len(indata) // 2, None, 0)
        return outdata


class FakeSoundDevice:
    def __init__(self, default_samplerate: float = 48000.0) -> None:
        self.default_samplerate = default_samplerate
        self.streams: list[FakeRawStream] = []

    def RawStream(self, **kwargs: Any) -> FakeRawStream:
        stream = FakeRawStream(**kwargs)
        self.streams.append(stream)
        return stream

    def query_devices(self, device: Any = None, kind: str | None = None) -> dict[str, Any]:
        return {"name": "fake", "default_samplerate": self.default_samplerate}


def make(sd: FakeSoundDevice, **kwargs: Any) -> LocalAudioTransport:
    return LocalAudioTransport(sounddevice_module=sd, **kwargs)


async def test_opens_one_duplex_int16_stream_with_20ms_blocks() -> None:
    sd = FakeSoundDevice()
    transport = make(sd, input_device=1, output_device=2)
    async with harness(Pipeline([transport.input(), transport.output()])) as h:
        assert len(sd.streams) == 1
        stream = sd.streams[0]
        assert stream.started
        kw = stream.kwargs
        # default: the pipeline's output rate, so playback needs no resampling
        assert (kw["samplerate"], kw["blocksize"], kw["channels"], kw["dtype"]) == (
            24000,
            480,
            1,
            "int16",
        )
        assert kw["device"] == (1, 2)
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
        assert stream.stopped and stream.closed


async def test_explicit_device_rate_wins_over_the_default() -> None:
    sd = FakeSoundDevice()
    transport = make(sd, device_rate=16000)
    async with harness(transport.input()):
        assert sd.streams[0].kwargs["samplerate"] == 16000


async def test_audio_from_the_device_thread_reaches_the_pipeline() -> None:
    sd = FakeSoundDevice()
    transport = make(sd, device_rate=48000)
    async with harness(transport.input()) as h:
        stream = sd.streams[0]
        block = sine(440, 48000, 0.02)

        def device_thread() -> None:
            for _ in range(5):
                stream.tick(block)

        thread = threading.Thread(target=device_thread)
        thread.start()
        await asyncio.to_thread(thread.join)

        frame = await h.down.wait_for(InputAudioRawFrame)
        assert frame.sample_rate == 16000
        assert len(frame.audio) == 640


async def test_written_audio_is_played_by_the_callback_and_underruns_are_silent() -> None:
    sd = FakeSoundDevice()
    transport = make(sd)  # device at the pipeline output rate: no resampling
    async with harness(transport.output()):
        stream = sd.streams[0]
        chunk = sine(440, 24000, 0.02)
        await transport.write_audio(chunk)

        assert bytes(stream.tick(bytes(960))) == chunk
        assert bytes(stream.tick(bytes(960))) == bytes(960)  # idle: silence, not an underrun
        assert transport.underruns == 0

        await transport.write_audio(chunk[:480])  # only half a block available
        played = bytes(stream.tick(bytes(960)))
        assert played == chunk[:480] + bytes(480)
        assert transport.underruns == 1


async def test_output_is_resampled_to_the_device_rate() -> None:
    sd = FakeSoundDevice()
    transport = make(sd, device_rate=48000)
    async with harness(transport.output()):
        for _ in range(10):
            await transport.write_audio(sine(440, 24000, 0.02))
        # low-latency resampling: (almost) nothing is held back in the filter
        assert transport.buffered_bytes == pytest.approx(2 * 48000 * 0.2, rel=0.01)


async def test_clear_audio_drops_unplayed_audio() -> None:
    sd = FakeSoundDevice()
    transport = make(sd)
    async with harness(transport.output()):
        await transport.write_audio(sine(440, 24000, 0.02))
        await transport.clear_audio()
        assert transport.buffered_bytes == 0
        assert bytes(sd.streams[0].tick(bytes(960))) == bytes(960)


def test_importing_the_module_does_not_import_sounddevice() -> None:
    # Unit tests and CI never need PortAudio.
    code = "import sys, voxpipe.transports.local; print('sounddevice' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"
