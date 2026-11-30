"""BaseTransport (input/output split) exercised through MemoryTransport."""

import asyncio

import pytest

from tests.audio_helpers import dominant_frequency, sine
from tests.utils import Capture, FakeClock, harness
from voxpipe.audio import rms
from voxpipe.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    OutputAudioRawFrame,
    StartFrame,
    TextFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSTextFrame,
)
from voxpipe.pipeline import Pipeline
from voxpipe.processors import FrameDirection
from voxpipe.transports import MemoryTransport, TransportParams

UP = FrameDirection.UPSTREAM
CHUNK_24K = 960  # 20 ms at 24 kHz, PCM16
CHUNK_16K = 640  # 20 ms at 16 kHz, PCM16


def audio_frame(ms: int, rate: int = 24000, freq: float = 440) -> OutputAudioRawFrame:
    return OutputAudioRawFrame(sine(freq, rate, ms / 1000), sample_rate=rate)


# ── shared connection ─────────────────────────────────────────────────────


async def test_connection_is_opened_once_and_closed_by_the_last_side() -> None:
    transport = MemoryTransport()
    inp, out = transport.input(), transport.output()
    assert transport.input() is inp and transport.output() is out  # cached

    async with harness(Pipeline([inp, out])) as h:
        assert (transport.connect_calls, transport.disconnect_calls) == (1, 0)
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)
        assert (transport.connect_calls, transport.disconnect_calls) == (1, 1)
    assert transport.disconnect_calls == 1  # cleanup doesn't release twice


async def test_connection_is_released_on_cancel_and_on_cleanup() -> None:
    transport = MemoryTransport()
    async with harness(Pipeline([transport.input(), transport.output()])):
        assert transport.connect_calls == 1
    assert transport.disconnect_calls == 1  # never stopped: cleanup releases


# ── input side ────────────────────────────────────────────────────────────


async def test_input_is_resampled_and_sliced_into_20ms_frames() -> None:
    transport = MemoryTransport()
    async with harness(transport.input()) as h:
        audio = sine(1000, 48000, 0.2)
        for i in range(0, len(audio), 1234):  # odd sizes, device-like
            transport.feed_input(audio[i : i + 1234], sample_rate=48000)
        await h.send(EndFrame())
        await h.down.wait_for(EndFrame)

    frames = [f for f in h.down.frames if isinstance(f, InputAudioRawFrame)]
    assert frames, "no audio frames"
    assert all(len(f.audio) == CHUNK_16K and f.sample_rate == 16000 for f in frames)
    total = b"".join(f.audio for f in frames)
    assert len(total) // 2 == pytest.approx(16000 * 0.2, abs=320)  # within one chunk
    assert dominant_frequency(total, 16000) == pytest.approx(1000, abs=10)


async def test_input_fed_before_start_is_ignored() -> None:
    transport = MemoryTransport()
    async with harness(transport.input(), start=False) as h:
        transport.feed_input(sine(440, 16000, 0.1), sample_rate=16000)
        await h.send(StartFrame(), EndFrame())
        await h.down.wait_for(EndFrame)
    assert InputAudioRawFrame not in h.down.types


# ── output side ───────────────────────────────────────────────────────────


async def test_output_is_rechunked_to_20ms_and_the_tail_is_padded() -> None:
    transport = MemoryTransport()
    async with harness(transport.output()) as h:
        await h.send(TTSStartedFrame(), audio_frame(70), TTSStoppedFrame())
        await h.down.wait_for(TTSStoppedFrame)
    # 70 ms → three full chunks plus one padded chunk
    assert transport.chunks_written == [CHUNK_24K] * 4
    assert transport.output_audio().endswith(b"\x00" * (CHUNK_24K // 2))


async def test_output_resamples_to_the_pipeline_output_rate() -> None:
    transport = MemoryTransport()
    async with harness(transport.output()) as h:
        await h.send(audio_frame(200, rate=16000, freq=500), TTSStoppedFrame())
        await h.down.wait_for(TTSStoppedFrame)
    out = transport.output_audio()
    assert dominant_frequency(out, 24000) == pytest.approx(500, abs=10)
    # The resampler's filter tail must be flushed, not lost: the signal reaches the very
    # end of its 200 ms (4800 samples). Zero-padding of the last chunk must not hide a gap.
    last_10ms = out[2 * 4560 : 2 * 4800]
    assert rms(last_10ms) > 0.3  # a 0.5-amplitude sine has rms ~0.35


async def test_output_is_paced_in_real_time_after_the_prebuffer() -> None:
    clock = FakeClock(start=100.0)
    transport = MemoryTransport(TransportParams(output_prebuffer_ms=60), clock=clock)
    async with harness(transport.output()) as h:
        await h.send(audio_frame(200), TTSStoppedFrame())
        await h.down.wait_for(TTSStoppedFrame)
    # chunk i is due at 100 + 0.02*i, written up to 60 ms early
    expected = [max(100.0, 100.0 + 0.02 * i - 0.06) for i in range(10)]
    assert transport.written_at == pytest.approx(expected)


async def test_bot_speaking_frames_go_both_ways_around_the_audio() -> None:
    transport = MemoryTransport()
    async with harness(transport.output()) as h:
        await h.send(TTSStartedFrame(), audio_frame(40), TTSStoppedFrame())
        await h.down.wait_for(BotStoppedSpeakingFrame)
        assert h.up.types == [BotStartedSpeakingFrame, BotStoppedSpeakingFrame]
        assert h.down.types == [
            StartFrame,
            TTSStartedFrame,
            BotStartedSpeakingFrame,
            TTSStoppedFrame,
            BotStoppedSpeakingFrame,
        ]


async def test_frames_are_forwarded_only_after_the_audio_before_them_played() -> None:
    transport = MemoryTransport()
    seen: list[tuple[str, int]] = []

    class Spy(Capture):
        async def route(self, frame: Frame, direction: FrameDirection) -> None:
            if isinstance(frame, TTSTextFrame):
                seen.append((frame.text, len(transport.chunks_written)))
            await super().route(frame, direction)

    spy = Spy(forward=True)
    async with harness(Pipeline([transport.output(), spy])) as h:
        await h.send(audio_frame(100), TTSTextFrame("one"), audio_frame(60), TTSTextFrame("two"))
        await h.down.wait_for(TTSTextFrame)
        await h.send(TTSStoppedFrame())
        await h.down.wait_for(TTSStoppedFrame)
    assert seen == [("one", 5), ("two", 8)]


async def test_upstream_frames_are_not_queued_behind_audio() -> None:
    clock = FakeClock(gated=True)
    transport = MemoryTransport(clock=clock)
    async with harness(transport.output()) as h:
        await h.send(audio_frame(1000))
        await clock.blocked.wait()  # player is mid-stream
        await h.send(TextFrame("feedback"), direction=UP)  # a *data* frame
        await h.up.wait_for(TextFrame)
        clock.release.set()


async def test_interruption_drops_queued_audio_and_text_then_recovers() -> None:
    clock = FakeClock(gated=True)
    transport = MemoryTransport(TransportParams(output_prebuffer_ms=60), clock=clock)
    async with harness(transport.output()) as h:
        await h.send(TTSStartedFrame(), audio_frame(1000), TTSTextFrame("stale"))
        await clock.blocked.wait()  # current chunk + 60 ms prebuffer written, rest queued
        assert len(transport.chunks_written) == 4

        await h.send(InterruptionFrame())
        await h.down.wait_for(BotStoppedSpeakingFrame)
        assert transport.clear_calls == 1
        assert len(transport.chunks_written) == 4
        assert TTSTextFrame not in h.down.types
        assert h.up.types == [BotStartedSpeakingFrame, BotStoppedSpeakingFrame]

        # fresh audio after the interruption plays normally
        clock.gated = False
        clock.release.set()
        await h.send(TTSStartedFrame(), audio_frame(40), TTSTextFrame("fresh"), TTSStoppedFrame())
        await h.down.wait_for(TTSTextFrame)
        await h.down.wait_for(TTSStoppedFrame)
    assert len(transport.chunks_written) == 6
    assert [f.text for f in h.down.frames if isinstance(f, TTSTextFrame)] == ["fresh"]
    assert h.up.types.count(BotStartedSpeakingFrame) == 2


async def test_end_frame_plays_out_queued_audio_first() -> None:
    clock = FakeClock()
    transport = MemoryTransport(clock=clock)
    async with harness(transport.output()) as h:
        await h.send(TTSStartedFrame(), audio_frame(200), EndFrame())
        await h.down.wait_for(EndFrame)
        assert len(transport.chunks_written) == 10
        assert h.down.types[-2:] == [BotStoppedSpeakingFrame, EndFrame]
        assert transport.disconnect_calls == 1


async def test_output_is_quiet_and_cheap_with_no_audio() -> None:
    transport = MemoryTransport()
    async with harness(transport.output()) as h:
        await h.send(TTSTextFrame("no audio"), EndFrame())
        await h.down.wait_for(EndFrame)
    assert transport.chunks_written == []
    assert BotStartedSpeakingFrame not in h.down.types


async def test_no_tasks_leak_after_cleanup() -> None:
    before = asyncio.all_tasks()
    clock = FakeClock(gated=True)
    transport = MemoryTransport(clock=clock)
    async with harness(Pipeline([transport.input(), transport.output()])) as h:
        await h.send(audio_frame(500))
        await clock.blocked.wait()  # player stuck mid-stream when cleanup runs
    assert asyncio.all_tasks() == before
