import numpy as np
import pytest

from tests.audio_helpers import as_int16, dominant_frequency, sine
from voxpipe.audio import StreamResampler, chunk_bytes


def resample_all(resampler: StreamResampler, audio: bytes, chunk: int | None = None) -> bytes:
    if chunk is None:
        return resampler.process(audio) + resampler.flush()
    parts = [resampler.process(audio[i : i + chunk]) for i in range(0, len(audio), chunk)]
    return b"".join(parts) + resampler.flush()


def test_equal_rates_are_an_identity() -> None:
    audio = sine(440, 16000, 0.1)
    resampler = StreamResampler(16000, 16000)
    assert resampler.process(audio) == audio
    assert resampler.flush() == b""


@pytest.mark.parametrize(("in_rate", "out_rate"), [(16000, 24000), (24000, 16000), (48000, 16000)])
def test_frequency_and_duration_are_preserved(in_rate: int, out_rate: int) -> None:
    audio = sine(1000, in_rate, 1.0)
    out = resample_all(StreamResampler(in_rate, out_rate), audio)
    assert len(out) // 2 == pytest.approx(out_rate, rel=0.01)  # 1 second of samples
    assert dominant_frequency(out, out_rate) == pytest.approx(1000, abs=5)


def test_streaming_in_20ms_chunks_matches_one_shot() -> None:
    audio = sine(700, 24000, 0.5)
    one_shot = as_int16(resample_all(StreamResampler(24000, 16000), audio))
    chunked = as_int16(
        resample_all(StreamResampler(24000, 16000), audio, chunk=chunk_bytes(24000, 20))
    )
    assert len(chunked) == len(one_shot)
    assert np.max(np.abs(chunked.astype(int) - one_shot.astype(int))) <= 2


def test_no_clicks_at_chunk_boundaries() -> None:
    # A 300 Hz sine at amplitude 0.5 changes by at most ~2*pi*300/16000*0.5*32767 per sample.
    audio = sine(300, 24000, 0.5)
    out = as_int16(resample_all(StreamResampler(24000, 16000), audio, chunk=chunk_bytes(24000, 20)))
    steady = out[200:-200].astype(int)  # skip filter warm-up and tail
    max_step = 2 * np.pi * 300 / 16000 * 0.5 * 32767
    assert np.max(np.abs(np.diff(steady))) <= max_step * 1.1


def test_reset_drops_filter_state() -> None:
    audio = sine(500, 16000, 0.2)
    used = StreamResampler(16000, 24000)
    used.process(sine(3000, 16000, 0.2))
    used.reset()
    assert resample_all(used, audio) == resample_all(StreamResampler(16000, 24000), audio)


def test_rejects_partial_samples() -> None:
    with pytest.raises(ValueError):
        StreamResampler(16000, 24000).process(b"\x00")
