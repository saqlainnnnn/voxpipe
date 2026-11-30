import numpy as np
import pytest

from tests.audio_helpers import sine
from voxpipe.audio import chunk_bytes, float32_to_pcm16, pcm16_to_float32, rms


def test_pcm16_to_float32_scales_full_range() -> None:
    audio = np.array([-32768, 0, 16384, 32767], dtype="<i2").tobytes()
    out = pcm16_to_float32(audio)
    assert out.dtype == np.float32
    assert out.tolist() == pytest.approx([-1.0, 0.0, 0.5, 32767 / 32768])


def test_pcm16_to_float32_empty() -> None:
    out = pcm16_to_float32(b"")
    assert out.dtype == np.float32
    assert out.size == 0


def test_pcm16_rejects_partial_samples() -> None:
    with pytest.raises(ValueError, match="whole number of samples"):
        pcm16_to_float32(b"\x00")


def test_float32_to_pcm16_clips_out_of_range_values() -> None:
    out = float32_to_pcm16(np.array([1.5, -1.5, 0.5, 0.0], dtype=np.float32))
    assert np.frombuffer(out, dtype="<i2").tolist() == [32767, -32768, 16384, 0]


def test_pcm_round_trip_is_lossless() -> None:
    audio = sine(440, 16000, 0.1)
    assert float32_to_pcm16(pcm16_to_float32(audio)) == audio


@pytest.mark.parametrize(
    ("audio", "expected"),
    [
        (b"", 0.0),
        (bytes(640), 0.0),
        (np.array([32767, -32768] * 100, dtype="<i2").tobytes(), 1.0),  # full-scale square
    ],
)
def test_rms_of_known_signals(audio: bytes, expected: float) -> None:
    assert rms(audio) == pytest.approx(expected, abs=1e-3)


def test_rms_of_sine_is_amplitude_over_root_two() -> None:
    assert rms(sine(1000, 16000, 0.5, amplitude=0.5)) == pytest.approx(0.5 / np.sqrt(2), rel=1e-2)


@pytest.mark.parametrize(
    ("rate", "ms", "channels", "expected"),
    [(16000, 20, 1, 640), (24000, 20, 1, 960), (48000, 10, 2, 1920), (22050, 20, 1, 882)],
)
def test_chunk_bytes(rate: int, ms: int, channels: int, expected: int) -> None:
    assert chunk_bytes(rate, ms, channels) == expected


def test_chunk_bytes_rejects_fractional_samples() -> None:
    with pytest.raises(ValueError):
        chunk_bytes(11025, 20)  # 220.5 samples
