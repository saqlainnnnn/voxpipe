"""PCM16 helpers. PCM16 means signed 16-bit little-endian samples, mono unless stated."""

import numpy as np
import numpy.typing as npt

_BYTES_PER_SAMPLE = 2
_SCALE = 32768.0


def _check_pcm16(audio: bytes) -> None:
    if len(audio) % _BYTES_PER_SAMPLE:
        raise ValueError(f"audio length {len(audio)} is not a whole number of samples (PCM16)")


def pcm16_to_float32(audio: bytes) -> npt.NDArray[np.float32]:
    """Convert PCM16 bytes to float32 samples in [-1.0, 1.0)."""
    _check_pcm16(audio)
    return (np.frombuffer(audio, dtype="<i2").astype(np.float32) / _SCALE).astype(np.float32)


def float32_to_pcm16(samples: npt.NDArray[np.float32]) -> bytes:
    """Convert float samples to PCM16 bytes, clipping to [-1.0, 1.0]."""
    scaled = np.clip(samples.astype(np.float64) * _SCALE, -32768, 32767)
    return np.round(scaled).astype("<i2").tobytes()


def rms(audio: bytes) -> float:
    """Root-mean-square level of PCM16 audio, from 0.0 (silence) to ~1.0 (full scale)."""
    if not audio:
        return 0.0
    samples = pcm16_to_float32(audio).astype(np.float64)
    return float(np.sqrt(np.mean(samples * samples)))


def chunk_bytes(sample_rate: int, ms: int = 20, channels: int = 1) -> int:
    """Size in bytes of ``ms`` milliseconds of PCM16 audio."""
    samples, remainder = divmod(sample_rate * ms, 1000)
    if remainder:
        raise ValueError(f"{ms} ms at {sample_rate} Hz is not a whole number of samples")
    return samples * channels * _BYTES_PER_SAMPLE
