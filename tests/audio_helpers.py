"""Synthetic audio for tests: no files, no devices."""

import numpy as np


def sine(freq: float, sample_rate: int, seconds: float, amplitude: float = 0.5) -> bytes:
    """A mono PCM16 sine wave."""
    t = np.arange(int(sample_rate * seconds)) / sample_rate
    samples = amplitude * np.sin(2 * np.pi * freq * t)
    return (samples * 32767).astype("<i2").tobytes()


def dominant_frequency(audio: bytes, sample_rate: int) -> float:
    """Frequency (Hz) of the strongest FFT bin of a PCM16 signal."""
    x = np.frombuffer(audio, dtype="<i2").astype(np.float64)
    spectrum = np.abs(np.fft.rfft(x * np.hanning(len(x))))
    return float(np.fft.rfftfreq(len(x), 1 / sample_rate)[int(np.argmax(spectrum))])


def as_int16(audio: bytes) -> np.ndarray:
    return np.frombuffer(audio, dtype="<i2")
