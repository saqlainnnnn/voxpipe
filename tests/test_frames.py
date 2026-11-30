import pytest

from voxpipe.frames import (
    AudioRawFrame,
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    CancelFrame,
    ControlFrame,
    DataFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesFrame,
    OutputAudioRawFrame,
    StartFrame,
    SystemFrame,
    TextFrame,
    TranscriptionFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)


def test_ids_are_unique_and_increasing() -> None:
    a, b, c = TextFrame("a"), EndFrame(), TextFrame("c")
    assert a.id < b.id < c.id


def test_name_is_class_name_and_id() -> None:
    frame = TextFrame("hi")
    assert frame.name == f"TextFrame#{frame.id}"


def test_defaults_and_metadata_not_shared_between_frames() -> None:
    a, b = TextFrame("a"), TextFrame("b")
    a.metadata["k"] = 1
    assert b.metadata == {}
    assert a.pts is None


def test_base_fields_are_keyword_only_and_settable() -> None:
    frame = TextFrame("hi", pts=42, metadata={"lang": "en"})
    assert (frame.text, frame.pts, frame.metadata) == ("hi", 42, {"lang": "en"})


# The family decides which lane a frame is scheduled on, so it is a contract.
@pytest.mark.parametrize(
    ("frame", "family"),
    [
        (StartFrame(), SystemFrame),
        (CancelFrame(), SystemFrame),
        (ErrorFrame("boom"), SystemFrame),
        (InterruptionFrame(), SystemFrame),
        (UserStartedSpeakingFrame(), SystemFrame),
        (UserStoppedSpeakingFrame(), SystemFrame),
        (BotStartedSpeakingFrame(), SystemFrame),
        (BotStoppedSpeakingFrame(), SystemFrame),
        (TTSTextFrame("spoken"), DataFrame),
        (TextFrame("t"), DataFrame),
        (TranscriptionFrame("t"), DataFrame),
        (InputAudioRawFrame(b"\x00\x00", sample_rate=16000), DataFrame),
        (OutputAudioRawFrame(b"\x00\x00", sample_rate=24000), DataFrame),
        (LLMMessagesFrame([{"role": "user", "content": "hi"}]), DataFrame),
        (EndFrame(), ControlFrame),
        (LLMFullResponseStartFrame(), ControlFrame),
        (LLMFullResponseEndFrame(), ControlFrame),
        (TTSStartedFrame(), ControlFrame),
        (TTSStoppedFrame(), ControlFrame),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, Frame) else v.__name__,
)
def test_frame_family(frame: Frame, family: type[Frame]) -> None:
    families = {SystemFrame, DataFrame, ControlFrame}
    assert isinstance(frame, family)
    assert not any(isinstance(frame, other) for other in families - {family})


def test_tts_text_is_not_a_text_frame() -> None:
    # Already-spoken text must never be treated as new text to speak (HLD D16).
    assert not isinstance(TTSTextFrame("hello"), TextFrame)


def test_transcription_is_not_a_text_frame() -> None:
    # A TTS stage handling TextFrame must never speak user transcripts (HLD D7).
    assert not isinstance(TranscriptionFrame("hello"), TextFrame)


def test_start_frame_defaults() -> None:
    frame = StartFrame()
    assert frame.allow_interruptions is True
    assert (frame.audio_in_sample_rate, frame.audio_out_sample_rate) == (16000, 24000)


def test_error_frame_is_non_fatal_by_default() -> None:
    frame = ErrorFrame("boom")
    assert (frame.error, frame.fatal, frame.exception, frame.processor) == (
        "boom",
        False,
        None,
        None,
    )


@pytest.mark.parametrize(
    ("audio", "channels", "expected_frames"),
    [
        (b"\x00" * 320, 1, 160),  # 20 ms @ 8 kHz mono s16le
        (b"\x00" * 320, 2, 80),
        (b"", 1, 0),
    ],
)
def test_audio_num_frames(audio: bytes, channels: int, expected_frames: int) -> None:
    frame = InputAudioRawFrame(audio, sample_rate=8000, num_channels=channels)
    assert frame.num_frames == expected_frames


@pytest.mark.parametrize(("size", "channels"), [(3, 1), (6, 2)])
def test_audio_rejects_partial_samples(size: int, channels: int) -> None:
    with pytest.raises(ValueError, match="whole number of samples"):
        OutputAudioRawFrame(b"\x00" * size, sample_rate=16000, num_channels=channels)


@pytest.mark.parametrize(("sample_rate", "channels"), [(0, 1), (16000, 0)])
def test_audio_rejects_non_positive_rate_or_channels(sample_rate: int, channels: int) -> None:
    with pytest.raises(ValueError):
        InputAudioRawFrame(b"", sample_rate=sample_rate, num_channels=channels)


def test_audio_repr_omits_raw_bytes() -> None:
    frame = InputAudioRawFrame(b"\x07" * 640, sample_rate=16000)
    text = repr(frame)
    assert "\\x07" not in text
    assert "num_frames=320" in text
    assert frame.name in text


def test_input_and_output_audio_share_audio_base() -> None:
    assert issubclass(InputAudioRawFrame, AudioRawFrame)
    assert issubclass(OutputAudioRawFrame, AudioRawFrame)
