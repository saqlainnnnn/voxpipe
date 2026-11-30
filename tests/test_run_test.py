"""The run_test helper itself: it must catch wrong sequences, not just pass right ones."""

import pytest

from tests.utils import run_test
from voxpipe.frames import EndFrame, ErrorFrame, Frame, StartFrame, TextFrame
from voxpipe.processors import FrameDirection, FrameProcessor


class Upper(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            frame = TextFrame(frame.text.upper())
        await self.push_frame(frame, direction)


class Faulty(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        raise RuntimeError("boom")


async def test_returns_frames_for_content_assertions() -> None:
    down, up = await run_test(
        Upper(),
        frames_to_send=[TextFrame("hi"), TextFrame("there")],
        expected_down=[TextFrame, TextFrame],
    )
    assert [f.text for f in down if isinstance(f, TextFrame)] == ["HI", "THERE"]
    assert up == []


async def test_upstream_injection_and_capture() -> None:
    _, up = await run_test(
        Upper(),
        frames_to_send=[(TextFrame("back"), FrameDirection.UPSTREAM)],
        expected_down=[],
        expected_up=[TextFrame],
    )
    assert isinstance(up[0], TextFrame)
    assert up[0].text == "BACK"


async def test_error_frames_are_captured_upstream() -> None:
    await run_test(
        Faulty(),
        frames_to_send=[TextFrame("x")],
        expected_down=[],
        expected_up=[ErrorFrame],
    )


async def test_lifecycle_frames_can_be_included() -> None:
    await run_test(
        Upper(),
        frames_to_send=[TextFrame("x")],
        expected_down=[StartFrame, TextFrame, EndFrame],
        ignore_lifecycle=False,
    )


async def test_fails_on_wrong_sequence() -> None:
    with pytest.raises(AssertionError, match="downstream"):
        await run_test(Upper(), frames_to_send=[TextFrame("x")], expected_down=[])
