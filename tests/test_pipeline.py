import asyncio

import pytest

from tests.utils import harness
from voxpipe.frames import EndFrame, ErrorFrame, Frame, StartFrame, TextFrame
from voxpipe.pipeline import Pipeline
from voxpipe.processors import FrameDirection, FrameProcessor, ProcessorState

DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


class Tag(FrameProcessor):
    """Appends its tag to every TextFrame passing through, in either direction."""

    def __init__(self, tag: str) -> None:
        super().__init__(name=f"tag-{tag}")
        self.tag = tag

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            frame = TextFrame(frame.text + self.tag)
        await self.push_frame(frame, direction)


class Faulty(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        raise RuntimeError("inner failure")


async def test_downstream_frames_visit_children_in_order() -> None:
    async with harness(Pipeline([Tag("a"), Tag("b"), Tag("c")])) as h:
        await h.send(TextFrame(">"))
        assert (await h.down.wait_for(TextFrame)).text == ">abc"


async def test_upstream_frames_visit_children_in_reverse_order() -> None:
    async with harness(Pipeline([Tag("a"), Tag("b"), Tag("c")])) as h:
        await h.send(TextFrame("<"), direction=UP)
        assert (await h.up.wait_for(TextFrame)).text == "<cba"
        assert h.down.types == [StartFrame]


async def test_empty_pipeline_passes_frames_both_ways() -> None:
    async with harness(Pipeline([])) as h:
        await h.send(TextFrame("down"))
        await h.send(TextFrame("up"), direction=UP)
        assert (await h.down.wait_for(TextFrame)).text == "down"
        assert (await h.up.wait_for(TextFrame)).text == "up"


async def test_nested_pipelines_behave_like_a_flat_chain() -> None:
    inner = Pipeline([Tag("b"), Pipeline([Tag("c")]), Tag("d")])
    async with harness(Pipeline([Tag("a"), inner, Tag("e")])) as h:
        await h.send(TextFrame(">"))
        await h.send(TextFrame("<"), direction=UP)
        assert (await h.down.wait_for(TextFrame)).text == ">abcde"
        assert (await h.up.wait_for(TextFrame)).text == "<edcba"


async def test_error_inside_nested_pipeline_reaches_outside_upstream() -> None:
    faulty = Faulty(name="deep")
    async with harness(Pipeline([Tag("a"), Pipeline([faulty])])) as h:
        await h.send(TextFrame("x"))
        error = await h.up.wait_for(ErrorFrame)
        assert error.processor == "deep"


async def test_lifecycle_reaches_every_nested_child() -> None:
    leaves = [Tag("a"), Tag("b"), Tag("c")]
    pipeline = Pipeline([leaves[0], Pipeline([leaves[1], Pipeline([leaves[2]])])])
    async with harness(pipeline) as h:
        assert [p.state for p in leaves] == [ProcessorState.RUNNING] * 3
        await h.send(TextFrame("1"), TextFrame("2"), EndFrame())
        await h.down.wait_for(EndFrame)
        assert h.down.types == [StartFrame, TextFrame, TextFrame, EndFrame]
        assert [p.state for p in leaves] == [ProcessorState.STOPPED] * 3
    assert [p.state for p in leaves] == [ProcessorState.CLOSED] * 3


async def test_pipelines_add_no_tasks_of_their_own() -> None:
    # Each working processor owns a system and a data task; routers own none.
    before = len(asyncio.all_tasks())
    pipeline = Pipeline([Tag("a"), Pipeline([Tag("b"), Pipeline([])])])
    async with harness(pipeline):
        assert len(asyncio.all_tasks()) - before == 2 * 2
    assert len(asyncio.all_tasks()) == before


def test_processors_lists_direct_children() -> None:
    a, b = Tag("a"), Tag("b")
    inner = Pipeline([b])
    assert Pipeline([a, inner]).processors == [a, inner]


def test_same_processor_cannot_be_in_two_pipelines() -> None:
    shared = Tag("x")
    Pipeline([shared])
    with pytest.raises(ValueError):
        Pipeline([shared])
