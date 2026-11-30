"""Echo: the smallest useful voxpipe pipeline.

    PipelineTask ──▶ UppercaseProcessor ──▶ PrintSink

Each line of text becomes a ``TextFrame``, is upper-cased by one processor and printed
by the next. No audio or network is involved; this shows the engine on its own.

Usage::

    uv run python examples/01_echo.py "hello voxpipe" "second line"
    uv run python examples/01_echo.py -i          # type lines; Ctrl-D ends, Ctrl-C cancels
    uv run python examples/01_echo.py -v hi       # also log lifecycle events (-vv: every hop)
"""

import argparse
import asyncio
import sys
from typing import TYPE_CHECKING

from loguru import logger

if TYPE_CHECKING:
    from loguru import Record

from voxpipe.frames import Frame, TextFrame
from voxpipe.pipeline import Pipeline, PipelineRunner, PipelineTask
from voxpipe.processors import FrameDirection, FrameProcessor

DEFAULT_TEXT = ["hello from voxpipe", "frames flow downstream in order"]


class UppercaseProcessor(FrameProcessor):
    """Upper-cases every TextFrame; forwards everything else untouched."""

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            frame = TextFrame(frame.text.upper())
        await self.push_frame(frame, direction)


class PrintSink(FrameProcessor):
    """Prints and consumes TextFrames; forwards everything else."""

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            print(f"echo: {frame.text}", flush=True)
            return
        await self.push_frame(frame, direction)


async def feed_stdin(task: PipelineTask) -> None:
    """Queue one TextFrame per line typed on stdin; stop gracefully at EOF (Ctrl-D)."""
    loop = asyncio.get_running_loop()
    lines: asyncio.Queue[str] = asyncio.Queue()
    fd = sys.stdin.fileno()
    loop.add_reader(fd, lambda: lines.put_nowait(sys.stdin.readline()))
    try:
        while line := await lines.get():  # "" means EOF
            if text := line.strip():
                await task.queue_frame(TextFrame(text))
    finally:
        loop.remove_reader(fd)
    await task.stop_when_done()


def _log_format(record: "Record") -> str:
    # voxpipe binds `processor=` (processors) or `task=` (PipelineTask) on its loggers.
    extra = record["extra"]
    who = extra.get("processor") or extra.get("task") or record["name"]
    return "{time:HH:mm:ss.SSS} {level:<7} " + f"{who:<24}" + " {message}\n{exception}"


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("text", nargs="*", help="lines to echo (default: a short demo)")
    parser.add_argument("-i", "--interactive", action="store_true", help="read lines from stdin")
    parser.add_argument(
        "-v", "--verbose", action="count", default=0, help="-v: lifecycle logs, -vv: every frame"
    )
    return parser.parse_args(argv)


async def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    # The library never configures logging; applications do.
    logger.remove()
    level = ["WARNING", "DEBUG", "TRACE"][min(args.verbose, 2)]
    logger.add(sys.stderr, level=level, format=_log_format)

    task = PipelineTask(Pipeline([UppercaseProcessor(name="upper"), PrintSink(name="print")]))

    feeder: asyncio.Task[None] | None = None
    if args.interactive:
        feeder = asyncio.create_task(feed_stdin(task))
    else:
        await task.queue_frames(TextFrame(t) for t in (args.text or DEFAULT_TEXT))
        await task.stop_when_done()

    try:
        await PipelineRunner().run(task)
    finally:
        if feeder is not None:
            feeder.cancel()


if __name__ == "__main__":
    asyncio.run(main())
