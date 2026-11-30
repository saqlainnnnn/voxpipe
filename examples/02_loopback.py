"""Loopback: hear your own voice after a round trip through a voxpipe pipeline.

    mic ──▶ transport.input() ──▶ MicToSpeaker ──▶ transport.output() ──▶ speaker

Input is captured on PortAudio's thread, resampled to 16 kHz and sliced into 20 ms
frames; the output side resamples to 24 kHz and plays at real-time pace. **Use
headphones**, or the speaker feeds back into the mic.

Needs the ``local`` extra and the PortAudio system library::

    uv sync --extra local
    sudo apt install libportaudio2          # Debian/Ubuntu/WSL2
    uv run python examples/02_loopback.py --list-devices
    uv run python examples/02_loopback.py --seconds 10 -v
"""

import argparse
import asyncio
import sys

from loguru import logger

from voxpipe.frames import Frame, InputAudioRawFrame, OutputAudioRawFrame
from voxpipe.pipeline import Pipeline, PipelineRunner, PipelineTask
from voxpipe.processors import FrameDirection, FrameProcessor


class MicToSpeaker(FrameProcessor):
    """Turns captured audio into audio to play; forwards everything else."""

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, InputAudioRawFrame):
            frame = OutputAudioRawFrame(frame.audio, sample_rate=frame.sample_rate)
        await self.push_frame(frame, direction)


def parse_device(value: str) -> int | str:
    return int(value) if value.isdigit() else value


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Play the microphone back through a pipeline.")
    parser.add_argument("--list-devices", action="store_true", help="list audio devices and exit")
    parser.add_argument("--input-device", type=parse_device, help="index or name")
    parser.add_argument("--output-device", type=parse_device, help="index or name")
    parser.add_argument("--device-rate", type=int, help="stream rate (default: 24000)")
    parser.add_argument(
        "--seconds", type=float, default=10.0, help="stop after N seconds (0: until Ctrl-C)"
    )
    parser.add_argument("-v", "--verbose", action="count", default=0)
    return parser.parse_args(argv)


async def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    logger.remove()
    logger.add(sys.stderr, level=["INFO", "DEBUG", "TRACE"][min(args.verbose, 2)])

    if args.list_devices:
        import sounddevice

        print(sounddevice.query_devices())
        return

    from voxpipe.transports.local import LocalAudioTransport

    transport = LocalAudioTransport(
        input_device=args.input_device,
        output_device=args.output_device,
        device_rate=args.device_rate,
    )
    task = PipelineTask(Pipeline([transport.input(), MicToSpeaker(), transport.output()]))

    async def stop_later() -> None:
        await asyncio.sleep(args.seconds)
        logger.info("{} s elapsed; stopping", args.seconds)
        await task.stop_when_done()

    timer = asyncio.create_task(stop_later()) if args.seconds > 0 else None
    logger.info("speak now (headphones!); Ctrl-C to stop")
    try:
        await PipelineRunner().run(task)
    finally:
        if timer is not None:
            timer.cancel()


if __name__ == "__main__":
    asyncio.run(main())
