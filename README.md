# voxpipe

[![CI](https://github.com/saqlainnnnn/voxpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/saqlainnnnn/voxpipe/actions/workflows/ci.yml)

A from-scratch **asyncio framework for real-time voice AI agents**. An agent is a chain of small processors that pass typed *frames* to each other:

```
mic ─▶ VAD ─▶ speech-to-text ─▶ LLM ─▶ text-to-speech ─▶ speaker
```

The hard part of voice AI is not any single stage, it's the plumbing between them. Frames must stay in order. Urgent signals like "the user started talking" must skip the queue. A barge-in must abort in-flight work in every stage at once. voxpipe is built around those requirements.

> **Status: Phase 1 (core engine) complete.** There is no audio or AI-service support yet; see the [roadmap](#roadmap).
> The ideas come from [Pipecat](https://github.com/pipecat-ai/pipecat); the design and code are original.

## Quickstart

```bash
uv sync
uv run python examples/01_echo.py "hello voxpipe"     # echo: HELLO VOXPIPE
uv run python examples/01_echo.py -i                  # type lines; Ctrl-D ends, Ctrl-C cancels
uv run python examples/01_echo.py -vv "hi"            # trace every frame hop
```

```python
import asyncio

from voxpipe.frames import Frame, TextFrame
from voxpipe.pipeline import Pipeline, PipelineRunner, PipelineTask
from voxpipe.processors import FrameDirection, FrameProcessor


class Uppercase(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            frame = TextFrame(frame.text.upper())
        await self.push_frame(frame, direction)  # forward everything else untouched


class Print(FrameProcessor):
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, TextFrame):
            print(frame.text)
        else:
            await self.push_frame(frame, direction)


async def main() -> None:
    task = PipelineTask(Pipeline([Uppercase(), Print()]))
    await task.queue_frames([TextFrame("hello"), TextFrame("world")])
    await task.stop_when_done()  # graceful: finish everything queued, then stop
    await PipelineRunner().run(task)  # Ctrl-C cancels cleanly


asyncio.run(main())
```

voxpipe logs with [loguru](https://github.com/Delgan/loguru) and never configures sinks itself. loguru's default sink prints everything down to DEBUG. To quiet it, configure logging in your app, for example `logger.remove(); logger.add(sys.stderr, level="INFO")`. Every record is bound with `processor=<name>` or `task=<name>`; see `examples/01_echo.py` for a format that uses them.

## Architecture

```
                         PipelineRunner  (SIGINT/SIGTERM → task.cancel())
                               │
┌──────────────────────────── PipelineTask ───────────────────────────────────────┐
│  queue_frame()                                                                  │
│      ▼                                                                          │
│  ┌────────┐   ┌──────────────────── Pipeline ─────────────────────┐  ┌────────┐ │
│  │  task  │──▶│ source ─▶  P1  ─▶  P2  ─▶  P3  ─▶ sink            │─▶│  task  │ │
│  │ source │◀──│ source ◀─  P1  ◀─  P2  ◀─  P3  ◀─ sink            │◀─│  sink  │ │
│  └────────┘   └───────────────────────────────────────────────────┘  └────────┘ │
│   errors ▲     (pipelines nest: any Pn can itself be a Pipeline)   ▲ End/Cancel│
│  (upstream)                                                          detection  │
└─────────────────────────────────────────────────────────────────────────────────┘
   ──▶ DOWNSTREAM: media and data, source → sink
   ◀── UPSTREAM:   errors and feedback, sink → source
```

Inside every processor there are **two lanes**:

```
                 ┌─ system queue ─▶ system task: Start / Cancel / Interruption / errors, immediately
queue_frame() ───┤                        │ cancels ▼ on interruption or cancel
                 └─ data queue ───▶ data task:   process_frame(), strictly in order
```

| Frame family | Lane | Guarantee | Examples |
|---|---|---|---|
| `SystemFrame` | system | overtakes anything queued | `StartFrame`, `CancelFrame`, `ErrorFrame`, `InterruptionFrame`, `UserStartedSpeakingFrame` |
| `DataFrame` | data | FIFO | `TextFrame`, `TranscriptionFrame`, `InputAudioRawFrame`, `LLMMessagesFrame` |
| `ControlFrame` | data | FIFO, in order with data | `EndFrame`, `LLMFullResponseStartFrame`, `TTSStartedFrame` |

Key behaviours:

- **Graceful stop.** `EndFrame` travels on the data lane, so it takes effect only after everything queued before it.
- **Cancel.** `CancelFrame` aborts in-flight work and drops queued frames immediately.
- **Interruption.** `InterruptionFrame` cancels the frame being processed and flushes the data queue. A queued `EndFrame` is kept, so shutdown can't hang. Then the processor carries on.
- **Lifecycle belongs to the framework.** Subclasses override `process_frame` and optional hooks (`on_start`, `on_stop`, `on_cancel`, `on_interruption`). Lifecycle frames are forwarded for you, so a custom processor can't stall shutdown by forgetting to pass one on.
- **Errors never crash a lane.** An exception becomes an `ErrorFrame` sent upstream to the task, which records it (`task.errors`) and calls your handlers. Fatal errors, such as `on_start` failing, cancel the pipeline.
- **Nesting is free.** Pipelines and their endpoints are pass-through routers with no queues or tasks.

Full design: [High-level design](docs/design/hld.md) (decisions and trade-offs) · [Low-level design](docs/design/lld.md) (APIs, algorithms, invariants, sequence diagrams).

## Project layout

```
src/voxpipe/
├── frames/        Frame base + system / data / control frames
├── processors/    FrameProcessor (two lanes), PassThroughProcessor
├── pipeline/      Pipeline, PipelineTask, PipelineRunner
├── utils/         ids, task helpers
└── transports/ services/ audio/      (Phase 2)
tests/             unit tests + utils.py (run_test, Capture, harness)
examples/          runnable demos
docs/design/       HLD and LLD
```

## Testing

```python
from tests.utils import run_test


async def test_uppercase() -> None:
    down, _ = await run_test(
        Uppercase(),
        frames_to_send=[TextFrame("hi")],
        expected_down=[TextFrame],
    )
    assert down[0].text == "HI"
```

`run_test` runs a processor inside a real `PipelineTask`, sends frames in either direction, and asserts the frame types that come out downstream and upstream. Unit tests never touch the network or audio devices. Concurrency tests use `asyncio.Event` gates instead of sleeps.

## Development

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pyright          # strict on frames/, processors/, pipeline/
uv run pytest
```

CI runs the same checks on every pull request.

## Roadmap

1. ✅ **Core engine:** frames, processors, pipelines, task, runner.
2. **Local voice loop (in design):** local audio transport, Silero VAD, Deepgram Nova-3 STT (streaming WebSocket), an OpenAI-compatible LLM (Groq by default), Sarvam Bulbul TTS (streaming WebSocket), and context aggregators. See [HLD Part II](docs/design/hld.md#part-ii--local-voice-loop-phase-2).
3. **Interruptions:** barge-in that cancels in-flight LLM and TTS work, flushes queues, stops playback, and keeps only the text that was actually spoken in the conversation context.
