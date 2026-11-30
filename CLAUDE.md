# CLAUDE.md

voxpipe is a from-scratch asyncio framework for real-time voice AI agents. It takes ideas from Pipecat, but the implementation is our own. **Never copy Pipecat source.** It's a portfolio project, so code quality, tests and clear architecture matter more than feature count.

Design docs are the source of truth: [docs/design/hld.md](docs/design/hld.md) and [docs/design/lld.md](docs/design/lld.md). Update them in the same commit when a design decision changes.

## Commands

```bash
uv sync                                   # install
uv run ruff check . && uv run ruff format --check .
uv run pyright                            # strict on frames/, processors/, pipeline/
uv run pytest                             # asyncio auto mode, 5 s timeout per test
```

Run all three before every commit. Never move on with red tests or lint.

## Conventions

- Python 3.12 and asyncio only. Use threads only where an audio library forces it, and hand frames back to the loop with `loop.call_soon_threadsafe`.
- Use the src layout: `src/voxpipe/{frames,processors,pipeline,transports,services,audio,utils}`.
- Type hints everywhere. Pyright runs in strict mode on core packages (`frames`, `processors`, `pipeline`) and standard mode elsewhere.
- Frames are `@dataclass(kw_only=True)`. They are immutable by convention once pushed.
- Log with `loguru` only, via `logger.bind(processor=name)`. The library never configures sinks; examples do.
- Every core component ships with unit tests. Unit tests use no real network or audio. Concurrency tests use `asyncio.Event` gates, never sleep-based timing.
- Make small, focused commits.
- Never push to `main`. Each step gets its own feature branch (stacked on the previous one if that PR is not merged yet). Push only the branch; the maintainer opens, reviews and merges PRs.
- Examples live in `examples/` and are run as subprocesses by `tests/test_examples.py`. Keep README snippets runnable.

## Phase 2 conventions

- **Lanes or not:** processors that await I/O (transports, services) are normal two-lane processors. Processors that only update state (aggregators, observers) are lane-less `PassThroughProcessor`s (HLD D19).
- **Providers sit behind base classes** (`STTService`, `LLMService`, `TTSService`). The pipeline only depends on those, and swapping a provider is a one-line constructor change. The LLM service is OpenAI-compatible: switch providers with `base_url`. We implement provider wire protocols ourselves (HLD D10).
- **Secrets and config:** the library never reads environment variables. Only `examples/` load `.env` (`python-dotenv`). `.env.example` is committed and `.env` is git-ignored. Keys: `DEEPGRAM_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`.
- **Live tests:** mark them `@pytest.mark.live` and skip them when the needed key is missing. They are excluded by default (`-m "not live"`) and never run in CI. Run them with `uv run pytest -m live`, sparingly, since free credits are small (Sarvam ₹100).
- **Unit tests use fakes only:** local fake WebSocket servers (`websockets.serve` on 127.0.0.1:0), `httpx.MockTransport` for the LLM, `MemoryTransport` with a fake clock for audio, and committed WAV fixtures for VAD.
- **Threads:** only `LocalAudioTransport`'s PortAudio callback runs off the loop. It copies bytes and calls `loop.call_soon_threadsafe`, nothing else. `sounddevice` is imported lazily.
- **Demos need headphones** until Phase 3 adds echo handling.

## Architecture (summary of HLD)

- **Frame families decide scheduling.** `SystemFrame` goes on the system lane and overtakes queued work. `DataFrame` and `ControlFrame` share the data lane in strict FIFO order.
- **Each FrameProcessor has two lanes**, each with its own queue and task. The system task handles lifecycle frames and is the only thing that cancels the data task.
- **Lifecycle belongs to the framework.** Start, End, Cancel and Interruption frames never reach `process_frame`. Subclasses override the hooks `on_start`, `on_stop`, `on_cancel` and `on_interruption`, and the framework forwards lifecycle frames itself. `process_frame` passes frames through by default.
- **Graceful stop:** `EndFrame` travels on the data lane, so it drains everything queued before it. An interruption flush keeps a queued `EndFrame`.
- **Interruption:** the data queue is flushed synchronously in `queue_frame` (only frames queued *before* the interruption are dropped). The system lane then cancels the in-flight frame, runs `on_interruption`, and only then restarts the data lane. See LLD invariant I7 before touching this code.
- **Backpressure** comes from the output transport's real-time pacing; queues are unbounded on purpose (HLD D6).
- **Error handlers** run as background tasks, never inline in a system lane.
- **Errors:** an exception in `process_frame` or a hook is logged and pushed upstream as an `ErrorFrame`. It never kills a lane. `fatal=True` makes the task cancel.
- **Routing adds no queues:** `Pipeline`, its internal source and sink, and the task's source and sink are pass-through routers with no lanes, so nesting is free.
- **PipelineTask:** sends `StartFrame` first, then forwards queued frames. It finishes when `EndFrame` or `CancelFrame` reaches its sink, or when the cancel timeout expires. `run()` does not raise on a fatal error; read `task.errors` instead.
- **PipelineRunner:** the first SIGINT or SIGTERM calls `task.cancel()`. A second one forces exit.

## Roadmap

1. Core engine (done)
2. Local voice loop (in progress): local audio transport, Silero VAD, Deepgram Nova-3 STT, Groq via the OpenAI-compatible LLM service, Sarvam Bulbul TTS, context aggregators. Design: HLD/LLD Part II.
3. Interruptions: barge-in that cancels in-flight LLM/TTS work, flushes queues, stops playback, and keeps only text that was actually spoken in the context
