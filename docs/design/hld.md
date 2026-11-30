# voxpipe — High-Level Design (through Phase 2)

> Status: Phase 1 **Accepted** · Phase 2 (Part II, §11–§23) **Accepted** (latency to be validated at demo time).
> Part I covers the core engine (Phase 1). Part II covers the local voice loop (Phase 2), with notes for Phase 3.
> Companion: [lld.md](lld.md) for class-level detail.

# Part I — Core engine (Phase 1)

## 1. Purpose

voxpipe is an asyncio framework for building real-time voice agents as a **pipeline of small processors that exchange typed frames**. A voice agent is a chain like:

```
mic → VAD → STT → user-context → LLM → TTS → speaker
```

Each stage is a `FrameProcessor`. The framework's job is to move frames between stages **in order, with low latency, and with a way to abort in-flight work instantly** (barge-in). Phase 1 builds only that engine; no audio, no network.

### Goals (Phase 1)
- G1. Typed, immutable-by-convention frames in three priority families.
- G2. A processor abstraction with ordered delivery, a fast lane for urgent frames, and well-defined lifecycle.
- G3. Composable pipelines (pipelines nest as processors).
- G4. A task/runner layer that owns start, graceful stop, cancel, error surfacing, and OS signals.
- G5. Deterministic, network-free tests and a reusable test harness.

### Non-goals (Phase 1)
- Audio I/O, VAD, STT/LLM/TTS services (Phase 2).
- Barge-in semantics beyond queue flushing — cancelling HTTP/WS streams, playback truncation, context rewriting (Phase 3).
- Parallel/branching pipelines, metrics, observers, multi-process.

## 2. Core concepts

| Concept | Responsibility |
|---|---|
| **Frame** | Unit of data/control. Has `id`, `name`, `pts`, `metadata`. Its *family* decides how it is scheduled. |
| **FrameProcessor** | Receives frames, does work, pushes frames to neighbours. Owns its own scheduling (two lanes). |
| **Pipeline** | A `FrameProcessor` that contains an ordered list of processors. Adds no scheduling hop of its own. |
| **PipelineTask** | Runs one pipeline: injects frames, sends lifecycle frames, detects completion, collects errors. |
| **PipelineRunner** | Process-level wrapper: runs a task, maps SIGINT/SIGTERM to cancel. |

## 3. Architecture

```
                         PipelineRunner  (signals → task.cancel())
                               │
                               ▼
┌──────────────────────────── PipelineTask ─────────────────────────────┐
│  queue_frame()                                                         │
│      │                                                                 │
│      ▼                                                                 │
│  ┌────────┐   ┌──────────────────── Pipeline ─────────────────────┐  ┌────────┐
│  │  Task  │   │ ┌──────┐  ┌────┐  ┌────┐  ┌────┐  ┌──────┐        │  │  Task  │
│  │ Source │──▶│ │source│─▶│ P1 │─▶│ P2 │─▶│ P3 │─▶│ sink │        │─▶│  Sink  │
│  │        │◀──│ │      │◀─│    │◀─│    │◀─│    │◀─│      │        │◀─│        │
│  └────────┘   │ └──────┘  └────┘  └────┘  └────┘  └──────┘        │  └────────┘
│   ▲ errors    └───────────────────────────────────────────────────┘    end/cancel
│   │ (upstream)                                                       detection
└───┴────────────────────────────────────────────────────────────────────┘

  ──▶ DOWNSTREAM (mic → speaker)          ◀── UPSTREAM (errors, feedback)
```

Inside every *working* processor (P1..Pn):

```
            queue_frame(frame, dir)
                    │
        ┌───────────┴────────────┐
        │ SystemFrame?           │ else (Data/Control)
        ▼                        ▼
 ┌──────────────┐        ┌──────────────┐
 │ system queue │        │  data queue  │   (both FIFO, unbounded)
 └──────┬───────┘        └──────┬───────┘
        ▼                        ▼
  system task               data task
  (lifecycle +              process_frame()
   process_frame)           in strict order
        │                        ▲
        └── on Interruption: ────┘ cancel in-flight frame, run hook, restart
   (the data queue itself is flushed synchronously in queue_frame, see §5.2)
```

## 4. Frame model

Three families, distinguished by **scheduling**, not by content:

| Family | Lane | Ordering guarantee | Examples |
|---|---|---|---|
| `SystemFrame` | system lane | FIFO among system frames; **overtakes** queued data/control | `StartFrame`, `CancelFrame`, `ErrorFrame`, `InterruptionFrame`, `UserStarted/StoppedSpeakingFrame` |
| `DataFrame` | data lane | FIFO with all data/control frames | `TextFrame`, `TranscriptionFrame`, `Input/OutputAudioRawFrame`, `LLMMessagesFrame` |
| `ControlFrame` | data lane | FIFO with all data/control frames | `EndFrame`, `LLMFullResponseStart/EndFrame`, `TTSStarted/StoppedFrame` |

Why control frames share the data lane: they *bracket* data (`LLMFullResponseStart … TextFrame* … End`), so they must stay in order with it. Interruptions discard them along with the data they bracket.

## 5. Flow & lifecycle

### 5.1 Directions
- **Downstream**: source → sink (normal media/data flow).
- **Upstream**: sink → source (errors, and later: "bot stopped speaking", context feedback).
A processor may push in either direction; frames it does not handle are forwarded in the direction they were travelling.

### 5.2 Processor lifecycle

```
 CREATED ──setup()──▶ READY ──StartFrame──▶ RUNNING ──EndFrame (drained)──▶ STOPPED ─┐
                                              │                                      ├─cleanup()─▶ CLOSED
                                              └────────CancelFrame──────▶ CANCELLED ─┘
```

- **StartFrame** (system): run `on_start`, then start the data task, then forward. Data that arrives before start waits in the data queue.
- **EndFrame** (control, data lane): reaches the processor only after everything queued before it → run `on_stop` (may flush/push final frames), forward, stop both lanes. *That is the drain.*
- **CancelFrame** (system): cancel the data task immediately, drop queued frames, run `on_cancel`, forward.
- **InterruptionFrame** (system), in two parts:
  1. *Synchronously in `queue_frame`*, the moment it arrives: drop queued data/control (**except a queued `EndFrame`**, kept so graceful stop can't be lost) and stop the data task from taking new frames. Doing this at arrival, not later in the system task, means exactly the frames queued *before* the interruption are dropped; frames an upstream processor pushes right after it are kept.
  2. *In the system lane*: wait for the in-flight frame to be cancelled, run the `on_interruption` hook, **then** restart the data task, then forward. The hook runs before any new data, so subclasses can clear their own buffers first.

  The processor stays RUNNING. Once a processor has begun its `EndFrame` handling, interruptions are only forwarded.

A STOPPED or CANCELLED processor drops data but stays *transparent* to system frames, so errors from later stages still reach the task.

Lifecycle frames are handled **by the framework** and auto-forwarded; subclasses customise via hooks (see D3).

### 5.3 Task lifecycle
1. `setup()` every processor (creates lanes).
2. Push `StartFrame` (carries pipeline-wide params).
3. Forward frames from the task's input queue into the pipeline.
4. Finish when the task sink observes `EndFrame` (graceful) or `CancelFrame` (cancel), or on cancel timeout.
5. `cleanup()` every processor (guarantees no leaked asyncio tasks).

### 5.4 Errors
Exceptions in `process_frame`/hooks never kill a lane. They are logged and converted to an `ErrorFrame` pushed **upstream**, which reaches the task source. The task records it and runs each error handler as a **background task**, because the `ErrorFrame` arrives inside some processor's system lane and a slow handler there would delay every later system frame. A `fatal=True` error triggers task cancel. `run()` gives pending handlers up to `cancel_timeout` to finish before returning.

## 6. Key design decisions

| # | Decision | Alternatives considered | Rationale |
|---|---|---|---|
| D1 | **Two lanes per processor**: system queue+task and data queue+task. | (a) Handle system frames inline in the sender's task. (b) One priority queue. | (a) is simpler but makes senders block on the whole downstream chain, and an interruption delivered from a processor's own data task would try to cancel itself. A dedicated system task makes "cancel the data task" always safe. (b) can't preempt a frame already being processed. |
| D2 | `Pipeline`, its internal source/sink, and the task source/sink are **pass-through routers** (no lanes). | Give them full processor scheduling. | Nesting must not add latency or extra places for frames to hide during interruption. |
| D3 | **Framework owns lifecycle frames**; subclasses override `on_start/on_stop/on_cancel/on_interruption`; `process_frame` sees only non-lifecycle frames, default forwards. | Spec's "subclass calls `super()` for lifecycle frames". | Forgetting to forward `EndFrame` hangs the pipeline silently. Hooks make that bug impossible and keep `process_frame` about business logic. **Accepted** (deviates from original spec). |
| D4 | `EndFrame` is a `ControlFrame` (data lane). | Make it a system frame. | Graceful stop *means* "after everything already queued". |
| D5 | Errors travel **upstream** as `ErrorFrame` with `fatal` flag. | Raise out of the task; global error callback. | Keeps processors decoupled; the task is the single place that decides policy. |
| D6 | **Unbounded queues, deliberately.** Backpressure comes from the **output transport's real-time pacing**, not from queue limits. | Bounded queues that block or drop when full. | Blocking a full queue would stall the producer's lane, and with it frames that must keep flowing (VAD events, audio input). Dropping at an arbitrary queue loses data silently. In a voice agent the only true consumer rate is the speaker: the output transport plays audio at wall-clock speed, so it is the one place where work naturally waits. Upstream stages produce in bursts (an LLM reply, a TTS chunk) that are bounded by one bot turn, and an interruption flushes them. Memory is therefore bounded by "one turn of buffered audio", not by queue size. See §7. |
| D7 | `TranscriptionFrame` is a **sibling** of `TextFrame`, not a subclass. | Subclass. | Prevents a TTS stage that handles `TextFrame` from accidentally speaking user transcripts. |
| D8 | Frames are mutable dataclasses, immutable **by convention** after push. | `frozen=True`. | `metadata` is a dict anyway; frozen + auto-fields adds friction for little safety. |

## 7. Concurrency model
- Single event loop, no threads in Phase 1.
- Per working processor: 2 tasks. Pipelines/routers: 0 tasks. Task: 1 feeder task.
- `push_frame` never awaits downstream work: it enqueues (`put_nowait`) into the neighbour's lane and returns. Queues are unbounded on purpose (D6).
- **Backpressure** is the output transport's job: it releases audio at real-time pace, so everything upstream of it simply runs ahead by at most one bot turn. Interruptions flush that backlog in every stage. If a stage ever produces faster than real time *indefinitely* (not just a burst), that is a bug in that stage, and queue-depth metrics (Phase 2) are how we would see it.
- Cancellation is the only preemption mechanism; all lanes treat `CancelledError` as "stop now" and never swallow it outside the interruption path.

## 8. Forward compatibility

| Later need | How the Phase 1 design accommodates it |
|---|---|
| Phase 2 transports | `transport.input()` / `transport.output()` are ordinary processors at the pipeline ends; audio frames are `DataFrame`s. Audio libs needing threads hand off via `loop.call_soon_threadsafe` into `queue_frame`. |
| Phase 2 services (STT/LLM/TTS) | Processors whose `on_start` opens the WS/HTTP client and `on_stop`/`on_cancel` close it. Streaming results are pushed as they arrive. |
| Pipeline-wide config | `StartFrame` carries `allow_interruptions`, input/output sample rates; each processor reads them in `on_start`. |
| Phase 3 barge-in | `on_interruption` hook is where LLM/TTS cancel their in-flight streams and the output transport stops playback; the two-lane design guarantees the hook runs even while `process_frame` is mid-await. "Only spoken text in context" will be fed by frames the output transport pushes upstream. |

## 9. Testing strategy
- Unit tests only, no real audio/network; every test bounded by a timeout.
- `tests/utils.py::run_test` wires a processor inside a `PipelineTask` with capturing endpoints and asserts downstream/upstream frame-type sequences.
- Concurrency tests use `asyncio.Event` gates in tiny test processors, never `sleep`-based timing.
- CI: ruff (lint + format check), pyright (strict on `frames/`, `processors/`, `pipeline/`), pytest.

## 10. Resolved questions
1. D3: use hooks, not `super()`. **Accepted.**
2. `PipelineTask.run()` returns normally after a fatal error and exposes `task.errors`. The runner logs the errors.
3. A second SIGINT forces exit.

---

# Part II — Local voice loop (Phase 2)

## 11. Goals and non-goals

**Goal (definition of done):** I speak into the laptop mic, the bot answers aloud within **~1.5 s**, the conversation history stays correct over several turns, and talking over the bot never crashes anything.

### Goals (Phase 2)
- G6. Audio utilities: PCM16 ↔ float conversion, streaming resampling, fixed 20 ms chunking.
- G7. A transport abstraction (`input()` / `output()` processors sharing one connection), an in-memory transport for tests, and a local sounddevice transport.
- G8. Voice activity detection (Silero, CPU) that drives turn-taking.
- G9. Streaming STT, LLM and TTS services behind small base classes, so a provider is swapped with a one-line change. Providers: **Deepgram Nova-3** (STT), **Groq** via the OpenAI-compatible API (LLM), **Sarvam Bulbul** (TTS).
- G10. Conversation context that records only what was actually said: user text from final transcripts, bot text only once its audio has played.
- G11. Per-service TTFB metrics and an end-to-end turn latency measurement.

### Non-goals (Phase 2, deferred to Phase 3)
- Making barge-in *feel* right: echo handling, ignoring backchannels ("mm-hm"), minimum-words rules, word-level truncation of interrupted text. Phase 2 interruptions must be **safe** (nothing crashes, context stays consistent), not polished.
- Acoustic echo cancellation. **Use headphones for Phase 2 demos**: with laptop speakers the mic hears the bot, VAD fires, and the bot interrupts itself.
- Telephony/WebRTC transports, multiple users, function calling.

## 12. The voice loop

The Phase 2 pipeline, as a processor chain:

```
transport.input() → stt → user_agg → llm → sentence_agg → tts → transport.output() → assistant_agg
     │                       │                                         │                  │
     │ VAD: UserStarted/     │ appends user turns                      │ plays audio at   │ appends bot turns
     │ StoppedSpeaking,      ▼                                         │ real-time pace;  ▼
     │ InterruptionFrame   LLMContext  ◀───────────── same object ─────┼──────────────── LLMContext
     ▼                                                                 ▼
   InputAudioRawFrame (16 kHz, 20 ms)                     speaker; forwards text only after its audio played
```

One turn, in frames:

| # | Stage | Consumes | Emits |
|---|---|---|---|
| 1 | `transport.input()` | mic audio (audio thread) | `InputAudioRawFrame` (20 ms, 16 kHz); `UserStartedSpeakingFrame` + `InterruptionFrame`; `UserStoppedSpeakingFrame` |
| 2 | STT | `InputAudioRawFrame`, `UserStoppedSpeakingFrame` (→ finalize) | `TranscriptionFrame(final=False)` interim, `TranscriptionFrame(final=True)` |
| 3 | user aggregator | final `TranscriptionFrame`s between UserStarted/Stopped | `LLMContextFrame` (after appending the user message) |
| 4 | LLM | `LLMContextFrame` | `LLMFullResponseStartFrame` → `TextFrame`* (tokens) → `LLMFullResponseEndFrame` |
| 5 | sentence aggregator | token `TextFrame`s | one `TextFrame` per sentence; flushes the remainder on `LLMFullResponseEndFrame` |
| 6 | TTS | sentence `TextFrame`s | `TTSStartedFrame` → (`OutputAudioRawFrame`* → `TTSTextFrame`) per sentence → `TTSStoppedFrame` |
| 7 | `transport.output()` | audio + everything else, in order | plays audio at real-time pace; `BotStartedSpeakingFrame` / `BotStoppedSpeakingFrame` (both directions); forwards other frames only when the audio before them has played |
| 8 | assistant aggregator | `TTSTextFrame`, `LLMFullResponseEndFrame`, `InterruptionFrame` | appends the bot message to the context |

## 13. Audio

- **Format on the wire between processors:** PCM16 little-endian, mono. `InputAudioRawFrame` at `audio_in_sample_rate` (16 kHz), `OutputAudioRawFrame` at `audio_out_sample_rate` (24 kHz), from `PipelineParams` via `StartFrame`.
- **Resampling is streaming and stateful** (`soxr` resample streams), one resampler per direction. Stateless per-chunk resampling clicks at every chunk boundary.
- **20 ms is the unit of real time.** Input is delivered in 20 ms frames (320 samples at 16 kHz). The output transport re-chunks whatever TTS produces into 20 ms frames before pacing. 20 ms keeps interruption latency low (at most one chunk in flight) without a high per-frame overhead.
- Conversions use numpy; nothing in `audio/` touches devices, so it is fully unit-testable with synthetic sine waves.

## 14. Transports

A **transport** is the boundary between the pipeline and the outside world (a device, a socket, memory). It exposes two processors that share one underlying connection:

```
              ┌──────────────────── BaseTransport ────────────────────┐
              │   connection (refcounted: opened by the first          │
              │   processor to start, closed by the last to stop)      │
              │                                                         │
 outside ───▶ │  input():  BaseInputTransport  ──▶ pipeline head       │
 outside ◀─── │  output(): BaseOutputTransport ◀── pipeline tail       │
              └─────────────────────────────────────────────────────────┘
```

- **Input side.** Receives audio from the connection, resamples to `audio_in_sample_rate`, slices it into 20 ms frames, runs **VAD**, and pushes `InputAudioRawFrame`s plus speaking events. When the user starts speaking and `allow_interruptions` is true, it also pushes an `InterruptionFrame`. Phase 2 always interrupts on speech start; Phase 3 makes this smarter.
- **Output side.** Owns a **playback queue** holding audio chunks *and* the other data/control frames, in arrival order. A playback task drains it:
  - audio → wait for the chunk's real-time slot, then write it to the connection. **This pacing is the pipeline's backpressure (D6).**
  - any other frame → forward it downstream. It therefore reaches the assistant aggregator only after the audio queued before it has played.
  - first audio after silence → `BotStartedSpeakingFrame` pushed **upstream and downstream**; `TTSStoppedFrame` reached, or interruption → `BotStoppedSpeakingFrame` both ways.
  - **Interruption** (`on_interruption`): drop the playback queue (audio *and* the text frames waiting behind it), tell the connection to discard its device buffer, stop "speaking". Because hooks run before the data lane restarts (Phase 1 fix), no new audio can mix with old audio.
  - **EndFrame** (`on_stop`): play out what is queued, then forward.
- **In-memory transport** (`MemoryTransport`): the connection is two queues. Tests feed input audio and read output audio, with pacing driven by an injectable clock. It also doubles as a file-in/file-out transport for demos without devices.
- **Local transport** (`LocalAudioTransport`, sounddevice/PortAudio): one duplex stream. PortAudio calls us on **its own audio thread**; the callback only copies bytes and hands them to the event loop with `loop.call_soon_threadsafe`. Output uses a small thread-safe ring buffer (a few chunks of pre-buffer) that the callback drains, filling silence on underrun. **This is the one documented exception to "asyncio only".**
- **WSL2 note:** audio goes through WSLg's PulseAudio bridge. `LocalAudioTransport` lets you pick input/output devices and documents running the example from Windows Python if the bridge misbehaves.

## 15. Voice activity detection

`VADAnalyzer` turns audio into a speaking state. The model gives a **per-window confidence**; a framework-owned state machine turns that into stable events:

```
            voiced                         voiced ≥ start_secs
  QUIET ───────────▶ STARTING ─────────────────────────────────▶ SPEAKING ──emit UserStartedSpeaking
    ▲                    │ unvoiced                                  │ unvoiced
    │◀───────────────────┘                                           ▼
    │                            unvoiced ≥ stop_secs            STOPPING
    └──────────────────────────────────────────────────────────── │  │ voiced
         emit UserStoppedSpeaking                                  │  └──────▶ SPEAKING
```

- "Voiced" = confidence ≥ `confidence` (0.7) **and** volume ≥ `min_volume`. Durations are counted in analysed windows, so behaviour is deterministic for a given audio file.
- `start_secs` ≈ 0.2 s filters clicks and coughs; `stop_secs` ≈ 0.8 s tolerates natural pauses. Both are tunable, and `stop_secs` directly trades latency for fewer cut-offs (§19).
- **Silero VAD** (ONNX, ~2 MB, MIT) runs on CPU via onnxruntime with 512-sample windows at 16 kHz (32 ms). The model file is **vendored in the package**, so tests and first runs need no network.
- VAD runs **inside the input transport**, not as a separate processor: the speaking events must be produced in the same place, and in the same order, as the audio they describe.

## 16. Services

```
FrameProcessor
└── AIService            TTFB metrics, settings, logging
    ├── STTService       audio in → TranscriptionFrame out;   abstract: send_audio(), finalize()
    ├── LLMService       context in → token TextFrames out;  abstract: stream_completion(messages)
    └── TTSService       sentence in → audio + TTSTextFrame; abstract: synthesize(text)
```

- **One-line swap.** The pipeline only knows the base classes. Changing provider means constructing a different subclass, and each provider module is small (its wire protocol only).
- **LLM is OpenAI-compatible.** `OpenAILLMService(base_url=…, api_key=…, model=…)` covers Groq, Ollama, OpenRouter, Gemini's OpenAI endpoint, and OpenAI itself.
- **Wire protocols are implemented by us**, on `websockets` (Deepgram, Sarvam) and the `openai` SDK (LLM). That keeps the dependencies small, the code ours, and makes the services testable against local fake servers.
- **Shared base behaviour:**
  - **TTFB metrics.** STT: `UserStoppedSpeakingFrame` → final transcript. LLM: request → first token. TTS: text sent → first audio chunk. Each is reported as a `MetricsFrame`.
  - **Reconnecting.** A `ReconnectingWebSocket` helper (connect with exponential backoff, keepalive, reconnect on unexpected close) is shared by the WebSocket services.
  - **Interruption cleanup.** In-flight work is cancelled by the data-lane cancellation itself (an `async with` stream closes on `CancelledError`). `on_interruption` resets provider state: TTS drops the half-synthesized sentence; STT keeps streaming, because the user is talking.
- **TTS ordering.** For each sentence, TTS sends text + `flush` and streams audio until Sarvam's `final` completion event, then emits a `TTSTextFrame` with that sentence. Sentences are synthesized one after another, in the data lane. Synthesis runs faster than real time, so the playback queue stays ahead, and text/audio ordering is guaranteed by construction.

## 17. Conversation context

- `LLMContext` holds the OpenAI-style message list (`system`, `user`, `assistant`). **One instance is shared** by the user and assistant aggregators. Both run in the same event loop and mutate it synchronously, so no locking is needed.
- **User aggregator** (before the LLM): collects **final** transcripts of the current user turn. When the turn has ended (`UserStoppedSpeakingFrame` seen) *and* the transcript is settled (no interim result pending, or a short `transcript_timeout` passed), it appends one `user` message and pushes an `LLMContextFrame`. Both orders of arrival are handled: `UserStoppedSpeaking` is a system frame and can overtake transcripts still waiting in the data lane.
- **Assistant aggregator** (after the output transport): accumulates `TTSTextFrame`s, which only arrive once their audio has played. It appends one `assistant` message on `LLMFullResponseEndFrame`, or with **what was played so far** when an `InterruptionFrame` arrives. Unplayed sentences never reach it, because the output transport dropped them with its playback queue.
- Granularity is the **sentence**: a sentence interrupted halfway is not recorded. Word-level truncation needs word timestamps (Phase 3).

## 18. Metrics

- New `MetricsFrame` (system frame) carries `TTFBMetrics`, `ProcessingMetrics` and `LatencyMetrics`. Services push it downstream. It reaches the task sink, where `PipelineTask` passes it to metrics handlers (background, like error handlers).
- **Turn latency:** a `TurnLatencyObserver` processor at the end of the pipeline sees `UserStoppedSpeakingFrame` and then the first `BotStartedSpeakingFrame`. It reports two numbers:
  - **pipeline latency**: from the VAD's stop decision to the first audio written;
  - **perceived latency**: from the *actual* end of speech (the timestamp of the last voiced audio, carried on `UserStoppedSpeakingFrame`) to the first audio written. This is the pipeline latency plus `stop_secs`.
- Not measured: device output latency (sounddevice reports an estimate; logged once at start).

## 19. Latency budget

Target: **perceived latency ≤ 1.5 s** (end of speech → first bot audio). Typical figures are vendor or third-party numbers; Phase 2 measures our own.

| Stage | How we measure | Typical | Budget |
|---|---|---|---|
| VAD stop decision | fixed: `stop_secs` | 0.8 s (spec) | **0.5–0.6 s** (see note) |
| STT finalize | `UserStoppedSpeaking` → final transcript (STT TTFB) | 100–300 ms | 250 ms |
| User aggregation | final transcript → `LLMContextFrame` | < 5 ms | 10 ms |
| LLM first token | request → first token (LLM TTFB) | 150–300 ms (Groq) | 300 ms |
| First sentence | first token → first sentence `TextFrame` | ~30–100 ms at Groq speeds | 100 ms |
| TTS first audio | text sent → first chunk (TTS TTFB) | ~250 ms (Sarvam, vendor) | 250 ms |
| Output start | first chunk → written to device | ≤ 20 ms + device buffer | 50 ms |
| **Total (pipeline)** | `TurnLatencyObserver` | | **≈ 0.95 s** |
| **Total (perceived)** | pipeline + `stop_secs` | | **≈ 1.5 s** with `stop_secs = 0.55` |

**Note on `stop_secs`:** with the spec's 0.8 s, the perceived budget is ≈ 1.75 s, over target. Phase 2 therefore defaults `stop_secs` to **0.6 s** and logs both numbers, so the trade-off between cutting people off and latency is visible and tunable. The other lever is the first sentence: allowing the sentence aggregator to emit at the first clause boundary saves ~50–150 ms (Phase 3 option).

## 20. Configuration and secrets

- Examples read a `.env` file (`python-dotenv`). `.env.example` is committed; `.env` is git-ignored. Variables: `DEEPGRAM_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL`, `SARVAM_SPEAKER`, `SARVAM_MODEL`.
- The library never reads environment variables itself. Services take explicit constructor arguments, so tests and other apps are not affected by a developer's shell.

## 21. Testing strategy (Phase 2 additions)

- **No devices, no internet in unit tests.** Audio utilities use synthetic sine waves. VAD uses small committed WAV fixtures. Transports use `MemoryTransport` with a fake clock. WebSocket services talk to a **local fake WebSocket server** (`websockets.serve` on 127.0.0.1, port 0) that scripts the provider's protocol. The LLM service uses an `httpx.MockTransport` behind the real `openai` client.
- **Live tests** are marked `@pytest.mark.live`. They are excluded by default (`-m "not live"`), are skipped when the needed API key is missing, and never run in CI. Run them explicitly with `uv run pytest -m live`. They cost credits, Sarvam's especially.
- `sounddevice` is imported lazily, so unit tests and CI never need PortAudio.

## 22. Phase 3 notes: what barge-in will build on

| Hook / mechanism | Phase 2 behaviour | Phase 3 plan |
|---|---|---|
| `InterruptionFrame` from the input transport | on every speech start (if allowed) | only when the bot is speaking; ignore backchannels; minimum words via interim transcripts |
| Flush on arrival + hook before restart (I7) | guarantees no stale frame survives | unchanged; this is the foundation |
| `LLMService` cancellation | data-lane cancel closes the HTTP stream | also cancel queued prefetch; record cancelled-response metrics |
| `TTSService.on_interruption` | drops the current sentence's audio | cancel server-side synthesis, or reconnect if the provider can't cancel |
| `BaseOutputTransport.on_interruption` | drop playback queue + device buffer | fade-out instead of a hard cut; report the exact played duration |
| Assistant aggregator | commits played **sentences** | commits played **words** (word timestamps / played-duration estimate) |
| Echo | headphones required | mute or raise the VAD threshold while `BotSpeaking`, or AEC |

## 23. Phase 2 design decisions

| # | Decision | Alternatives considered | Rationale |
|---|---|---|---|
| D9 | **VAD runs inside the input transport.** | A separate `VADProcessor` after the input. | Speaking events must be ordered exactly with the audio they describe and produced as early as possible. As a separate processor they would cross one more lane boundary, and an `InterruptionFrame` emitted there could not flush the audio already queued behind it. |
| D10 | **We implement provider wire protocols ourselves** (`websockets`, `openai` SDK for the OpenAI-compatible API). | Vendor SDKs (Deepgram SDK, `sarvamai`). | Each protocol is small. Owning it means one async style, explicit reconnect/cancel behaviour, fewer dependencies, and tests against local fake servers. The `openai` SDK is kept because "OpenAI-compatible" *is* its protocol, and it streams and cancels cleanly. |
| D11 | **TTS synthesizes one sentence at a time** (text + `flush` → audio until the `final` event → `TTSTextFrame`). | Push all text into one WebSocket stream and match audio to text afterwards. | Ordering of audio and text is then guaranteed by construction, and an interruption leaves no half-matched state. Cost: no overlap between synthesizing sentence *n+1* and receiving *n*. That doesn't matter, because synthesis is faster than real time and playback is the bottleneck. |
| D12 | **Spoken text is tracked by position, not by time.** `TTSTextFrame`s ride in the output transport's playback queue behind their audio and are forwarded only once it has played. | Estimate the played duration from timestamps; word-timestamp alignment. | It is exact at sentence granularity, provider-agnostic, and needs no clocks. Finer granularity is a Phase 3 refinement that plugs into the same place. |
| D13 | **Output pacing uses the event-loop clock, plus a small device ring buffer.** | Blocking device writes; the device callback pulling straight from the playback queue. | The pacing then works the same for every transport (memory, local, later network) and is testable with a fake clock. The ring buffer (a few chunks) absorbs jitter between the loop clock and the device clock. |
| D14 | **The Silero ONNX model is vendored** in the package (~2 MB, MIT). | Download on first use; the `silero-vad` pip package. | Tests and the first run need no network. The pip package pulls in PyTorch, which is far too heavy for a CPU-only project. |
| D15 | **`stop_secs` defaults to 0.6 s** (spec suggested ~0.8). | 0.8 s. | At 0.8 s the perceived-latency budget is ≈ 1.75 s, over the 1.5 s target (§19). Tunable; both latency numbers are logged. **Accepted.** |
| D16 | `TTSTextFrame` is a **sibling** of `TextFrame`. | Subclass. | Same reasoning as D7: nothing that handles `TextFrame` (a second TTS, the sentence aggregator) may treat already-spoken text as new input. |
| D17 | Phase 2 **interrupts on every user speech start** (if `allow_interruptions`). | Only while the bot is speaking. | It is the simplest rule that is always *safe*. Phase 3 replaces it with smarter rules; the plumbing stays the same. |
| D18 | `BotStarted/StoppedSpeakingFrame` and `MetricsFrame` are **system frames**. | Data frames. | They report state *now*. They must not be stuck behind queued audio, or be deleted by an interruption flush. |
| D19 | **Aggregators and the latency observer are lane-less** (`PassThroughProcessor` subclasses). They handle each frame inline in the sender's task. | Normal two-lane processors. | They only do synchronous bookkeeping, so they never block the sender. With lanes, an interruption's synchronous flush (I7) could delete a transcript, or a `TTSTextFrame` whose audio *already played*, while it waited in their queue. Inline handling also stamps arrival times exactly, which the latency observer needs. Rule: **processors that await I/O get lanes; processors that only update state are lane-less.** |
