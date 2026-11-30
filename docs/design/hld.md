# voxpipe — High-Level Design (through Phase 1)

> Status: **Accepted** · Scope: Phase 1 (core engine), with forward-compatibility notes for Phases 2–3.
> Companion: [lld.md](lld.md) for class-level detail.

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
