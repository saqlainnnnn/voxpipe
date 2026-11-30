# voxpipe — Low-Level Design (Phases 1–2)

> Status: Part I (Phase 1) **Accepted** · Part II (Phase 2, §12–§24) **Accepted**.
> Read [hld.md](hld.md) first. Decision IDs (D1…) refer to HLD §6 and §23.

# Part I — Core engine (Phase 1)

## 1. Module layout

```
src/voxpipe/
├── __init__.py              # re-exports public API
├── py.typed
├── frames/
│   ├── __init__.py          # re-exports all frames
│   ├── base.py              # Frame, SystemFrame, DataFrame, ControlFrame
│   ├── system.py            # StartFrame, CancelFrame, ErrorFrame, InterruptionFrame, User*SpeakingFrame
│   ├── data.py              # TextFrame, TranscriptionFrame, AudioRawFrame, Input/OutputAudioRawFrame, LLMMessagesFrame
│   └── control.py           # EndFrame, LLMFullResponseStart/EndFrame, TTSStarted/StoppedFrame
├── processors/
│   ├── __init__.py
│   └── frame_processor.py   # FrameDirection, ProcessorState, FrameProcessor, PassThroughProcessor
├── pipeline/
│   ├── __init__.py
│   ├── pipeline.py          # Pipeline (+ private _PipelineSource/_PipelineSink)
│   ├── task.py              # PipelineParams, PipelineTask (+ _TaskSource/_TaskSink)
│   └── runner.py            # PipelineRunner
├── transports/ services/ audio/   # empty in Phase 1
└── utils/
    ├── __init__.py
    ├── ids.py               # monotonically increasing id generator
    └── tasks.py             # cancel_and_wait()
```

pyright `strict` for `frames/`, `processors/`, `pipeline/`; `standard` elsewhere.

## 2. Frames

### 2.1 Base

```python
# utils/ids.py
_counter = itertools.count(1)
def next_id() -> int: return next(_counter)

# frames/base.py
@dataclass(kw_only=True)
class Frame:
    id: int = field(init=False, default_factory=next_id)
    name: str = field(init=False, default="")
    pts: int | None = None                       # presentation timestamp, ns
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.name = f"{type(self).__name__}#{self.id}"

class SystemFrame(Frame):  ...   # @dataclass(kw_only=True) on each
class DataFrame(Frame):    ...
class ControlFrame(Frame): ...
```

`kw_only=True` on the base keeps base fields keyword-only so subclasses can declare positional fields: `TextFrame("hi")`.

### 2.2 Concrete frames

| Frame | Family | Fields |
|---|---|---|
| `StartFrame` | System | `allow_interruptions: bool = True`, `audio_in_sample_rate: int = 16000`, `audio_out_sample_rate: int = 24000` |
| `CancelFrame` | System | — |
| `ErrorFrame` | System | `error: str`, `exception: BaseException \| None = None`, `fatal: bool = False`, `processor: str \| None = None` |
| `InterruptionFrame` | System | — |
| `UserStartedSpeakingFrame` | System | — |
| `UserStoppedSpeakingFrame` | System | — |
| `TextFrame` | Data | `text: str` |
| `TranscriptionFrame` | Data | `text: str`, `user_id: str = ""`, `timestamp: str = ""`, `final: bool = True` (sibling of `TextFrame`, D7) |
| `AudioRawFrame` | Data (abstract-ish) | `audio: bytes`, `sample_rate: int`, `num_channels: int = 1`; property `num_frames`; `__post_init__` validates `len(audio) % (2*num_channels) == 0` (PCM s16le) |
| `InputAudioRawFrame` / `OutputAudioRawFrame` | Data | inherit `AudioRawFrame` |
| `LLMMessagesFrame` | Data | `messages: list[dict[str, Any]]` |
| `EndFrame` | Control | — |
| `LLMFullResponseStartFrame` / `EndFrame` | Control | — |
| `TTSStartedFrame` / `TTSStoppedFrame` | Control | — |

`__repr__`: keep dataclass default but exclude `audio` bytes (custom `__repr__` on `AudioRawFrame` showing `num_frames`).

## 3. FrameProcessor

### 3.1 Types

```python
class FrameDirection(enum.Enum):
    DOWNSTREAM = enum.auto()
    UPSTREAM = enum.auto()

class ProcessorState(enum.Enum):
    CREATED, READY, RUNNING, STOPPING, STOPPED, CANCELLED, CLOSED

type _Item = tuple[Frame, FrameDirection]
```

### 3.2 Public API

```python
class FrameProcessor:
    def __init__(self, *, name: str | None = None) -> None
    name: str                                   # default f"{Class}#{id}"
    state: ProcessorState                       # read-only property
    prev: FrameProcessor | None                 # read-only property
    next: FrameProcessor | None                 # read-only property

    def link(self, nxt: FrameProcessor) -> FrameProcessor   # sets self.next / nxt.prev; returns nxt (chainable)

    # ── called by the framework ─────────────────────────────
    async def setup(self) -> None               # create queues + system task; CREATED → READY
    async def cleanup(self) -> None             # cancel both tasks; → CLOSED; idempotent
    async def queue_frame(self, frame: Frame, direction: FrameDirection = DOWNSTREAM) -> None

    # ── called by subclasses ────────────────────────────────
    async def push_frame(self, frame: Frame, direction: FrameDirection = DOWNSTREAM) -> None
    async def push_error(self, error: str, *, exception: BaseException | None = None, fatal: bool = False) -> None

    # ── override points ─────────────────────────────────────
    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None   # default: push_frame(frame, direction)
    async def on_start(self, frame: StartFrame) -> None          # default: no-op
    async def on_stop(self, frame: EndFrame) -> None             # default: no-op; may push final frames
    async def on_cancel(self, frame: CancelFrame) -> None        # default: no-op
    async def on_interruption(self, frame: InterruptionFrame) -> None  # default: no-op; runs after the flush, before new data
```

Lifecycle frames (`StartFrame`, `EndFrame`, `CancelFrame`, `InterruptionFrame`) **never reach `process_frame`** (D3). All other system frames (`ErrorFrame`, `UserStarted/StoppedSpeakingFrame`) do, on the system lane.

### 3.3 Internal state

```python
_prev, _next: FrameProcessor | None
_state: ProcessorState
_system_queue: asyncio.Queue[_Item]
_data_queue:   asyncio.Queue[_Item]
_system_task:  asyncio.Task[None] | None
_data_task:    asyncio.Task[None] | None
_pending_interruptions: int                # begun in queue_frame, not yet handled
_log = logger.bind(processor=self.name)
```

### 3.4 Algorithms

```python
async def queue_frame(frame, direction):
    is_system = isinstance(frame, SystemFrame)
    if state is CLOSED or (state in (STOPPED, CANCELLED) and not is_system):
        log.debug("dropping {} in state {}", frame.name, state); return
    if isinstance(frame, InterruptionFrame) and state is RUNNING:
        _begin_interruption()                     # synchronous: before any later frame queues
    lane = _system_queue if is_system else _data_queue
    lane.put_nowait((frame, direction))

def _begin_interruption():                        # runs in the *sender's* task
    _pending_interruptions += 1
    if _data_task is not current_task(): _data_task.cancel()   # request only; takes nothing new
    kept = [i for i in _drain(_data_queue) if isinstance(i[0], EndFrame)]
    for item in kept: _data_queue.put_nowait(item)             # EndFrame survives (else stop hangs)

async def push_frame(frame, direction):
    target = _next if direction is DOWNSTREAM else _prev
    if target is None: log.trace("no {} neighbour, dropping {}", direction, frame.name); return
    await target.queue_frame(frame, direction)

# ── system lane ───────────────────────────────────────────
async def _system_loop():
    while True:
        frame, direction = await _system_queue.get()
        if state in (STOPPED, CANCELLED):           # finished: transparent for system frames
            await push_frame(frame, direction); continue
        match frame:
            case StartFrame():        await _handle_start(frame, direction)
            case CancelFrame():       await _handle_cancel(frame, direction)
            case InterruptionFrame(): await _handle_interruption(frame, direction)
            case _:                   await _safe(process_frame, frame, direction)

async def _handle_start(frame, direction):
    if state is not READY: log.warning("duplicate StartFrame"); return
    try: await on_start(frame)
    except Exception as e: await push_error(str(e), exception=e, fatal=True); return
    state = RUNNING
    _data_task = create_task(_data_loop())
    await push_frame(frame, direction)

async def _handle_cancel(frame, direction):
    await _cancel_data_task()              # cancel + await, suppress CancelledError
    _drain(_data_queue)
    state = CANCELLED
    await _safe(on_cancel, frame)
    await push_frame(frame, direction)

async def _handle_interruption(frame, direction):
    if _pending_interruptions:                    # i.e. it arrived while RUNNING
        _pending_interruptions -= 1
        await cancel_and_wait(_data_task)         # the in-flight frame
        await _safe(on_interruption, frame)       # BEFORE new data runs
        if not _pending_interruptions and state is RUNNING:
            _data_task = create_task(_data_loop())  # only the last pending one restarts
    await push_frame(frame, direction)

# ── data lane ─────────────────────────────────────────────
async def _data_loop():
    while True:
        frame, direction = await _data_queue.get()
        if isinstance(frame, EndFrame):
            state = STOPPING                # interruptions now only forward
            await _safe(on_stop, frame)
            await push_frame(frame, direction)
            state = STOPPED                 # system lane keeps running until cleanup()
            return
        await _safe(process_frame, frame, direction)

async def _safe(fn, *args):
    try: await fn(*args)
    except asyncio.CancelledError: raise
    except Exception as e:
        log.exception("error in {}", fn.__name__)
        await push_error(str(e), exception=e)
```

`push_error` builds `ErrorFrame(processor=self.name, …)` and calls `push_frame(…, UPSTREAM)`.

### 3.5 Invariants
- I1. Data/control frames are passed to `process_frame` in arrival order, one at a time.
- I2. A system frame is never blocked behind a data frame (separate lane + task).
- I3. Only the system task *awaits* the data task's cancellation. `queue_frame` may *request* it (`task.cancel()`, which does not wait), and skips even that if it is running inside the data task itself, so no task ever waits on itself.
- I7. An `InterruptionFrame` drops exactly the data/control frames queued before it (except `EndFrame`). Frames queued after it are processed, after `on_interruption` returns. Three mechanisms make this hold:
  - the flush happens in `queue_frame`, at arrival;
  - the old data task is told to stop at arrival, so it cannot finish a stale frame or start a fresh one that the handler would then cancel;
  - `_pending_interruptions`: with several interruptions in flight, only the handler of the last one restarts the lane. An earlier handler restarting it could let the lane start a frame that a later interruption then cancels, if that earlier handler suspends while forwarding.
- I4. No lane task outlives `cleanup()`. `utils.tasks.cancel_and_wait` re-raises `CancelledError` only if the *caller* was cancelled **during** the wait (`current_task().cancelling()` grew). Comparing against the count before the wait matters: `PipelineTask.run()` handles its own cancellation and then cleans up; a plain `cancelling() > 0` check would abort that cleanup halfway.
- I6. The system lane lives from `setup()` to `cleanup()`. After STOPPED/CANCELLED it only forwards, so errors from processors further down still reach the task and a late `CancelFrame` still reaches a stuck processor.
- I5. A lane never dies from an `Exception`; only `CancelledError` ends it.

### 3.6 PassThroughProcessor
Base for routers (D2). Overrides `setup/cleanup` to no-ops (no lanes) and `queue_frame` to call an abstract `async def route(frame, direction)` directly. Its `state` only reflects `setup()` (READY) and `cleanup()` (CLOSED).

## 4. Pipeline

```python
class Pipeline(PassThroughProcessor):
    def __init__(self, processors: Sequence[FrameProcessor], *, name: str | None = None)
    @property processors -> list[FrameProcessor]            # direct children
    async def setup(self) / cleanup(self)                   # delegate to children (recurses via nesting)
```

Construction: `_source = _PipelineSource(self)`, `_sink = _PipelineSink(self)`; link `_source → p1 → … → pn → _sink`. Empty list allowed (source links to sink). A processor can belong to only one pipeline: `link` raises `ValueError` on reuse.

Routing:

| Receiver | Direction | Goes to |
|---|---|---|
| `Pipeline.route` | DOWNSTREAM | `_source` → `_source.next.queue_frame` (first child) |
| `Pipeline.route` | UPSTREAM | `_sink` → `_sink.prev.queue_frame` (last child) |
| `_PipelineSource.route` | UPSTREAM | `pipeline.push_frame(frame, UPSTREAM)` (leaves pipeline) |
| `_PipelineSink.route` | DOWNSTREAM | `pipeline.push_frame(frame, DOWNSTREAM)` (leaves pipeline) |

Because every router is pass-through, a nested pipeline adds zero queues or tasks.

## 5. PipelineTask

```python
@dataclass(frozen=True, kw_only=True)
class PipelineParams:
    allow_interruptions: bool = True
    audio_in_sample_rate: int = 16000
    audio_out_sample_rate: int = 24000

type ErrorHandler = Callable[[ErrorFrame], Awaitable[None]]

class PipelineTask:
    def __init__(self, pipeline: FrameProcessor, *, params: PipelineParams | None = None,
                 cancel_timeout: float = 5.0) -> None
    async def queue_frame(self, frame: Frame) -> None
    async def queue_frames(self, frames: Iterable[Frame]) -> None
    async def stop_when_done(self) -> None     # queue_frame(EndFrame())
    async def cancel(self) -> None             # idempotent
    async def run(self) -> None                # once; raises RuntimeError if re-run
    def add_error_handler(self, handler: ErrorHandler) -> None
    @property errors -> list[ErrorFrame]
    @property finished -> bool
```

Internals:

```
_TaskSource(PassThrough) ─▶ pipeline ─▶ _TaskSink(PassThrough)
   UPSTREAM ErrorFrame → _on_error()          DOWNSTREAM EndFrame    → _done.set()
   UPSTREAM other      → trace + drop         DOWNSTREAM CancelFrame → _done.set()
                                              DOWNSTREAM other       → drop (optionally captured, see §7)
```

```python
async def run():
    await pipeline.setup()
    await _source.queue_frame(StartFrame(**params))     # before the feeder exists: always first
    feeder = create_task(_feed())                       # _input_queue → _source.queue_frame
    try:
        await _done.wait()
    except asyncio.CancelledError:                      # run() itself was cancelled
        await cancel(); raise
    finally:
        feeder.cancel(); await pipeline.cleanup(); finished = True

async def cancel():
    if _finished or _cancelling: return
    _cancelling = True
    if not _ran: _done.set(); return                    # run() will return without starting
    await _source.queue_frame(CancelFrame())            # system lane: bypasses _input_queue
    try: async with asyncio.timeout(cancel_timeout): await _done.wait()
    except TimeoutError: log.warning("cancel timed out; forcing cleanup"); _done.set()

async def _on_error(frame):                # runs inside some processor's system lane
    errors.append(frame)
    for h in handlers: _spawn(_run_handler(h, frame))   # background: a slow handler must not
                                                        # hold that lane (exceptions logged)
    if frame.fatal: _spawn(cancel())         # NOT awaited: the CancelFrame must pass through
                                             # this same lane

# run() → finally: _drain_background(): asyncio.wait(pending, timeout=cancel_timeout),
#                  then cancel whatever is still running
```

Frames queued before `run()` sit in `_input_queue`; StartFrame is pushed directly so it always arrives first.

## 6. PipelineRunner

```python
class PipelineRunner:
    def __init__(self, *, handle_signals: bool = True) -> None
    async def run(self, task: PipelineTask) -> None
```

- Installs `loop.add_signal_handler(SIGINT|SIGTERM, _on_signal)`; removes them in `finally` and then **restores the previous Python-level handlers**. `remove_signal_handler` alone resets to the default, which would silently drop `asyncio.run`'s own SIGINT handler.
- First signal → `create_task(task.cancel())` (reference kept). Second signal → log and raise `KeyboardInterrupt` into the loop (force exit).
- On platforms without `add_signal_handler` (Windows), logs a warning and runs without it.

## 7. Sequences

### 7.1 Start + ordered data
```mermaid
sequenceDiagram
    participant T as PipelineTask
    participant P1
    participant P2
    participant S as TaskSink
    T->>P1: StartFrame (system lane)
    P1->>P1: on_start, spawn data task
    P1->>P2: StartFrame
    P2->>S: StartFrame
    T->>P1: TextFrame a, TextFrame b (data lane)
    P1->>P2: a
    P1->>P2: b
    P2->>S: a, b (same order)
```

### 7.2 Graceful stop (drain)
```mermaid
sequenceDiagram
    participant T as PipelineTask
    participant P as Processor
    participant S as TaskSink
    T->>P: Text a, Text b, EndFrame (all data lane)
    P->>S: a
    P->>S: b
    P->>P: on_stop (may push final frames)
    P->>S: EndFrame
    S-->>T: _done.set()
    T->>P: cleanup()
```

### 7.3 Interruption
```mermaid
sequenceDiagram
    participant U as Upstream
    participant P as Processor
    participant D as Downstream
    Note over P: data task busy on frame 1, frames 2..n queued
    U->>P: queue_frame(InterruptionFrame)
    Note over P: synchronously: drop 2..n (keep EndFrame),<br/>request data-task cancel, pending += 1
    U->>P: queue_frame(TextFrame "fresh")  (kept)
    P->>P: system lane: await frame 1 cancelled
    P->>P: on_interruption()
    P->>P: restart data task (pending == 0)
    P->>D: InterruptionFrame
    P->>D: TextFrame "fresh"
```

### 7.4 Error
```mermaid
sequenceDiagram
    participant TS as TaskSource
    participant P1
    participant P2
    P1->>P2: TextFrame
    P2->>P2: process_frame raises
    P2->>P1: ErrorFrame (UPSTREAM, system lane)
    P1->>TS: ErrorFrame
    TS->>TS: record, call handlers, cancel() if fatal
    Note over P2: data lane keeps running
```

## 8. Edge cases

| Case | Behaviour |
|---|---|
| Data frame before StartFrame | Waits in data queue; processed after start. |
| Second StartFrame | Warning, ignored, not forwarded. |
| Data/control frame after EndFrame/Cancel | Dropped at `queue_frame` with debug log. |
| System frame after EndFrame/Cancel | Forwarded unprocessed (I6). |
| Any frame after `cleanup()` | Dropped. |
| `on_start` raises | Fatal `ErrorFrame` upstream; processor stays READY; task cancels. |
| Interruption before start / after stop | Just forwarded. |
| Interruption while EndFrame is queued | EndFrame survives the flush and is re-queued, so graceful stop still completes. |
| Frame queued right after an interruption, before the system lane runs | Kept and processed after `on_interruption` (I7). |
| Several interruptions back to back | Each flushes what was queued before it; only the last handler restarts the data lane (I7). |
| `on_interruption` is slow | New data waits: the data lane restarts only after the hook returns. |
| Interruption while data task is in `on_stop` | Not possible to lose EndFrame: once `on_stop` starts, state is set to `STOPPING` and interruptions only forward. |
| `cancel()` called twice / after finish | No-op. |
| CancelFrame never reaches sink (stuck processor) | `cancel_timeout` → forced cleanup. |
| Processor with no neighbour | `push_frame` drops with trace log. |
| Same processor in two pipelines | `link` raises `ValueError` if already linked in that direction. |

## 9. Logging
- `loguru` everywhere; each processor uses `logger.bind(processor=name)`.
- Levels: lifecycle at `DEBUG`, every frame hop at `TRACE`, swallowed exceptions at `ERROR` with traceback.
- Library never configures sinks; examples do.

## 10. Test plan

`tests/utils.py`:

```python
async def run_test(
    processor: FrameProcessor,
    *,
    frames_to_send: Sequence[Frame | tuple[Frame, FrameDirection]],
    expected_down: Sequence[type[Frame]],
    expected_up: Sequence[type[Frame]] = (),
    ignore_lifecycle: bool = True,     # strip StartFrame/EndFrame from captured lists
    timeout: float = 2.0,
) -> tuple[list[Frame], list[Frame]]   # (captured_down, captured_up) for content asserts
```

Wiring: `PipelineTask(Pipeline([before, processor, after]))`, where `before`/`after` are forwarding `Capture`s that record upstream/downstream frames respectively, so no test-only hooks exist in production code. Frames are pushed in order after `StartFrame` is seen (upstream ones from `after`), then `stop_when_done()` drains everything. Type comparison is exact.

| Test file | Cases |
|---|---|
| `test_frames.py` | unique increasing ids; `name` format; family membership of every frame; audio length validation; `TranscriptionFrame` not a `TextFrame` |
| `test_frame_processor.py` | link chaining + double-link error; **ordering preserved**; **upstream propagation**; **system frames overtake queued data** (gate processor blocked on `Event`); **EndFrame drains then stops**; **CancelFrame stops immediately** (queued data never processed); frames after stop dropped; **error → ErrorFrame upstream** and lane survives |
| `test_interruptions.py` | A → B chain: frame sent right after an interruption survives (regression); before-dropped/after-kept; back-to-back interruptions; hook runs before new data; in-flight frame finishing after the interruption is not pushed; only the last pending interruption restarts the lane. Each I7 mechanism has a test that fails without it. |
| `test_pipeline.py` | routing both directions; **nested pipelines**; empty pipeline; no extra tasks created by routers |
| `test_pipeline_task.py` | StartFrame first even if frames queued before `run`; `stop_when_done`; `cancel`; cancel timeout; fatal error cancels; error handlers called; a slow handler does not block later system frames; pending handlers finish before `run()` returns; `run()` cancelled externally |
| `test_runner.py` | SIGINT/SIGTERM to own pid → task cancelled; previous handlers restored; `handle_signals=False`; second signal → `KeyboardInterrupt` (skipped on Windows) |
| `test_tasks_utils.py` | `cancel_and_wait`, incl. the earlier-cancellation regression |
| `test_run_test.py` | the harness itself catches wrong sequences |

All tests: `pytest-asyncio` auto mode + `pytest-timeout` (default 5 s).

## 11. Tooling

- `pyproject.toml`: `requires-python = ">=3.12"`, deps `loguru`; dev group `pytest`, `pytest-asyncio`, `pytest-timeout`, `ruff`, `pyright`.
- ruff: `line-length = 100`, rules `E,F,I,B,UP,SIM,ASYNC,RUF`.
- CI (`.github/workflows/ci.yml`): `astral-sh/setup-uv` → `uv sync` → `ruff check` → `ruff format --check` → `pyright` → `pytest`.

---

# Part II — Local voice loop (Phase 2)

Protocol details marked ⓥ come from provider docs (Dec 2026). They are re-checked against the live docs when each service is implemented.

## 12. Module layout (Phase 2 additions)

```
src/voxpipe/
├── frames/
│   ├── system.py        + BotStartedSpeakingFrame, BotStoppedSpeakingFrame, MetricsFrame;
│   │                      UserStoppedSpeakingFrame gains speech_ended_at
│   ├── data.py          + TTSTextFrame, LLMContextFrame
│   ├── metrics.py       MetricsData, TTFBMetricsData, ProcessingMetricsData, LatencyMetricsData
│   └── context.py       LLMContext (pure data: no voxpipe imports, avoids cycles)
├── audio/
│   ├── pcm.py           pcm16_to_float32, float32_to_pcm16, rms, chunk_bytes
│   ├── resampler.py     StreamResampler (soxr)
│   ├── chunker.py       AudioChunker (fixed-size re-chunking)
│   └── vad/
│       ├── analyzer.py  VADParams, VADState, VADEvent, VADAnalyzer (state machine)
│       ├── silero.py    SileroVADAnalyzer (onnxruntime)
│       └── data/silero_vad.onnx   (vendored, MIT; see NOTICE)
├── transports/
│   ├── base.py          TransportParams, BaseTransport, BaseInputTransport, BaseOutputTransport
│   ├── memory.py        MemoryTransport
│   └── local.py         LocalAudioTransport (sounddevice, imported lazily)
├── services/
│   ├── base.py          AIService, STTService, LLMService, TTSService
│   ├── websocket.py     ReconnectingWebSocket
│   ├── deepgram.py      DeepgramSTTService
│   ├── openai.py        OpenAILLMService (Groq, Ollama, … via base_url)
│   └── sarvam.py        SarvamTTSService
├── processors/
│   ├── aggregators.py   LLMUserAggregator, LLMAssistantAggregator, SentenceAggregator
│   └── metrics.py       TurnLatencyObserver
└── utils/
    └── clock.py         Clock protocol, LoopClock
```

**Dependencies.** Core adds `numpy` and `soxr`. Optional extras: `vad` (`onnxruntime`), `local` (`sounddevice`), `deepgram` / `sarvam` (`websockets`), `openai` (`openai`), and `all`. The dev group installs `all` plus `python-dotenv`.

**Pyright.** Strict mode extends to `audio/`, `transports/base.py`, `transports/memory.py`, `services/base.py`, `services/websocket.py` and `processors/`. Provider modules and `transports/local.py` (untyped third-party libraries) stay in standard mode.

## 13. Frames (additions)

| Frame | Family | Fields | Notes |
|---|---|---|---|
| `UserStoppedSpeakingFrame` | System | `speech_ended_at: float \| None = None` | Loop time of the last voiced audio; the VAD sets it. |
| `BotStartedSpeakingFrame` | System | — | Pushed by the output transport, both directions (D18). |
| `BotStoppedSpeakingFrame` | System | — | Same. |
| `MetricsFrame` | System | `data: list[MetricsData]` | Pushed downstream; reaches the task's metrics handlers. |
| `TTSTextFrame` | Data | `text: str` | Text whose audio precedes it in the stream. Sibling of `TextFrame` (D16). |
| `LLMContextFrame` | Data | `context: LLMContext` | "Run the LLM on this context." |

```python
# frames/metrics.py
@dataclass(frozen=True, kw_only=True)
class MetricsData:              processor: str; model: str | None = None
class TTFBMetricsData(MetricsData):       value: float   # seconds
class ProcessingMetricsData(MetricsData): value: float   # seconds
class LatencyMetricsData(MetricsData):    name: str; value: float

# frames/context.py
class LLMContext:
    def __init__(self, messages: list[dict[str, Any]] | None = None) -> None
    @property messages -> list[dict[str, Any]]            # a copy
    def add_message(self, role: Literal["system", "user", "assistant"], content: str) -> None
    def add_user(self, text: str) / add_assistant(self, text: str) -> None
    # Consecutive same-role messages are merged (keeps the list valid for strict
    # OpenAI-compatible servers if, e.g., two user turns land without a reply in between).
```

## 14. Audio utilities

```python
# audio/pcm.py   (PCM16 = signed 16-bit little-endian, mono unless stated)
def pcm16_to_float32(audio: bytes) -> npt.NDArray[np.float32]        # [-1.0, 1.0)
def float32_to_pcm16(samples: npt.NDArray[np.float32]) -> bytes      # clips to [-1, 1]
def rms(audio: bytes) -> float                                       # 0..1, for VAD min_volume
def chunk_bytes(sample_rate: int, ms: int = 20, channels: int = 1) -> int  # 16k/20ms → 640

# audio/resampler.py
class StreamResampler:
    def __init__(self, in_rate: int, out_rate: int, *, quality: str = "HQ") -> None
    def process(self, audio: bytes) -> bytes      # stateful; identity fast path if rates equal
    def flush(self) -> bytes                      # drain the filter tail (end of stream)
    def reset(self) -> None                       # drop state (interruption)

# audio/chunker.py
class AudioChunker:
    def __init__(self, chunk_size: int) -> None                    # in bytes
    def push(self, audio: bytes) -> list[bytes]                    # complete chunks only
    def flush(self, *, pad: bool = True) -> bytes | None           # remainder, zero-padded
    def reset(self) -> None
```

## 15. VAD

```python
class VADState(enum.Enum): QUIET, STARTING, SPEAKING, STOPPING
class VADEvent(enum.Enum): STARTED, STOPPED

@dataclass(frozen=True, kw_only=True)
class VADParams:
    confidence: float = 0.7
    start_secs: float = 0.2
    stop_secs: float = 0.6          # D15
    min_volume: float = 0.0         # rms gate; 0 disables

class VADAnalyzer(ABC):
    def __init__(self, *, sample_rate: int, params: VADParams = VADParams()) -> None
    @property @abstractmethod window_samples -> int          # Silero: 512 @ 16 kHz
    @abstractmethod def voice_confidence(self, window: bytes) -> float
    def analyze(self, audio: bytes) -> list[VADEvent]          # any length; buffers windows
    @property state -> VADState
    def reset(self) -> None
```

`analyze` splits the audio into windows and, for each, computes `voiced = confidence ≥ c and rms ≥ min_volume`. It then advances the state machine (HLD §15) using window counts: `start_windows = ceil(start_secs / window_secs)`, and the same for stop. It returns the events emitted for this batch, in order.

**Silero.** An `onnxruntime.InferenceSession` on the vendored model, using the CPU provider with `intra_op_num_threads=1`. It keeps the recurrent `state` tensor and the last 64-sample context between windows, as the v5 model expects ⓥ. Supports 16 kHz and 8 kHz only. `reset()` zeroes the state.

## 16. Transports

```python
@dataclass(frozen=True, kw_only=True)
class TransportParams:
    audio_in_enabled: bool = True
    audio_out_enabled: bool = True
    vad_analyzer: VADAnalyzer | None = None
    output_prebuffer_ms: int = 60          # how far playback runs ahead of real time

class BaseTransport(ABC):
    def __init__(self, params: TransportParams | None = None, *,
                 clock: Clock | None = None, name: str | None = None) -> None
    def input(self) -> BaseInputTransport        # created once, cached
    def output(self) -> BaseOutputTransport      # created once, cached
    clock: Clock                                 # LoopClock unless injected

    # shared connection, refcounted by holder (idempotent, guarded by an asyncio.Lock):
    async def attach(self, holder: FrameProcessor, start: StartFrame) -> None  # first → connect()
    async def detach(self, holder: FrameProcessor) -> None                     # last  → disconnect()

    # the only methods a concrete transport implements:
    @abstractmethod async def connect(self, start: StartFrame) -> None   # feed captured audio to
                                                                          # self.input().feed_audio
    @abstractmethod async def disconnect(self) -> None
    @abstractmethod async def write_audio(self, chunk: bytes) -> None    # one 20 ms chunk, out rate
    @abstractmethod async def clear_audio(self) -> None                  # drop unplayed device audio
```

### 16.1 BaseInputTransport (has lanes)

```python
class BaseInputTransport(FrameProcessor):
    # called by the concrete transport, from the event loop (never from a device thread):
    def feed_audio(self, audio: bytes, sample_rate: int) -> None    # non-blocking enqueue

    on_start:  transport.attach(self, start); resampler(in_rate → audio_in_sample_rate);
               chunker(20 ms); start _input_task
    _input_task loop:
        audio = await _raw.get(); audio = resampler.process(audio)
        for chunk in chunker.push(audio):
            if vad: for event in vad.analyze(chunk): await _on_vad_event(event)
            await push_frame(InputAudioRawFrame(chunk, sample_rate=in_rate))
    _on_vad_event(STARTED): push UserStartedSpeakingFrame;
                            if start.allow_interruptions: push InterruptionFrame      (D17)
    _on_vad_event(STOPPED): push UserStoppedSpeakingFrame(speech_ended_at=…)
    on_stop:   stop accepting; let _input_task process everything already fed (None
               sentinel), then transport.detach()      (graceful: no captured audio lost)
    on_cancel / cleanup: cancel _input_task; transport.detach()
```

VAD events are pushed **before** the audio chunk that completed them, and the `InterruptionFrame` right after `UserStartedSpeakingFrame`.

### 16.2 BaseOutputTransport (has lanes, plus a player task)

```python
type _Item = bytes | tuple[Frame, FrameDirection]     # 20 ms chunk, or a frame to forward

class BaseOutputTransport(FrameProcessor):       # concrete; calls transport.write_audio/clear_audio
    process_frame(frame, direction):
        UPSTREAM            → push_frame(frame, UPSTREAM)              (never queued)
        OutputAudioRawFrame → for c in chunker.push(resample(frame)): _playback.put(c)
        other data/control  → _flush_tail(): resampler.flush() for every resampler (its filter
                              holds back ~25 ms that would otherwise never play), then the
                              chunker's padded remainder; then _playback.put((frame, direction))
    _player loop:
        item = await _playback.get()
        chunk  → if not _speaking: _speaking = True; push BotStarted ↑↓; _next = clock.now()
                 if clock.now() > _next + CHUNK: _next = clock.now()       # underrun: don't burst
                 await clock.sleep_until(_next - prebuffer); await write_audio(chunk); _next += CHUNK
        frame  → await push_frame(*item)
                 if TTSStoppedFrame and _speaking: _speaking = False; push BotStopped ↑↓
    on_interruption: cancel _player; _playback = new; chunker.reset(); resampler.reset()
                     await clear_audio(); if _speaking: _speaking = False; push BotStopped ↑↓
                     restart _player
    on_stop:  _playback.put(_DRAINED marker) and wait for the player to reach it; stop _player
    on_cancel: cancel _player; clear_audio()
```

`CHUNK` = 0.02 s. With `prebuffer = 60 ms`, playback writes the current chunk plus up to 60 ms ahead (4 chunks at a time), so the device ring buffer holds ≤ 80 ms. That is the most an interruption can leave playing before `clear_audio()` takes effect.

### 16.3 MemoryTransport

- `feed_input(audio: bytes, sample_rate: int = 16000)`: queues audio for the input side.
- `connect_calls`, `disconnect_calls`, `clear_calls`, `chunks_written` (sizes): for assertions.
- `output_audio() -> bytes`: everything written so far.
- `written_at: list[float]`: clock time of each write, so tests can assert real-time pacing with `FakeClock`.

### 16.4 LocalAudioTransport

`LocalAudioTransport(params, *, input_device=None, output_device=None, device_rate=None, sounddevice_module=None)`.

- `device_rate` defaults to the pipeline's **output** rate, so playback needs no resampling (PortAudio/PulseAudio convert for the hardware). Input is resampled to 16 kHz by the base input transport.
- If `device_rate` differs, `write_audio` resamples with soxr `QQ` (≈0.1 ms held back). The default `HQ` holds back ≈25 ms, and `write_audio` has no end-of-stream signal to flush it, so the end of every reply would be cut.
- `sounddevice_module` injects a fake in unit tests.

- `connect` opens one `sounddevice.RawStream` (duplex, int16, mono, blocksize = 20 ms at the device rate).
- The callback runs on the PortAudio thread and does two things:
  1. Calls `loop.call_soon_threadsafe(input.feed_audio, bytes(indata), rate)`.
  2. Fills `outdata` from a `threading.Lock`-guarded `bytearray` ring buffer, with zeros on underrun.
- `write_audio` appends to that ring buffer; `clear_audio` empties it.
- Resampling between the device rate and the pipeline rates happens in the base classes.
- `sounddevice` is imported inside `connect`, so importing the module never needs PortAudio.

## 17. Services

```python
class AIService(FrameProcessor):
    def __init__(self, *, model: str | None = None, name: str | None = None) -> None
    def start_ttfb(self) -> None                 # no-op if already running
    async def stop_ttfb(self) -> None            # pushes MetricsFrame([TTFBMetricsData]) once
    def reset_ttfb(self) -> None                 # cancelled request: no metric

class STTService(AIService):
    @abstractmethod async def send_audio(self, audio: bytes) -> None
    @abstractmethod async def finalize(self) -> None      # "user stopped: flush results now"
    async def push_transcription(self, text: str, *, final: bool) -> None
        # used by subclasses; stops the TTFB clock on the first final after UserStopped
    process_frame: InputAudioRawFrame → send_audio (consumed, not forwarded)
                   UserStoppedSpeakingFrame → start_ttfb(); finalize(); forward
                   other → forward

class LLMService(AIService):
    @abstractmethod def stream_completion(self, messages: list[dict[str, Any]]) -> AsyncIterator[str]
    process_frame: LLMContextFrame / LLMMessagesFrame →
                       push LLMFullResponseStartFrame; start_ttfb()
                       async for token in stream_completion(...):
                           stop_ttfb() on the first; push TextFrame(token)
                       push LLMFullResponseEndFrame
                   other → forward
    # An interruption cancels the data task inside the `async for`; the stream's
    # `async with` closes the HTTP response. No End frame is pushed (the assistant
    # aggregator commits on the InterruptionFrame instead).

class TTSService(AIService):
    def __init__(self, *, sample_rate: int | None = None, ...)   # None → StartFrame's out rate
    @abstractmethod def synthesize(self, text: str) -> AsyncIterator[bytes]   # PCM16 at sample_rate
    process_frame:
        LLMFullResponseStartFrame → _in_response = True; forward
        TextFrame(text)           → if not _speaking: push TTSStartedFrame; _speaking = True
                                    start_ttfb(); async for audio in synthesize(text):
                                        stop_ttfb() on the first; push OutputAudioRawFrame
                                    push TTSTextFrame(text)
                                    if not _in_response: push TTSStoppedFrame; _speaking = False
        LLMFullResponseEndFrame   → if _speaking: push TTSStoppedFrame; reset; forward
        other                     → forward
    on_interruption: _speaking = _in_response = False; reset_ttfb(); await reset_connection()
```

### 17.1 ReconnectingWebSocket

```python
class ReconnectingWebSocket:
    def __init__(self, url: str, *, headers: Mapping[str, str],
                 on_message: Callable[[str | bytes], Awaitable[None]],
                 on_fatal: Callable[[Exception], Awaitable[None]],
                 keepalive: tuple[float, str] | None = None,       # (interval_s, text message)
                 max_retries: int = 5, backoff: tuple[float, float] = (0.25, 8.0),
                 name: str) -> None
    async def connect(self) -> None    # starts the receive and keepalive tasks
    async def send(self, data: str | bytes) -> None   # waits for a reconnect in progress
    async def reset(self) -> None      # close + reconnect (TTS after interruption)
    async def close(self) -> None      # intentional; no reconnect
    connected: bool
```

- **Receive loop:** `async for msg in ws: await on_message(msg)`.
- **Unexpected close:** reconnect with exponential backoff and jitter. After `max_retries` it calls `on_fatal`, and the service pushes a fatal `ErrorFrame`.
- The keepalive message is sent when nothing has been sent for `interval_s`.

### 17.2 DeepgramSTTService ⓥ

- **URL:** `wss://api.deepgram.com/v1/listen?model=nova-3&encoding=linear16&sample_rate=16000&channels=1&interim_results=true&punctuate=true&smart_format=true&language=en`.
- **Auth header:** `Authorization: Token <key>`.
- **Sending:**
  - audio is sent as binary messages;
  - `finalize()` sends `{"type": "Finalize"}`;
  - keepalive sends `{"type": "KeepAlive"}` every 5 s;
  - `on_stop` sends `{"type": "CloseStream"}`.
- **Receiving:** a `Results` message → `push_transcription(alternatives[0].transcript, final=is_final)`. Empty transcripts are ignored. `Metadata`, `SpeechStarted` and `UtteranceEnd` are logged at TRACE.

### 17.3 OpenAILLMService ⓥ

```python
OpenAILLMService(*, api_key: str, model: str, base_url: str | None = None,
                 temperature: float | None = None, max_tokens: int | None = None,
                 http_client: httpx.AsyncClient | None = None)       # tests inject MockTransport
stream_completion: async with await client.chat.completions.create(model=…, messages=…, stream=True)
                   as stream: async for chunk in stream: yield chunk.choices[0].delta.content or ""
```

Groq: `base_url="https://api.groq.com/openai/v1"`. Ollama: `"http://localhost:11434/v1"`. Swapping is configuration only.

### 17.4 SarvamTTSService ⓥ

- **URL:** `wss://api.sarvam.ai/text-to-speech/ws?model=bulbul:v3&send_completion_event=true`.
- **Auth header:** `Api-Subscription-Key: <key>`.
- **On connect:** send `{"type": "config", "data": {"language_code": "en-IN", "speaker": …, "speech_sample_rate": "24000", "output_audio_codec": "linear16", …}}`.
- **`synthesize(text)`:**
  1. Send `{"type": "text", "data": {"text": text}}` (≤ 500 characters per message; longer text is split), then `{"type": "flush"}`.
  2. Read from the per-connection message queue: yield the base64-decoded `audio` messages until `{"type": "event", "data": {"event_type": "final"}}`.
  3. An `{"type": "error"}` message raises, which becomes an `ErrorFrame`.
- **Keepalive:** `{"type": "ping"}` every 20 s; the server closes idle connections after 60 s.
- **`reset_connection()`** (after an interruption): `ReconnectingWebSocket.reset()` plus a fresh queue. Audio still in flight for the cancelled flush can then never leak into the next sentence.

## 18. Aggregators (lane-less, D19)

All three subclass `PassThroughProcessor` and override `route(frame, direction)`. They never await anything except `push_frame`, which is non-blocking, and they forward every frame they don't consume.

### 18.1 LLMUserAggregator(context, *, transcript_timeout=0.5)

State: `_parts: list[str]`, `_speaking`, `_turn_ended`, `_interim_pending`, `_timer: Task | None`.

| Frame | Action |
|---|---|
| `UserStartedSpeakingFrame` | `_speaking = True; _turn_ended = False`; cancel `_timer` (a paused speaker continues the same turn) |
| `TranscriptionFrame(final=False)` | `_interim_pending = bool(text)`; `_last_interim = text` |
| `TranscriptionFrame(final=True)` | `_parts.append(text); _interim_pending = False`; `_maybe_commit()` |
| `UserStoppedSpeakingFrame` | `_speaking = False; _turn_ended = True`; start `_timer(transcript_timeout)`; `_maybe_commit()` |
| timer fires | if `_parts` or `_last_interim`: commit (falls back to the last interim if no final ever came) |

- `_maybe_commit`: if `_turn_ended and _parts and not _interim_pending`, then commit.
- `commit`: `context.add_user(" ".join(_parts))`, push `LLMContextFrame(context)` downstream, reset state, cancel the timer.
- All transcription frames are consumed; speaking frames are forwarded.
- `EndFrame` / `CancelFrame` cancel the timer.

### 18.2 SentenceAggregator

- `_buf: str`.
- **`TextFrame`:** `_buf += text`, then emit every complete sentence. A sentence ends at `[.!?…]+["')\]]*` followed by whitespace, unless the word before the dot is a known abbreviation (`Mr Mrs Ms Dr St vs etc e.g i.e`). A dot between digits (`3.14`) is never a boundary, since no whitespace follows it. Each sentence is emitted as `TextFrame(sentence.strip())`.
- **`LLMFullResponseStartFrame`:** clear `_buf` and forward.
- **`LLMFullResponseEndFrame`:** emit the remainder if it isn't blank, then forward.
- **`InterruptionFrame`:** clear `_buf` and forward.

### 18.3 LLMAssistantAggregator(context)

| Frame | Action |
|---|---|
| `LLMFullResponseStartFrame` | `_parts.clear()` |
| `TTSTextFrame` | `_parts.append(text)` (its audio has played: D12) |
| `LLMFullResponseEndFrame` | commit |
| `InterruptionFrame` | commit (what was played so far), then forward |

`commit` calls `context.add_assistant(" ".join(_parts))` if `_parts` isn't empty, then clears it. Every frame is forwarded.

## 19. Metrics

- `PipelineTask.add_metrics_handler(handler: Callable[[MetricsFrame], Awaitable[None]])`. When a `MetricsFrame` reaches the task sink, it is logged at DEBUG and each handler is spawned (as for errors).
- **`TurnLatencyObserver`** (lane-less, placed last):
  - on `UserStoppedSpeakingFrame`: stores `t_stop = clock.now()` and `t_end = frame.speech_ended_at`;
  - on the first `BotStartedSpeakingFrame` after that, pushes `MetricsFrame` with `LatencyMetricsData("pipeline", now - t_stop)` and `("perceived", now - t_end)`, then logs both at INFO.

## 20. Sequences

### 20.1 One normal turn
```mermaid
sequenceDiagram
    participant In as transport.input
    participant STT
    participant UA as user_agg
    participant LLM
    participant SA as sentence_agg
    participant TTS
    participant Out as transport.output
    participant AA as assistant_agg
    In->>STT: InputAudioRawFrame* (user speaking)
    STT-->>UA: TranscriptionFrame(final=False)*
    In->>STT: UserStoppedSpeakingFrame
    STT->>STT: finalize()  (TTFB clock starts)
    STT-->>UA: TranscriptionFrame(final=True)
    UA->>LLM: LLMContextFrame (user message appended)
    LLM->>SA: LLMFullResponseStart, TextFrame (tokens)…
    SA->>TTS: TextFrame (sentence 1)
    TTS->>Out: TTSStarted, OutputAudioRawFrame*, TTSTextFrame(s1)
    Out->>AA: BotStartedSpeaking (first chunk written)
    Out->>AA: TTSTextFrame(s1) (after s1's audio played)
    LLM->>SA: …, LLMFullResponseEnd
    TTS->>Out: … TTSTextFrame(sN), TTSStopped, LLMFullResponseEnd
    Out->>AA: TTSTextFrame(sN), TTSStopped, LLMFullResponseEnd
    AA->>AA: context.add_assistant(s1 … sN)
```

### 20.2 Barge-in while the bot is speaking
```mermaid
sequenceDiagram
    participant In as transport.input
    participant LLM
    participant TTS
    participant Out as transport.output
    participant AA as assistant_agg
    Note over Out: playing s2; s3 audio + TTSTextFrame(s3) queued
    In->>LLM: UserStartedSpeaking, InterruptionFrame (system lane)
    LLM->>LLM: flush on arrival, cancel stream, hook, restart
    LLM->>TTS: InterruptionFrame
    TTS->>TTS: cancel synthesize(), reset WS connection
    TTS->>Out: InterruptionFrame
    Out->>Out: drop playback queue (s2 rest, s3), clear device buffer
    Out->>AA: BotStoppedSpeaking, InterruptionFrame
    AA->>AA: commit "s1" (only fully played sentences)
```

## 21. Edge cases (Phase 2)

| Case | Behaviour |
|---|---|
| Final transcript arrives after `UserStoppedSpeaking` | Normal case: the commit waits for it (`_interim_pending`) or for `transcript_timeout`. |
| `UserStoppedSpeaking` arrives after the final | `_maybe_commit` runs on the stop frame. Both orders are tested. |
| No final transcript (STT silent) | The timer commits the last interim; if there is none, nothing is committed and no LLM call is made. |
| User resumes before the commit | `UserStartedSpeaking` cancels the timer; the same turn continues. |
| Interruption with no bot audio playing | Every stage flushes (cheap) and the assistant aggregator commits nothing. Phase 3 refines this (D17). |
| Sentence longer than 500 characters | TTS splits it on whitespace into several `text` messages before the `flush`. |
| TTS returns a different sample rate | The output transport resamples (`StreamResampler` per rate). |
| WebSocket drops mid-turn | Reconnect with backoff. The in-flight sentence fails, giving a non-fatal `ErrorFrame`. After `max_retries`, a fatal error cancels the task. |
| Sarvam credit exhausted (402) / Groq rate-limited (429) | A non-fatal `ErrorFrame` with the provider's message; the turn produces no audio. |
| Device underrun (TTS slower than real time) | The callback plays silence; the player resets `_next` so it doesn't burst. |
| `EndFrame` while the bot is speaking | The output transport plays out its queue, then forwards `EndFrame`. |

## 22. Configuration

`.env.example` (committed) lists `DEEPGRAM_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, `LLM_BASE_URL=https://api.groq.com/openai/v1`, `LLM_MODEL`, `SARVAM_MODEL=bulbul:v3`, `SARVAM_SPEAKER`, `VAD_STOP_SECS=0.6`. Only `examples/` read it.

## 23. Test plan (one PR per item)

| PR | Tests |
|---|---|
| 1. Audio utilities | PCM round-trip and clipping; `rms` of known signals; the resampler keeps a sine's frequency (FFT peak) across 16k↔24k↔48k; streaming in chunks equals one-shot within tolerance (no boundary clicks); chunker sizes, remainder and padding |
| 2. BaseTransport + MemoryTransport | refcounted connect/disconnect; input → 20 ms frames at the pipeline rate; output re-chunking; real-time pacing with `FakeClock`; BotStarted/Stopped both directions; text forwarded only after its audio; interruption drops queued audio and text and emits BotStopped; `EndFrame` drains |
| 3. LocalAudioTransport | unit: a fake `sounddevice` module injected (callback → `feed_audio`; ring buffer fill/underrun/clear). Manual: `examples/02_loopback.py` |
| 4. VAD | state machine on synthetic confidence sequences (every transition, start/stop thresholds); Silero on committed WAV fixtures (speech → STARTED…STOPPED; silence and noise → nothing); input transport emits UserStarted + Interruption + UserStopped with `speech_ended_at` |
| 5. Service bases + MetricsFrame | TTFB measured once per request and reset on interruption; STT/LLM/TTS frame contracts against fake subclasses; metrics handlers on the task; `ReconnectingWebSocket` against a fake server (reconnect, backoff, keepalive, fatal after retries) |
| 6. Providers | Deepgram, Sarvam: scripted fake WebSocket servers (protocol messages, finalize, completion event, error messages, reset after interruption). OpenAI: `httpx.MockTransport` serving SSE chunks; cancellation closes the response. `@pytest.mark.live` smoke tests for each |
| 7. Context + aggregators | `LLMContext` merging; user aggregator in both arrival orders, timer fallback, resume; sentence splitting table (abbreviations, decimals, quotes, ellipsis, end flush); assistant aggregator commits on End and partially on Interruption |
| 8. Voice bot example | `examples/03_voice_bot.py --memory input.wav` runs end-to-end against fake services in `tests/test_examples.py`; live run is manual |

## 24. Tooling changes

- `pyproject.toml`:
  - extras as in §12;
  - pytest markers `live` (registered) and `addopts = "-m 'not live'"`;
  - pyright strict paths as in §12.
- CI: unchanged commands. `uv sync --all-extras` installs everything except PortAudio, which unit tests never load.
- `NOTICE`: Silero VAD model attribution (MIT).
