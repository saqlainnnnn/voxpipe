# voxpipe — Low-Level Design (Phase 1)

> Status: **Accepted** · Read [hld.md](hld.md) first. Decision IDs (D1…) refer to HLD §6.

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
