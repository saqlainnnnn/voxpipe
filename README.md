# voxpipe

A from-scratch asyncio framework for real-time voice AI agents: typed frames flowing through a chain of processors, with interruption (barge-in) as a first-class concern.

> Work in progress — Phase 1 (core engine). See [docs/design/hld.md](docs/design/hld.md) and [docs/design/lld.md](docs/design/lld.md).

## Development

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pyright
uv run pytest
```
