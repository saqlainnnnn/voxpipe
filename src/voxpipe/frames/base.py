"""Base frame types.

A frame's *family* decides how processors schedule it (see docs/design/hld.md §4):

- ``SystemFrame``: high priority, handled on the system lane, overtakes queued work.
- ``DataFrame``: content, strictly ordered on the data lane.
- ``ControlFrame``: control signals that must stay ordered with data (data lane).
"""

from dataclasses import dataclass, field
from typing import Any

from voxpipe.utils.ids import next_id


@dataclass(kw_only=True)
class Frame:
    """Base of every frame. Treat frames as immutable once pushed."""

    id: int = field(init=False, default_factory=next_id)
    name: str = field(init=False, default="")
    pts: int | None = None
    """Presentation timestamp in nanoseconds, if known."""
    metadata: dict[str, Any] = field(default_factory=dict[str, Any])

    def __post_init__(self) -> None:
        self.name = f"{type(self).__name__}#{self.id}"


@dataclass(kw_only=True)
class SystemFrame(Frame):
    """High-priority frame that bypasses queued data and control frames."""


@dataclass(kw_only=True)
class DataFrame(Frame):
    """Ordered content frame."""


@dataclass(kw_only=True)
class ControlFrame(Frame):
    """Ordered control frame; travels in order with data frames."""
