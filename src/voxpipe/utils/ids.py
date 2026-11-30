"""Process-wide monotonically increasing identifiers."""

import itertools

_counter = itertools.count(1)


def next_id() -> int:
    """Return the next unique id. Safe within one event loop (no awaits)."""
    return next(_counter)
