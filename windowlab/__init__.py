"""Bounded incremental event-time tumbling-window analytics."""

from .core import Engine, StreamError, decode_event

__all__ = ["Engine", "StreamError", "decode_event"]
