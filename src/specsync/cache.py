"""Bounded front store in front of the counters.

The store is keyed by the full ``(kind, value)`` pair, so two families that
happen to share a value can never overwrite each other.  Capacity is fixed
and eviction is least-recently-used, which bounds both the entry count and
the snapshot size.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least-recently-used entry past capacity.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes``
    Order-free encoding of :meth:`entries`.
"""

from __future__ import annotations

from collections import OrderedDict

from .ingest import FACETS

DEFAULT_CAPACITY = 36
HEADER = b"SSC1"


def _encode_varint(number):
    out = bytearray()
    while number >= 0x80:
        out.append((number & 0x7F) | 0x80)
        number >>= 7
    out.append(number)
    return bytes(out)


class Cache:
    """Front store of per-key counters, bounded and LRU-evicted."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        """A warm read costs no probe work; only a miss triggers real work."""
        slot = self._items.get((kind, value))
        if slot is None:
            if meter is not None:
                meter["cache_misses"] = meter.get("cache_misses", 0) + 1
            return None
        if meter is not None:
            meter["cache_hits"] = meter.get("cache_hits", 0) + 1
        self._items.move_to_end((kind, value))
        return slot

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        self._items[key] = {"n": int(stat["n"]), "top": list(stat["top"])}
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        return self._items.get((kind, value))

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], slot["top"])
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        out = bytearray(HEADER)
        out += _encode_varint(len(self._items))
        for kind, value in sorted(self._items):
            out.append(FACETS.index(kind))
            raw = value.encode("utf-8")
            out += _encode_varint(len(raw))
            out += raw
        return bytes(out)
