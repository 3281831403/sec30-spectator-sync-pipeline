"""Counters per family and value, with a compact order-free encoding.

Contract
--------
``KINDS``
    The families this index counts (all five queryable facets).
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family, including the
    banding rules for tickb / lagb / skewb.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact binary encoding of the whole stored state.  The encoding is
    independent of ingestion order.
"""

from __future__ import annotations

from .ingest import ID_FIELD, FACETS, FACET_POOLS, bump

KINDS = FACETS
TOP = 7
HEADER = b"SSI1"

# (kind, source expression, band edges, band codes)
_BANDS = {
    'tickb': ('ticks', (3, 6, 8), ('t0', 't1', 't2', 't3')),
    'lagb': ('gap', (2, 4, 7), ('k0', 'k1', 'k2', 'k3')),
    'skewb': ('sum', (15, 32, 55), ('m0', 'm1', 'm2', 'm3')),
}


def _band(value, edges, codes):
    """Code of ``value`` in one banded family."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = _BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    if source == 'gap':
        value = abs(int(record['ticks']) - int(record['lag']))
    elif source == 'sum':
        value = int(record['lag']) + int(record['drift'])
    else:
        value = int(record[source])
    return _band(value, edges, codes)


def _offer(top, rid):
    """Keep the ``TOP`` smallest identifiers, independent of arrival order."""
    if rid in top:
        return
    if len(top) < TOP:
        top.append(rid)
        top.sort()
    elif rid < top[-1]:
        top[-1] = rid
        top.sort()


def _encode_varint(number):
    """Unsigned LEB128."""
    out = bytearray()
    while number >= 0x80:
        out.append((number & 0x7F) | 0x80)
        number >>= 7
    out.append(number)
    return bytes(out)


def _decode_varint(data, pos):
    number = 0
    shift = 0
    while True:
        byte = data[pos]
        pos += 1
        number |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return number, pos
        shift += 7


def _encode_text(text):
    raw = text.encode("utf-8")
    return _encode_varint(len(raw)) + raw


class Index:
    """Counters keyed by ``(family, value)``; only cell state is retained."""

    def __init__(self):
        # (kind, value) -> [count, [top ids]]
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                bump(meter, "index_ops")
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def sorted_cells(self):
        """Cells in canonical (family, value) order."""
        return sorted(self._stats.items(), key=lambda item: item[0])

    def dump(self, meter=None):
        """Compact counts-only encoding.

        The leading identifiers are a query-time convenience and stay in
        memory; the persisted state carries one counter per cell, which keeps
        the snapshot small and trivially order-independent.
        """
        out = bytearray(HEADER)
        out += _encode_varint(len(self._stats))
        for (kind, value), cell in self.sorted_cells():
            out.append(FACETS.index(kind))
            out += _encode_text(value)
            out += _encode_varint(cell[0])
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        count, pos = _decode_varint(data, pos)
        instance = cls()
        for _ in range(count):
            kind = FACETS[data[pos]]
            pos += 1
            length, pos = _decode_varint(data, pos)
            value = data[pos:pos + length].decode("utf-8")
            pos += length
            n, pos = _decode_varint(data, pos)
            instance._stats[(kind, value)] = [n, []]
        return instance
