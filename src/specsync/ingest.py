"""Intake for the sec30-spectator-sync-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (stream, camera, sync, ticks, lag, drift).
``FACETS``
    The queryable families: (camera, sync, tickb, lagb, skewb).
``normalize_record(raw, meter=None) -> dict``
    Strictly validated canonical record, or :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Strictly validated canonical probe, or :class:`Rejected`.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into accepted items and refusals with their reasons.

Cost model
----------
One ``ingest_ops`` unit per field read; validation stops at the first field
that fails, so a broken record pays only for the fields touched.  An accepted
record pays one extra unit for being folded into the model.
"""

from __future__ import annotations

SCHEMA = ('stream', 'camera', 'sync', 'ticks', 'lag', 'drift')
FACETS = ('camera', 'sync', 'tickb', 'lagb', 'skewb')
MAX_HEAD = 7
MAX_ID = 18
ID_FIELD = 'stream'
WORDS = ('follow', 'orbit', 'free', 'hero', 'arena', 'replay')
CODES = ('live', 'lag', 'held')
NUMBERS = ('ticks', 'lag', 'drift')
RANGES = {'ticks': (0, 9), 'lag': (0, 9), 'drift': (1, 64)}

FACET_POOLS = {
    'camera': WORDS,
    'sync': CODES,
    'tickb': ('t0', 't1', 't2', 't3'),
    'lagb': ('k0', 'k1', 'k2', 'k3'),
    'skewb': ('m0', 'm1', 'm2', 'm3'),
}


class Rejected(ValueError):
    """Raised when a raw sync record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _strict_int(value, field):
    """Read a bounded integer field; booleans and text are not numbers."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad:" + field)
    low, high = RANGES[field]
    if value < low or value > high:
        raise Rejected("bad:" + field)
    return value


def _text(raw, field, meter):
    """Read one textual field, charging one field unit."""
    bump(meter, "ingest_ops")
    if field not in raw:
        raise Rejected("missing:" + field)
    value = raw[field]
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    return value


def normalize_record(raw, meter=None):
    """Validate one raw record and return its canonical form.

    Camera and sync names are trimmed and case-folded so mixed spellings of
    the same stream fold into one key.  Nothing a strict reader must refuse
    survives this function.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    sid = _text(raw, ID_FIELD, meter).strip()
    if not sid or len(sid) > MAX_ID or any(ch.isspace() for ch in sid):
        raise Rejected("bad:" + ID_FIELD)

    camera = _text(raw, 'camera', meter).strip().lower()
    if camera not in WORDS:
        raise Rejected("bad:camera")

    code = _text(raw, 'sync', meter).strip().lower()
    if code not in CODES:
        raise Rejected("bad:sync")

    out = {ID_FIELD: sid, 'camera': camera, 'sync': code}
    for name in NUMBERS:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _strict_int(raw[name], name)

    bump(meter, "ingest_ops")
    return out


def normalize_request(raw, meter=None):
    """Validate one probe: known family, pool key, bounded integer ``want``."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    if "rid" not in raw or not isinstance(raw["rid"], str) or not raw["rid"].strip():
        raise Rejected("bad:rid")
    if "facet" not in raw or not isinstance(raw["facet"], str):
        raise Rejected("bad:facet")
    facet = raw["facet"].strip().lower()
    if facet not in FACETS:
        raise Rejected("bad:facet")
    if "key" not in raw or not isinstance(raw["key"], str):
        raise Rejected("bad:key")
    key = raw["key"].strip().lower()
    if key not in FACET_POOLS[facet]:
        raise Rejected("bad:key")
    want = raw.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad:want")
    if want < 1 or want > MAX_HEAD:
        raise Rejected("bad:want")
    return {"rid": raw["rid"].strip(), "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the strict readers' refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the strict readers' refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
