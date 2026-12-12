"""Probe answering: cache-first counters, no full-table scans.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one already-validated probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe in input order.  The pipeline validates the batch
    first (via :func:`specsync.ingest.request_batch`); strictly invalid
    probes never reach this layer, produce no answer and cost no work.

Cost model
----------
A warm store lookup is free: a replayed probe costs no ``query_ops`` and
never touches the index.  A miss costs one ``query_ops`` unit, one index
read (``index_reads``) and a store write, so the second pass over the same
requests is strictly cheaper than the first.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one validated probe from the store, falling back to counters."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        stat = index.examine(kind, value, meter)
        cache.store(kind, value, stat, meter)
    return {"rid": request["rid"], "total": stat["n"],
            "head": list(stat["top"])[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every validated probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
