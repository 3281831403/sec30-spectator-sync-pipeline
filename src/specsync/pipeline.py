"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model; broken rows are refused and never stored.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *accepted* probe, in input order.
``Pipeline.snapshot() -> bytes``
    One compact byte string for the whole model state, independent of the
    order rows arrived in.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"SSP1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._reject_reasons = {}
        self._request_reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def _record_reason(self, table, reason):
        table[reason] = table.get(reason, 0) + 1

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        for refusal in batch["rejected"]:
            self._record_reason(self._reject_reasons, refusal["reason"])
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        for refusal in batch["rejected"]:
            self._record_reason(self._request_reasons, refusal["reason"])
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "requests_rejected", len(batch["rejected"]))
        ingest.bump(self._meter, "answered", len(self._answers))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = self._index.dump() + self._cache.dump()
        blob = HEADER + payload
        self._meter["cells"] = self._index.entries()
        self._meter["bytes"] = len(blob)
        self._meter["digest"] = hashlib.sha256(blob).hexdigest()
        self._meter["reject_reasons"] = dict(self._reject_reasons)
        self._meter["request_reasons"] = dict(self._request_reasons)
        return blob

    def report(self, truth=None):
        # Keep the summary counters in sync even without an explicit snapshot.
        self._meter.setdefault("cells", self._index.entries())
        self._meter.setdefault("reject_reasons", dict(self._reject_reasons))
        self._meter.setdefault("request_reasons", dict(self._request_reasons))
        return report_module.build(self._answers, truth, self.metrics())


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics())
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}
