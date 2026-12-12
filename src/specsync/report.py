"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The 18 names a summary carries -- no more, no fewer.
``build(answers, truth=None, metrics=None) -> dict``
    Build the operational summary for one answer pass.
"""

from __future__ import annotations

FIELDS = ('streams', 'synced', 'stalled', 'stalled_by_reason', 'probes', 'answered', 'rejected', 'matched', 'match_share', 'parse_cost', 'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers)
    reasons = dict(metrics.get("reject_reasons", {}))

    matched = 0
    if truth:
        for answer in answers:
            wanted = truth.get(answer.get("rid"))
            if wanted is None:
                continue
            if (int(answer["total"]) == int(wanted[0])
                    and list(answer["head"]) == list(wanted[1])):
                matched += 1
    share = (matched / len(answers)) if answers and truth else 0.0

    return {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("rejected", 0)),
        REASONS: reasons,
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("requests_rejected", 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("cells", 0)),
        DIGEST: str(metrics.get("digest", "")),
        BYTES: int(metrics.get("bytes", 0)),
    }
