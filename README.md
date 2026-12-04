# Stillwater

**An event history you can replay—and check.**

Stillwater is a SQLite event journal with optimistic stream versions, idempotency keys, a SHA-256 chain across all events, portable JSONL exports, and transactional projection checkpoints. It is useful for learning event sourcing and building local deployment or workflow histories.

## Try it

Python 3.9+; no runtime dependencies:

```sh
python -m stillwater demo
python -m stillwater --db journal.db append deploy:api started '{"revision":"a1b2c3"}' --key deploy-1 --expected-version 0
python -m stillwater --db journal.db verify
python -m stillwater --db journal.db export > events.jsonl
python -m stillwater check-export events.jsonl
python -m unittest discover -s tests -v
```

Optional installation: `python -m pip install .` adds `stillwater`.

## Stream API

```python
from stillwater import Ledger

ledger = Ledger('journal.db')
try:
    event = ledger.append('order:42', 'placed', {'units': 3},
                          key='order:42:placed', expected_version=0)
    checkpoint = ledger.verify()
    # Keep checkpoint['head'] somewhere independent of this database.
    ledger.verify(expected_head=checkpoint['head'])
finally:
    ledger.close()
```

Retrying the same key and event returns the original record. Reusing a key for different content raises `Conflict`. Expected stream versions prevent competing writers from silently overwriting an assumption about event history.

## Rebuildable views

```python
def total_units(state, event):
    return state + event['payload'].get('units', 0)

ledger = Ledger('journal.db')
try:
    view = ledger.project('unit-count', total_units, 0)
    rebuilt = ledger.project('unit-count', total_units, 0, rebuild=True)
finally:
    ledger.close()
```

A projection stores its cursor and state together. Reducers must be pure, fast, and free of external effects. If a reducer fails, both cursor and state roll back. Change the projection name or rebuild when changing reducer semantics.

```mermaid
flowchart LR
    A[Append + expected version] --> B[SQLite write transaction]
    B --> C[Ordered events + hash links]
    C --> D[JSONL export]
    C --> E[Reducer + checkpoint]
    D --> F[Independent verifier + pinned head]
```

## Integrity model

Each digest covers canonical JSON containing sequence, stream version, event kind, payload, timestamp, idempotency key, and the previous digest. Verification checks global ordering, per-stream versions, duplicate keys, links, and content hashes.

**A hash chain is not a signature.** Someone who can rewrite the whole journal can recompute every digest. Keep a trusted head outside the database to detect a changed or truncated history relative to that checkpoint. Without an external checkpoint, a valid prefix still verifies. Nine tests include payload tampering, tail deletion, optimistic conflicts, export reordering, and projection rollback.

## Boundaries

This is an early-stage local journal. It has no authentication, encryption, external timestamp authority, immutable-storage guarantee, cross-host consensus, or schema migration framework. Verification loads the current history into memory. Projections serialize writes while reducers run. Use independent backups and an external checkpoint if you rely on its history. It is not a compliance-certified audit system.

[Design decisions](DESIGN.md) · [Contributing](CONTRIBUTING.md) · MIT
