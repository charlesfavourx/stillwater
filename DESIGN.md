# Journal design

## One global chain, multiple streams

Events have both a global sequence and a per-stream version. Global ordering links interleaved streams; per-stream versions support optimistic concurrency. SQLite serializes append transactions so the selected head and next sequence cannot race with another append.

## Canonical representation

Payloads use sorted JSON keys, compact separators, UTF-8, and no non-finite numbers. This is a Python JSON encoding contract, not a full cross-language canonicalization standard such as RFC 8785. Consumers verifying exports should follow the same encoding, especially for floating-point values. Restrict cross-language payloads to agreed data types or add a dedicated canonicalization layer.

## Idempotency before version checks

An exact retry returns the earlier event even when its expected version is now stale. A key collision with different stream, kind, or payload fails. Keys should represent one logical event, not a retry attempt.

## Checkpoint limits

A trusted checkpoint proves consistency with one known head. It does not establish who authored the events or whether claims in a payload are true. Signatures, external anchoring, append-only infrastructure, and key management belong to a stronger threat model.

## Projections

A projection is a cached fold, not the source of truth. Checkpoints advance only when the state update commits. Reducer code is trusted application code; it must not perform network calls or recursively write to the same connection.

## Next work

Streaming verification, checkpoint signing adapters, retention-aware snapshots, and versioned projection schemas are future work.
